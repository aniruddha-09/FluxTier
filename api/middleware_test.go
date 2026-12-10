package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestScriptAllowed(t *testing.T) {
	allowed, ok := scriptAllowed(int64(1))
	if !allowed || !ok {
		t.Fatalf("int64(1) = %v %v", allowed, ok)
	}
	allowed, ok = scriptAllowed(int64(0))
	if allowed || !ok {
		t.Fatalf("int64(0) = %v %v", allowed, ok)
	}
	allowed, ok = scriptAllowed("1")
	if !allowed || !ok {
		t.Fatalf("string 1 = %v %v", allowed, ok)
	}
	if _, ok := scriptAllowed(struct{}{}); ok {
		t.Fatal("expected unknown type to be rejected")
	}
}

func TestTokenBucketScriptRefill(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	script := redis.NewScript(tokenBucketScript)
	key := []string{"rate_limit:script"}
	ctx := t.Context()

	run := func(now int64) bool {
		t.Helper()
		res, err := script.Run(ctx, rdb, key, 1, 2, now, 1).Result()
		if err != nil {
			t.Fatalf("script: %v", err)
		}
		allowed, ok := scriptAllowed(res)
		if !ok {
			t.Fatalf("unexpected result %#v", res)
		}
		return allowed
	}

	if !run(1_000) || !run(1_000) {
		t.Fatal("burst of 2 should be allowed")
	}
	if run(1_000) {
		t.Fatal("third request in the same second should be denied")
	}
	if !run(1_001) {
		t.Fatal("one second later one token should have refilled")
	}
	if run(1_001) {
		t.Fatal("refilled token should already be spent")
	}
	if !run(1_003) {
		t.Fatal("two further seconds should refill another token")
	}
}

func TestTokenBucketRateLimiterHTTP(t *testing.T) {
	gin.SetMode(gin.TestMode)
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	router := gin.New()
	// Tiny refill rate so a second boundary during the test cannot add a token.
	router.Use(TokenBucketRateLimiter(rdb, 0.0000001, 2))
	router.GET("/t", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	for i := 0; i < 2; i++ {
		if code := getStatus(router, "10.0.0.1:1000"); code != http.StatusNoContent {
			t.Fatalf("request %d status = %d", i+1, code)
		}
	}
	if code := getStatus(router, "10.0.0.1:1000"); code != http.StatusTooManyRequests {
		t.Fatalf("over-limit status = %d", code)
	}
	if code := getStatus(router, "10.0.0.2:1000"); code != http.StatusNoContent {
		t.Fatalf("other client status = %d", code)
	}
}

func TestTokenBucketRateLimiterRedisDown(t *testing.T) {
	gin.SetMode(gin.TestMode)
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	mr.Close()

	router := gin.New()
	router.Use(TokenBucketRateLimiter(rdb, 5, 10))
	router.GET("/t", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	if code := getStatus(router, "10.0.0.1:1000"); code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", code)
	}
}

func TestRequestIDMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(RequestIDMiddleware())
	router.GET("/t", func(c *gin.Context) { c.Status(http.StatusNoContent) })

	req := httptest.NewRequest(http.MethodGet, "/t", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	id := rec.Header().Get("X-Request-Id")
	if _, err := uuid.Parse(id); err != nil {
		t.Fatalf("X-Request-Id %q: %v", id, err)
	}
}

func getStatus(h http.Handler, remote string) int {
	req := httptest.NewRequest(http.MethodGet, "/t", nil)
	req.RemoteAddr = remote
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}
