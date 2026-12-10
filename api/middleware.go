package api

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func RequestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := uuid.New().String()
		c.Set("request_id", reqID)
		c.Writer.Header().Set("X-Request-Id", reqID)

		log.Printf("[API] Request started - filter=%s path=%s", reqID, c.Request.URL.Path)

		c.Next()

		log.Printf("[API] Request finished - filter=%s status=%d", reqID, c.Writer.Status())
	}
}

const tokenBucketScript = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local fill_time = capacity / rate
local ttl = math.floor(fill_time * 2)

local last_tokens = tonumber(redis.call("HGET", key, "tokens"))
if last_tokens == nil then
    last_tokens = capacity
end

local last_refreshed = tonumber(redis.call("HGET", key, "last_refreshed"))
if last_refreshed == nil then
    last_refreshed = now
end

local delta = math.max(0, now - last_refreshed)
local filled_tokens = math.min(capacity, last_tokens + (delta * rate))

if filled_tokens >= requested then
    local new_tokens = filled_tokens - requested
    redis.call("HSET", key, "tokens", new_tokens)
    redis.call("HSET", key, "last_refreshed", now)
    redis.call("EXPIRE", key, ttl)
    return 1
end

return 0
`

func TokenBucketRateLimiter(rdb *redis.Client, ratePerSec float64, capacity int) gin.HandlerFunc {
	script := redis.NewScript(tokenBucketScript)

	return func(c *gin.Context) {
		clientIP := c.ClientIP()
		key := "rate_limit:" + clientIP
		now := time.Now().Unix()

		// request 1 token
		res, err := script.Run(context.Background(), rdb, []string{key}, ratePerSec, capacity, now, 1).Result()
		if err != nil {
			log.Printf("[API] Rate limiter error: %v\n", err)
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "Internal Server Error"})
			return
		}

		allowed, ok := scriptAllowed(res)
		if !ok {
			log.Printf("[API] Rate limiter unexpected result type %T\n", res)
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "Internal Server Error"})
			return
		}
		if !allowed {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "Too Many Requests"})
			return
		}

		c.Next()
	}
}

func scriptAllowed(res any) (allowed bool, ok bool) {
	switch v := res.(type) {
	case int64:
		return v != 0, true
	case int:
		return v != 0, true
	case string:
		return v == "1", true
	default:
		return false, false
	}
}
