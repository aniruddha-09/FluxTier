package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestCreateTaskRejectsInvalidJSON(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.POST("/tasks", (&Server{}).CreateTask)

	bodies := []string{
		"",
		"{}",
		`{"queue_name":"default","payload":{"a":1}}`,
		`{"queue_name":"default","payload":{"a":1},"run_at":"tomorrow"}`,
		`{"payload":{"a":1},"run_at":"2027-01-01T00:00:00Z"}`,
		`{"queue_name":"default","run_at":"2027-01-01T00:00:00Z"}`,
	}
	for _, body := range bodies {
		req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("body %s status = %d, want 400 (%s)", body, rec.Code, rec.Body.String())
		}
	}
}
