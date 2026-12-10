//go:build integration

package integration

import (
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/distributed-scheduler/models"
	"github.com/google/uuid"
)

func TestCreateTaskPersistsAndSchedules(t *testing.T) {
	reset(t)
	rec := postTask(t, `{
		"queue_name": "default",
		"payload": {"key": "value"},
		"run_at": "2027-06-01T12:00:00Z"
	}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		TaskID uuid.UUID `json:"task_id"`
	}
	decodeJSON(t, rec.Body.Bytes(), &resp)
	if resp.TaskID == uuid.Nil {
		t.Fatal("missing task id")
	}

	task := requireState(t, resp.TaskID, models.StatePending)
	if task.Queue != "default" || task.Attempts != 0 || task.MaxAttempts != 3 {
		t.Fatalf("task = %+v", task)
	}
	wantRun := time.Date(2027, 6, 1, 12, 0, 0, 0, time.UTC)
	if !task.RunAt.UTC().Equal(wantRun) {
		t.Fatalf("run_at = %s", task.RunAt.UTC())
	}
	var payload map[string]string
	decodeJSON(t, task.Payload, &payload)
	if payload["key"] != "value" {
		t.Fatalf("payload = %s", task.Payload)
	}

	score, ok := delayScore(t, resp.TaskID)
	if !ok {
		t.Fatal("task missing from delay set")
	}
	if math.Abs(score-float64(wantRun.UnixMilli())) > 0.1 {
		t.Fatalf("score = %v", score)
	}

	newScheduler().DispatchDue(t.Context())
	requireState(t, resp.TaskID, models.StatePending)
	if readyLen(t, "default") != 0 {
		t.Fatal("future task was dispatched")
	}
}

func TestCreateTaskRejectsBadBody(t *testing.T) {
	reset(t)
	rec := postTask(t, `{}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", rec.Code)
	}
}
