package models

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type TaskState string

const (
	StatePending    TaskState = "PENDING"
	StateQueued     TaskState = "QUEUED"
	StateProcessing TaskState = "PROCESSING"
	StateCompleted  TaskState = "COMPLETED"
	StateFailed     TaskState = "FAILED"
)

type Task struct {
	ID          uuid.UUID       `json:"id"`
	QueueName   string          `json:"queue_name"`
	Payload     json.RawMessage `json:"payload"`
	State       TaskState       `json:"state"`
	RunAt       time.Time       `json:"run_at"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LastError   *string         `json:"last_error"`
	LockedUntil *time.Time      `json:"locked_until"`
}

// LeaseExhausted reports whether a claimed task has used its retry budget.
// attempts includes the claim that moved the task to PROCESSING.
// A non-positive maxAttempts means retries are not capped.
func LeaseExhausted(attempts, maxAttempts int) bool {
	return maxAttempts > 0 && attempts >= maxAttempts
}
