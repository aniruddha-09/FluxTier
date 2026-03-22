package worker

import (
	"context"
	"fmt"
	"log"
	"math"
	"time"

	"github.com/distributed-scheduler/storage"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

type Worker struct {
	id        string
	queueName string
	pg        *storage.PostgresStore
	redis     *storage.RedisStore
	stopChan  chan struct{}
}

func NewWorker(queueName string, pg *storage.PostgresStore, rdb *storage.RedisStore) *Worker {
	return &Worker{
		id:        uuid.New().String(),
		queueName: queueName,
		pg:        pg,
		redis:     rdb,
		stopChan:  make(chan struct{}),
	}
}

func (w *Worker) Start() {
	log.Printf("[Worker %s] Starting on queue: %s\n", w.id, w.queueName)
	go w.poll()
}

func (w *Worker) Stop() {
	close(w.stopChan)
}

func (w *Worker) poll() {
	queueKey := "queue:ready:" + w.queueName
	ctx := context.Background()

	for {
		select {
		case <-w.stopChan:
			log.Printf("[Worker %s] Stopping...\n", w.id)
			return
		default:
			// BRPOP blocks until an element is available
			res, err := w.redis.Client.BRPop(ctx, 5*time.Second, queueKey).Result()
			if err != nil {
				if err != redis.Nil {
					log.Printf("[Worker %s] Error from redis: %v\n", w.id, err)
					time.Sleep(1 * time.Second) // backoff on error
				}
				continue
			}

			if len(res) == 2 {
				taskID := res[1]
				w.processTask(taskID)
			}
		}
	}
}

func (w *Worker) processTask(taskIDStr string) {
	ctx := context.Background()
	taskID, err := uuid.Parse(taskIDStr)
	if err != nil {
		log.Printf("[Worker %s] Invalid task ID: %s\n", w.id, taskIDStr)
		return
	}

	// 1. Lock task in Postgres for PROCESSING (Idempotency / Thundering herd prevention)
	tx, err := w.pg.Pool.Begin(ctx)
	if err != nil {
		w.requeue(taskIDStr)
		return
	}
	defer tx.Rollback(ctx)

	var payload []byte
	var attempts int
	
	// Ensure we lock the row and only process if it's currently QUEUED.
	err = tx.QueryRow(ctx,
		`UPDATE tasks SET state = 'PROCESSING', updated_at = NOW(), attempts = attempts + 1, locked_until = NOW() + INTERVAL '5 minutes'
		 WHERE id = $1 AND state = 'QUEUED'
		 RETURNING payload, attempts`,
		taskID,
	).Scan(&payload, &attempts)

	if err == pgx.ErrNoRows {
		log.Printf("[Worker %s] Task %s already processed or not queued.\n", w.id, taskIDStr)
		return // Dead letter or already handled by another worker
	} else if err != nil {
		log.Printf("[Worker %s] DB error locking task %s: %v\n", w.id, taskIDStr, err)
		w.requeue(taskIDStr)
		return
	}

	// Commit locking
	tx.Commit(ctx)

	// 2. Execute Task Logic
	log.Printf("[Worker %s] Executing task %s (Attempt %d)...\n", w.id, taskIDStr, attempts)
	execErr := execute(payload)

	// 3. Update DB state post-execution
	if execErr != nil {
		log.Printf("[Worker %s] Task %s failed: %v\n", w.id, taskIDStr, execErr)
		w.handleFailure(taskIDStr, execErr.Error(), attempts)
		return
	}

	// Success
	_, err = w.pg.Pool.Exec(ctx,
		`UPDATE tasks SET state = 'COMPLETED', updated_at = NOW(), locked_until = NULL WHERE id = $1`,
		taskID,
	)
	if err != nil {
		log.Printf("[Worker %s] Failed to mark task %s as COMPLETED: %v\n", w.id, taskIDStr, err)
	} else {
		log.Printf("[Worker %s] Task %s completed successfully.\n", w.id, taskIDStr)
	}
}

func (w *Worker) requeue(taskID string) {
	// Simple re-push to list if DB is unavailable.
	w.redis.Client.LPush(context.Background(), "queue:ready:"+w.queueName, taskID)
}

func (w *Worker) handleFailure(taskIDStr string, errorMessage string, currentAttempt int) {
	ctx := context.Background()
	taskID, _ := uuid.Parse(taskIDStr)

	maxAttempts := 3 // Simplified parameter
	if currentAttempt >= maxAttempts {
		// Mark failed permanently
		w.pg.Pool.Exec(ctx,
			`UPDATE tasks SET state = 'FAILED', last_error = $1, updated_at = NOW(), locked_until = NULL WHERE id = $2`,
			errorMessage, taskID,
		)
		log.Printf("[Worker %s] Task %s reached max attempts and marked as FAILED.\n", w.id, taskIDStr)
		return
	}

	// Exponential backoff calculation: 2s, 4s, 8s -> stored in Redis Delayed Set
	delaySeconds := int(math.Pow(2, float64(currentAttempt)))
	runAt := time.Now().Add(time.Duration(delaySeconds) * time.Second)

	// Update state back to PENDING and save error
	_, err := w.pg.Pool.Exec(ctx,
		`UPDATE tasks SET state = 'PENDING', last_error = $1, updated_at = NOW(), run_at = $2, locked_until = NULL WHERE id = $3`,
		errorMessage, runAt, taskID,
	)
	if err == nil {
		// Set in Redis Delayed Set
		w.redis.Client.ZAdd(ctx, "tasks:delayed", redis.Z{
			Score:  float64(runAt.UnixMilli()),
			Member: taskIDStr,
		})
		log.Printf("[Worker %s] Task %s scheduled for retry at %v\n", w.id, taskIDStr, runAt)
	}
}

// Dummy execution function representing business logic
func execute(payload []byte) error {
	// Simulate work
	time.Sleep(1 * time.Second)
	// Randomly fail sometimes to simulate retries (e.g. string matching "fail_me")
	str := string(payload)
	if len(str) > 0 && str[8:9] == "X" { // just fake random error for e2e
		return fmt.Errorf("simulated execution error")
	}
	return nil
}
