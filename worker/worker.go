package worker

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/distributed-scheduler/models"
	"github.com/distributed-scheduler/storage"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

type Executor func(payload []byte) error

type Worker struct {
	id         string
	queueName  string
	pg         *storage.PostgresStore
	redis      *storage.RedisStore
	stopChan   chan struct{}
	execute    Executor
	retryDelay func(attempt int) time.Duration
	lease      time.Duration
}

type Option func(*Worker)

func WithExecutor(fn Executor) Option {
	return func(w *Worker) {
		if fn != nil {
			w.execute = fn
		}
	}
}

func WithRetryDelay(fn func(attempt int) time.Duration) Option {
	return func(w *Worker) {
		if fn != nil {
			w.retryDelay = fn
		}
	}
}

func WithLease(d time.Duration) Option {
	return func(w *Worker) {
		if d > 0 {
			w.lease = d
		}
	}
}

func NewWorker(queueName string, pg *storage.PostgresStore, rdb *storage.RedisStore, opts ...Option) *Worker {
	w := &Worker{
		id:         uuid.New().String(),
		queueName:  queueName,
		pg:         pg,
		redis:      rdb,
		stopChan:   make(chan struct{}),
		execute:    execute,
		retryDelay: RetryDelay,
		lease:      5 * time.Minute,
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

func (w *Worker) Start() {
	log.Printf("[Worker %s] Starting on queue: %s\n", w.id, w.queueName)
	go w.poll()
}

func (w *Worker) Stop() {
	close(w.stopChan)
}

func (w *Worker) poll() {
	queueKey := storage.ReadyQueueKey(w.queueName)
	ctx := context.Background()

	for {
		select {
		case <-w.stopChan:
			log.Printf("[Worker %s] Stopping...\n", w.id)
			return
		default:
			res, err := w.redis.Client.BRPop(ctx, 5*time.Second, queueKey).Result()
			if err != nil {
				if !errors.Is(err, redis.Nil) {
					log.Printf("[Worker %s] Error from redis: %v\n", w.id, err)
					time.Sleep(time.Second)
				}
				continue
			}
			if len(res) == 2 {
				w.Process(res[1])
			}
		}
	}
}

// Process claims one queued task and runs it. The claim is conditional on
// state QUEUED, and the completion update is conditional on state PROCESSING,
// so a lease reclaim that runs during execution is not overwritten.
func (w *Worker) Process(taskIDStr string) {
	ctx := context.Background()
	taskID, err := uuid.Parse(taskIDStr)
	if err != nil {
		log.Printf("[Worker %s] Invalid task ID: %s\n", w.id, taskIDStr)
		return
	}

	tx, err := w.pg.Pool.Begin(ctx)
	if err != nil {
		log.Printf("[Worker %s] Begin failed: %v\n", w.id, err)
		w.requeue(taskIDStr)
		return
	}
	defer tx.Rollback(ctx)

	var payload []byte
	var attempts, maxAttempts int
	err = tx.QueryRow(ctx, `
		UPDATE tasks
		SET state = 'PROCESSING',
		    updated_at = NOW(),
		    attempts = attempts + 1,
		    locked_until = NOW() + ($2 * INTERVAL '1 second')
		WHERE id = $1 AND state = 'QUEUED'
		RETURNING payload, attempts, max_attempts
	`, taskID, w.leaseSeconds()).Scan(&payload, &attempts, &maxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		log.Printf("[Worker %s] Task %s is not queued.\n", w.id, taskIDStr)
		return
	}
	if err != nil {
		log.Printf("[Worker %s] DB error locking task %s: %v\n", w.id, taskIDStr, err)
		w.requeue(taskIDStr)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		log.Printf("[Worker %s] Commit failed for task %s: %v\n", w.id, taskIDStr, err)
		w.requeue(taskIDStr)
		return
	}

	log.Printf("[Worker %s] Executing task %s (attempt %d)\n", w.id, taskIDStr, attempts)
	if execErr := w.execute(payload); execErr != nil {
		log.Printf("[Worker %s] Task %s failed: %v\n", w.id, taskIDStr, execErr)
		w.handleFailure(ctx, taskID, execErr.Error(), attempts, maxAttempts)
		return
	}

	tag, err := w.pg.Pool.Exec(ctx, `
		UPDATE tasks
		SET state = 'COMPLETED', updated_at = NOW(), locked_until = NULL
		WHERE id = $1 AND state = 'PROCESSING'
	`, taskID)
	if err != nil {
		log.Printf("[Worker %s] Failed to mark task %s completed: %v\n", w.id, taskIDStr, err)
		return
	}
	if tag.RowsAffected() == 0 {
		log.Printf("[Worker %s] Task %s was no longer PROCESSING; completion ignored\n", w.id, taskIDStr)
		return
	}
	log.Printf("[Worker %s] Task %s completed\n", w.id, taskIDStr)
}

func (w *Worker) leaseSeconds() int64 {
	secs := int64(w.lease / time.Second)
	if secs < 1 {
		secs = 1
	}
	return secs
}

func (w *Worker) requeue(taskID string) {
	if err := w.redis.Client.LPush(context.Background(), storage.ReadyQueueKey(w.queueName), taskID).Err(); err != nil {
		log.Printf("[Worker %s] Failed to requeue task %s: %v\n", w.id, taskID, err)
	}
}

func (w *Worker) handleFailure(ctx context.Context, taskID uuid.UUID, errorMessage string, attempt, maxAttempts int) {
	if models.LeaseExhausted(attempt, maxAttempts) {
		tag, err := w.pg.Pool.Exec(ctx, `
			UPDATE tasks
			SET state = 'FAILED', last_error = $2, updated_at = NOW(), locked_until = NULL
			WHERE id = $1 AND state = 'PROCESSING'
		`, taskID, errorMessage)
		if err != nil {
			log.Printf("[Worker %s] Failed to mark task %s FAILED: %v\n", w.id, taskID, err)
			return
		}
		if tag.RowsAffected() == 0 {
			log.Printf("[Worker %s] Task %s was reclaimed before it could be failed\n", w.id, taskID)
			return
		}
		log.Printf("[Worker %s] Task %s reached max attempts and was marked FAILED\n", w.id, taskID)
		return
	}

	delay := w.retryDelay(attempt)
	runAt := time.Now().Add(delay)
	tag, err := w.pg.Pool.Exec(ctx, `
		UPDATE tasks
		SET state = 'PENDING', last_error = $2, updated_at = NOW(), run_at = $3, locked_until = NULL
		WHERE id = $1 AND state = 'PROCESSING'
	`, taskID, errorMessage, runAt)
	if err != nil {
		log.Printf("[Worker %s] Failed to schedule retry for task %s: %v\n", w.id, taskID, err)
		return
	}
	if tag.RowsAffected() == 0 {
		log.Printf("[Worker %s] Task %s was reclaimed before retry could be scheduled\n", w.id, taskID)
		return
	}
	if err := w.redis.Client.ZAdd(ctx, storage.DelayedSetKey, redis.Z{
		Score:  float64(runAt.UnixMilli()),
		Member: taskID.String(),
	}).Err(); err != nil {
		log.Printf("[Worker %s] Task %s marked PENDING but Redis enqueue failed: %v\n", w.id, taskID, err)
		return
	}
	log.Printf("[Worker %s] Task %s scheduled for retry at %s\n", w.id, taskID, runAt.Format(time.RFC3339))
}
