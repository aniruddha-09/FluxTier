package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/distributed-scheduler/storage"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

const (
	defaultDispatchInterval = time.Second
	defaultLeaseInterval    = 10 * time.Second
	defaultBatchSize        = 100
	tickTimeout             = 30 * time.Second

	// LeaseExpiredReason is written to last_error when a processing lease is reclaimed.
	LeaseExpiredReason = "processing lease expired"
)

type Scheduler struct {
	pg               *storage.PostgresStore
	redis            *storage.RedisStore
	stopChan         chan struct{}
	dispatchInterval time.Duration
	leaseInterval    time.Duration
	batchSize        int
}

func NewScheduler(pg *storage.PostgresStore, rdb *storage.RedisStore) *Scheduler {
	return &Scheduler{
		pg:               pg,
		redis:            rdb,
		stopChan:         make(chan struct{}),
		dispatchInterval: defaultDispatchInterval,
		leaseInterval:    defaultLeaseInterval,
		batchSize:        defaultBatchSize,
	}
}

func (s *Scheduler) Start() {
	delayed := time.NewTicker(s.dispatchInterval)
	leases := time.NewTicker(s.leaseInterval)
	go func() {
		defer delayed.Stop()
		defer leases.Stop()
		log.Println("[Scheduler] Started delayed-task dispatch and lease sweeper.")
		for {
			select {
			case <-delayed.C:
				s.runTick("dispatch", func(ctx context.Context) {
					s.DispatchDue(ctx)
				})
			case <-leases.C:
				s.runTick("lease sweep", func(ctx context.Context) {
					stats, err := s.ReclaimExpiredLeases(ctx)
					if err != nil {
						log.Printf("[Scheduler] lease sweep error: %v", err)
						return
					}
					if stats.Requeued > 0 || stats.Failed > 0 {
						log.Printf("[Scheduler] lease sweep requeued=%d failed=%d", stats.Requeued, stats.Failed)
					}
				})
			case <-s.stopChan:
				return
			}
		}
	}()
}

func (s *Scheduler) runTick(name string, fn func(context.Context)) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Scheduler] panic during %s: %v", name, r)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), tickTimeout)
	defer cancel()
	fn(ctx)
}

func (s *Scheduler) Stop() {
	close(s.stopChan)
}

// DispatchDue promotes due PENDING tasks onto their ready queues.
// It first puts due rows that are missing from Redis back on the delay set,
// then claims due members and pushes them to queue:ready:<queue>.
func (s *Scheduler) DispatchDue(ctx context.Context) {
	if err := s.enqueueDuePending(ctx); err != nil {
		log.Printf("[Scheduler] error enqueueing due pending tasks: %v", err)
	}
	s.sweepDelayedTasks(ctx)
}

func (s *Scheduler) enqueueDuePending(ctx context.Context) error {
	rows, err := s.pg.Pool.Query(ctx, `
		SELECT id, (EXTRACT(EPOCH FROM run_at) * 1000)::float8
		FROM tasks
		WHERE state = 'PENDING' AND run_at <= NOW()
		ORDER BY run_at
		LIMIT $1
	`, s.batchSize)
	if err != nil {
		return err
	}
	defer rows.Close()

	nowMs := float64(time.Now().UnixMilli())
	var members []redis.Z
	for rows.Next() {
		var id uuid.UUID
		var runAtMs float64
		if err := rows.Scan(&id, &runAtMs); err != nil {
			return err
		}
		// Score with this process's clock so the sweep below, which uses the
		// same clock, can see a row that Postgres already considers due.
		if runAtMs > nowMs {
			runAtMs = nowMs
		}
		members = append(members, redis.Z{Score: runAtMs, Member: id.String()})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(members) == 0 {
		return nil
	}
	return s.redis.Client.ZAdd(ctx, storage.DelayedSetKey, members...).Err()
}

func (s *Scheduler) sweepDelayedTasks(ctx context.Context) {
	nowMs := float64(time.Now().UnixMilli())
	tasks, err := s.redis.Client.ZRangeByScore(ctx, storage.DelayedSetKey, &redis.ZRangeBy{
		Min:   "-inf",
		Max:   fmt.Sprintf("%.0f", nowMs),
		Count: int64(s.batchSize),
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		log.Printf("[Scheduler] Error fetching tasks from redis: %v\n", err)
		return
	}

	for _, taskIDStr := range tasks {
		s.dispatchTask(ctx, taskIDStr)
	}
}

func (s *Scheduler) dispatchTask(ctx context.Context, taskIDStr string) {
	taskID, err := uuid.Parse(taskIDStr)
	if err != nil {
		log.Printf("[Scheduler] Invalid task id in redis: %s\n", taskIDStr)
		s.redis.Client.ZRem(ctx, storage.DelayedSetKey, taskIDStr)
		return
	}

	var qName string
	err = s.pg.Pool.QueryRow(ctx,
		`UPDATE tasks SET state = 'QUEUED', updated_at = NOW()
		 WHERE id = $1 AND state = 'PENDING'
		 RETURNING queue_name`,
		taskID,
	).Scan(&qName)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Another scheduler claimed it, or it is no longer pending.
			s.redis.Client.ZRem(ctx, storage.DelayedSetKey, taskIDStr)
			return
		}
		// Leave the delay-set member in place so a later tick can retry.
		log.Printf("[Scheduler] DB error claiming task %s: %v\n", taskIDStr, err)
		return
	}

	queueKey := storage.ReadyQueueKey(qName)
	if err := s.redis.Client.LPush(ctx, queueKey, taskIDStr).Err(); err != nil {
		log.Printf("[Scheduler] Error pushing task %s to ready queue %s: %v\n", taskIDStr, queueKey, err)
		if _, rbErr := s.pg.Pool.Exec(ctx,
			`UPDATE tasks SET state = 'PENDING', updated_at = NOW()
			 WHERE id = $1 AND state = 'QUEUED'`,
			taskID,
		); rbErr != nil {
			log.Printf("[Scheduler] Failed to roll task %s back to PENDING: %v\n", taskIDStr, rbErr)
		}
		return
	}

	if err := s.redis.Client.ZRem(ctx, storage.DelayedSetKey, taskIDStr).Err(); err != nil {
		log.Printf("[Scheduler] Error removing task %s from delayed set: %v\n", taskIDStr, err)
	}
	log.Printf("[Scheduler] Task %s moved to ready queue %s\n", taskIDStr, queueKey)
}
