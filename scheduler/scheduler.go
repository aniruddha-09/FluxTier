package scheduler

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/distributed-scheduler/storage"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Scheduler struct {
	pg       *storage.PostgresStore
	redis    *storage.RedisStore
	stopChan chan struct{}
}

func NewScheduler(pg *storage.PostgresStore, rdb *storage.RedisStore) *Scheduler {
	return &Scheduler{
		pg:       pg,
		redis:    rdb,
		stopChan: make(chan struct{}),
	}
}

func (s *Scheduler) Start() {
	ticker := time.NewTicker(1 * time.Second)
	go func() {
		for {
			select {
			case <-ticker.C:
				s.sweepDelayedTasks()
			case <-s.stopChan:
				ticker.Stop()
				return
			}
		}
	}()
	log.Println("[Scheduler] Started polling delayed tasks.")
}

func (s *Scheduler) Stop() {
	close(s.stopChan)
}

func (s *Scheduler) sweepDelayedTasks() {
	ctx := context.Background()
	nowMs := float64(time.Now().UnixMilli())

	// Fetch tasks due for execution
	tasks, err := s.redis.Client.ZRangeByScore(ctx, "tasks:delayed", &redis.ZRangeBy{
		Min:    "-inf",
		Max:    fmt.Sprintf("%.0f", nowMs),
		Offset: 0,
		Count:  100, // Batch limit to prevent memory bloat
	}).Result()

	if err != nil && err != redis.Nil {
		log.Printf("[Scheduler] Error fetching tasks from redis: %v\n", err)
		return
	}

	for _, taskIDStr := range tasks {
		s.dispatchTask(taskIDStr)
	}
}

func (s *Scheduler) dispatchTask(taskIDStr string) {
	ctx := context.Background()
	taskID, err := uuid.Parse(taskIDStr)
	if err != nil {
		log.Printf("[Scheduler] Invalid task id in redis: %s\n", taskIDStr)
		// Clean up invalid ID
		s.redis.Client.ZRem(ctx, "tasks:delayed", taskIDStr)
		return
	}

	// PostgreSQL Atomic Update Skip Locked to lock the task exclusively for queueing
	// This handles the Thundering Herd if multiple schedulers are running
	var qName string
	err = s.pg.Pool.QueryRow(ctx,
		`UPDATE tasks SET state = 'QUEUED', updated_at = NOW() 
		 WHERE id = $1 AND state = 'PENDING'
		 RETURNING queue_name`,
		taskID,
	).Scan(&qName)

	if err != nil {
		// Either task doesn't exist, is no longer pending, or was fetched by another scheduler.
		// Safe to remove from delayed ZSet.
		s.redis.Client.ZRem(ctx, "tasks:delayed", taskIDStr)
		return
	}

	// Task successfully claimed -> Push to Ready Queue
	queueKey := "queue:ready:" + qName
	err = s.redis.Client.LPush(ctx, queueKey, taskIDStr).Err()
	if err != nil {
		log.Printf("[Scheduler] Error pushing task %s to ready queue %s: %v\n", taskIDStr, queueKey, err)
		// It's stuck in QUEUED state now in DB, need a recovery sweep in a real prod system.
		return
	}

	// Success, removing from delayed set
	s.redis.Client.ZRem(ctx, "tasks:delayed", taskIDStr)
	log.Printf("[Scheduler] Task %s moved to ready queue %s\n", taskIDStr, queueKey)
}
