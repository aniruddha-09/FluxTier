package scheduler

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/distributed-scheduler/models"
	"github.com/distributed-scheduler/storage"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// ReclaimStats counts rows a lease sweep changed.
type ReclaimStats struct {
	Requeued int
	Failed   int
}

type expiredLease struct {
	id          uuid.UUID
	attempts    int
	maxAttempts int
}

// ReclaimExpiredLeases returns PROCESSING tasks whose lease has expired to
// PENDING, or marks them FAILED when the retry budget is already spent.
// Requeued ids are added to the delay set so dispatch can pick them up.
// A Postgres commit that is followed by a Redis error leaves the row PENDING;
// the next DispatchDue call enqueues due PENDING rows again.
func (s *Scheduler) ReclaimExpiredLeases(ctx context.Context) (ReclaimStats, error) {
	limit := s.batchSize
	if limit <= 0 {
		limit = defaultBatchSize
	}

	tx, err := s.pg.Pool.Begin(ctx)
	if err != nil {
		return ReclaimStats{}, fmt.Errorf("begin lease reclaim: %w", err)
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, attempts, max_attempts
		FROM tasks
		WHERE state = 'PROCESSING'
		  AND locked_until IS NOT NULL
		  AND locked_until < NOW()
		ORDER BY locked_until
		FOR UPDATE SKIP LOCKED
		LIMIT $1
	`, limit)
	if err != nil {
		return ReclaimStats{}, fmt.Errorf("select expired leases: %w", err)
	}

	var batch []expiredLease
	for rows.Next() {
		var row expiredLease
		if err := rows.Scan(&row.id, &row.attempts, &row.maxAttempts); err != nil {
			rows.Close()
			return ReclaimStats{}, fmt.Errorf("scan expired lease: %w", err)
		}
		batch = append(batch, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return ReclaimStats{}, fmt.Errorf("read expired leases: %w", err)
	}
	rows.Close()

	var stats ReclaimStats
	var requeue []uuid.UUID
	for _, row := range batch {
		if models.LeaseExhausted(row.attempts, row.maxAttempts) {
			tag, err := tx.Exec(ctx, `
				UPDATE tasks
				SET state = 'FAILED',
				    updated_at = NOW(),
				    locked_until = NULL,
				    last_error = $2
				WHERE id = $1 AND state = 'PROCESSING'
			`, row.id, LeaseExpiredReason)
			if err != nil {
				return ReclaimStats{}, fmt.Errorf("fail expired lease %s: %w", row.id, err)
			}
			if tag.RowsAffected() == 1 {
				stats.Failed++
			}
			continue
		}

		tag, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'PENDING',
			    updated_at = NOW(),
			    locked_until = NULL,
			    run_at = NOW(),
			    last_error = $2
			WHERE id = $1 AND state = 'PROCESSING'
		`, row.id, LeaseExpiredReason)
		if err != nil {
			return ReclaimStats{}, fmt.Errorf("requeue expired lease %s: %w", row.id, err)
		}
		if tag.RowsAffected() == 1 {
			requeue = append(requeue, row.id)
			stats.Requeued++
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return ReclaimStats{}, fmt.Errorf("commit lease reclaim: %w", err)
	}
	if len(requeue) == 0 {
		return stats, nil
	}

	nowMs := float64(time.Now().UnixMilli())
	members := make([]redis.Z, len(requeue))
	for i, id := range requeue {
		members[i] = redis.Z{Score: nowMs, Member: id.String()}
	}
	if err := s.redis.Client.ZAdd(ctx, storage.DelayedSetKey, members...).Err(); err != nil {
		log.Printf("[Scheduler] reclaimed %d tasks in Postgres but failed to enqueue them: %v", len(requeue), err)
		return stats, fmt.Errorf("enqueue reclaimed tasks: %w", err)
	}
	return stats, nil
}
