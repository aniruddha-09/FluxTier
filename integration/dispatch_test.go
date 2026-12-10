//go:build integration

package integration

import (
	"sync"
	"testing"

	"github.com/distributed-scheduler/models"
	"github.com/distributed-scheduler/storage"
	"github.com/redis/go-redis/v9"
)

func TestDispatchRepairsDuePendingMissingFromRedis(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StatePending), 0, 3, "NOW() - INTERVAL '1 second'", "NULL", `{"ok":true}`)

	newScheduler().DispatchDue(t.Context())

	requireState(t, id, models.StateQueued)
	if _, ok := delayScore(t, id); ok {
		t.Fatal("dispatched task still in delay set")
	}
	if readyLen(t, "default") != 1 {
		t.Fatalf("ready len = %d", readyLen(t, "default"))
	}
}

func TestDispatchRoutesByQueueName(t *testing.T) {
	reset(t)
	id := insertTask(t, "email", string(models.StatePending), 0, 3, "NOW() - INTERVAL '1 second'", "NULL", `{"ok":true}`)

	newScheduler().DispatchDue(t.Context())

	requireState(t, id, models.StateQueued)
	if readyLen(t, "email") != 1 {
		t.Fatalf("email ready len = %d", readyLen(t, "email"))
	}
	if readyLen(t, "default") != 0 {
		t.Fatal("default queue received the task")
	}
	task := fetchTask(t, id)
	if task.Queue != "email" {
		t.Fatalf("queue = %s", task.Queue)
	}
}

func TestDispatchDropsInvalidDelayMember(t *testing.T) {
	reset(t)
	if err := redisStore.Client.ZAdd(t.Context(), storage.DelayedSetKey, redis.Z{Score: 0, Member: "not-a-uuid"}).Err(); err != nil {
		t.Fatal(err)
	}
	newScheduler().DispatchDue(t.Context())
	score, err := redisStore.Client.ZScore(t.Context(), storage.DelayedSetKey, "not-a-uuid").Result()
	if err != redis.Nil {
		t.Fatalf("invalid member still present score=%v err=%v", score, err)
	}
}

func TestDispatchAllowsOnlyOneClaim(t *testing.T) {
	for i := 0; i < 20; i++ {
		reset(t)
		id := insertTask(t, "default", string(models.StatePending), 0, 3, "NOW() - INTERVAL '1 second'", "NULL", `{"n":1}`)
		if err := redisStore.Client.ZAdd(t.Context(), storage.DelayedSetKey, redis.Z{
			Score:  0,
			Member: id.String(),
		}).Err(); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			newScheduler().DispatchDue(t.Context())
		}()
		go func() {
			defer wg.Done()
			newScheduler().DispatchDue(t.Context())
		}()
		wg.Wait()

		requireState(t, id, models.StateQueued)
		if n := readyLen(t, "default"); n != 1 {
			t.Fatalf("iteration %d ready len = %d", i, n)
		}
		task := fetchTask(t, id)
		if task.Attempts != 0 {
			t.Fatalf("attempts = %d", task.Attempts)
		}
	}
}
