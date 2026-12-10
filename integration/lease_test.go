//go:build integration

package integration

import (
	"sync"
	"testing"
	"time"

	"github.com/distributed-scheduler/models"
	"github.com/distributed-scheduler/scheduler"
	"github.com/distributed-scheduler/worker"
)

func TestLeaseReclaimRequeuesAndWorkerCanFinish(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StateProcessing), 1, 3, "NOW()", "NOW() - INTERVAL '1 minute'", `{"ok":true}`)

	stats, err := newScheduler().ReclaimExpiredLeases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Requeued != 1 || stats.Failed != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	task := requireState(t, id, models.StatePending)
	if task.Attempts != 1 || task.LockedUntil != nil || task.LastError == nil || *task.LastError != scheduler.LeaseExpiredReason {
		t.Fatalf("task = %+v", task)
	}
	if _, ok := delayScore(t, id); !ok {
		t.Fatal("reclaimed task was not enqueued")
	}

	newScheduler().DispatchDue(t.Context())
	requireState(t, id, models.StateQueued)
	fastWorker().Process(id.String())
	done := requireState(t, id, models.StateCompleted)
	if done.Attempts != 2 || done.LockedUntil != nil {
		t.Fatalf("completed task = %+v", done)
	}
}

func TestLeaseReclaimFailsWhenBudgetIsSpent(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StateProcessing), 3, 3, "NOW()", "NOW() - INTERVAL '1 minute'", `{"ok":true}`)

	stats, err := newScheduler().ReclaimExpiredLeases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Requeued != 0 || stats.Failed != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	task := requireState(t, id, models.StateFailed)
	if task.LockedUntil != nil || task.LastError == nil || *task.LastError != scheduler.LeaseExpiredReason {
		t.Fatalf("task = %+v", task)
	}
	if _, ok := delayScore(t, id); ok {
		t.Fatal("failed task was enqueued")
	}
}

func TestLeaseReclaimIgnoresActiveAndUnrelatedRows(t *testing.T) {
	reset(t)
	active := insertTask(t, "default", string(models.StateProcessing), 1, 3, "NOW()", "NOW() + INTERVAL '5 minutes'", `{"ok":true}`)
	noLease := insertTask(t, "default", string(models.StateProcessing), 1, 3, "NOW()", "NULL", `{"ok":true}`)
	completed := insertTask(t, "default", string(models.StateCompleted), 1, 3, "NOW()", "NOW() - INTERVAL '1 minute'", `{"ok":true}`)
	pending := insertTask(t, "default", string(models.StatePending), 0, 3, "NOW() - INTERVAL '1 minute'", "NOW() - INTERVAL '1 minute'", `{"ok":true}`)

	stats, err := newScheduler().ReclaimExpiredLeases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Requeued != 0 || stats.Failed != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	requireState(t, active, models.StateProcessing)
	if fetchTask(t, active).LockedUntil == nil {
		t.Fatal("active lease was cleared")
	}
	requireState(t, noLease, models.StateProcessing)
	requireState(t, completed, models.StateCompleted)
	requireState(t, pending, models.StatePending)
}

func TestLeaseReclaimIsSingleWinner(t *testing.T) {
	for i := 0; i < 15; i++ {
		reset(t)
		id := insertTask(t, "default", string(models.StateProcessing), 1, 3, "NOW()", "NOW() - INTERVAL '1 minute'", `{"ok":true}`)

		var wg sync.WaitGroup
		var mu sync.Mutex
		var requeued, failed int
		errCh := make(chan error, 2)
		for n := 0; n < 2; n++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				stats, err := newScheduler().ReclaimExpiredLeases(t.Context())
				if err != nil {
					errCh <- err
					return
				}
				mu.Lock()
				requeued += stats.Requeued
				failed += stats.Failed
				mu.Unlock()
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		if requeued != 1 || failed != 0 {
			t.Fatalf("iteration %d requeued=%d failed=%d", i, requeued, failed)
		}
		requireState(t, id, models.StatePending)
		if _, ok := delayScore(t, id); !ok {
			t.Fatalf("iteration %d missing delay member", i)
		}
	}
}

func TestLateWorkerDoesNotOverwriteReclaimedTask(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StateQueued), 0, 3, "NOW()", "NULL", `{"ok":true}`)

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	letGo := func() { once.Do(func() { close(release) }) }
	t.Cleanup(letGo)

	w := fastWorker(worker.WithExecutor(func([]byte) error {
		close(started)
		<-release
		return nil
	}))

	done := make(chan struct{})
	go func() {
		w.Process(id.String())
		close(done)
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start executing")
	}

	claimed := fetchTask(t, id)
	if claimed.State != models.StateProcessing || claimed.Attempts != 1 {
		t.Fatalf("claimed = %+v", claimed)
	}
	if claimed.LockedUntil == nil || !claimed.LockedUntil.After(time.Now().Add(4*time.Minute)) {
		t.Fatalf("locked_until = %v", claimed.LockedUntil)
	}

	if _, err := pgStore.Pool.Exec(t.Context(), `UPDATE tasks SET locked_until = NOW() - INTERVAL '1 minute' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	stats, err := newScheduler().ReclaimExpiredLeases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Requeued != 1 {
		t.Fatalf("stats = %+v", stats)
	}

	letGo()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not return")
	}

	task := requireState(t, id, models.StatePending)
	if task.Attempts != 1 || task.LastError == nil || *task.LastError != scheduler.LeaseExpiredReason {
		t.Fatalf("task = %+v", task)
	}
}
