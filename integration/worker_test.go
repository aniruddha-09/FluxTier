//go:build integration

package integration

import (
	"sync"
	"testing"

	"github.com/distributed-scheduler/models"
)

func TestWorkerCompletesQueuedTask(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StateQueued), 0, 3, "NOW()", "NULL", `{"ok":true}`)

	fastWorker().Process(id.String())

	task := requireState(t, id, models.StateCompleted)
	if task.Attempts != 1 || task.LockedUntil != nil || task.LastError != nil {
		t.Fatalf("task = %+v", task)
	}
}

func TestWorkerRetriesThenFailsUsingRowMaxAttempts(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StateQueued), 0, 2, "NOW()", "NULL", `{"fail_me":true}`)

	fastWorker().Process(id.String())
	retried := requireState(t, id, models.StatePending)
	if retried.Attempts != 1 || retried.LockedUntil != nil || retried.LastError == nil || *retried.LastError != "simulated execution error" {
		t.Fatalf("after first failure: %+v", retried)
	}
	if _, ok := delayScore(t, id); !ok {
		t.Fatal("retry was not written to the delay set")
	}

	newScheduler().DispatchDue(t.Context())
	requireState(t, id, models.StateQueued)

	fastWorker().Process(id.String())
	failed := requireState(t, id, models.StateFailed)
	if failed.Attempts != 2 || failed.LockedUntil != nil || failed.LastError == nil || *failed.LastError != "simulated execution error" {
		t.Fatalf("after second failure: %+v", failed)
	}
	if _, ok := delayScore(t, id); ok {
		t.Fatal("permanently failed task stayed on the delay set")
	}

	fastWorker().Process(id.String())
	again := requireState(t, id, models.StateFailed)
	if again.Attempts != 2 {
		t.Fatalf("attempts changed after a second claim attempt: %d", again.Attempts)
	}
}

func TestWorkerIgnoresTaskThatIsNotQueued(t *testing.T) {
	reset(t)
	id := insertTask(t, "default", string(models.StatePending), 0, 3, "NOW()", "NULL", `{"ok":true}`)
	fastWorker().Process(id.String())
	task := requireState(t, id, models.StatePending)
	if task.Attempts != 0 {
		t.Fatalf("attempts = %d", task.Attempts)
	}
}

func TestTwoWorkersClaimATaskOnce(t *testing.T) {
	for i := 0; i < 15; i++ {
		reset(t)
		id := insertTask(t, "default", string(models.StateQueued), 0, 3, "NOW()", "NULL", `{"ok":true}`)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			fastWorker().Process(id.String())
		}()
		go func() {
			defer wg.Done()
			fastWorker().Process(id.String())
		}()
		wg.Wait()

		task := requireState(t, id, models.StateCompleted)
		if task.Attempts != 1 {
			t.Fatalf("iteration %d attempts = %d", i, task.Attempts)
		}
	}
}
