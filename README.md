# FluxTier

FluxTier is a Go task scheduler. Postgres is the source of truth for task state. Redis holds a delay set and a ready list per queue. A Gin API accepts tasks, a scheduler promotes due work, and workers execute it.

Delivery is **at-least-once**. A handler can run more than once, because a crash during `PROCESSING` is retried after the lease expires, so handlers need to be idempotent. Task ids are unique.

## Architecture

- **PostgreSQL** stores every task. States are `PENDING`, `QUEUED`, `PROCESSING`, `COMPLETED`, and `FAILED`.
- **Redis sorted set** `tasks:delayed` is the delay queue. The score is the run time in Unix milliseconds.
- **Redis lists** `queue:ready:<queue>` are the ready queues. Workers block on `BRPOP`.
- **API** `POST /tasks` inserts the row, then adds the id to the delay set. A Redis token-bucket limiter allows 5 requests per second with a burst of 10, keyed by client IP. Over the limit the API returns `429`. If the limiter cannot reach Redis it returns `500`.
- **Scheduler** runs two loops in this process:
  - every 1 second, puts due `PENDING` rows that are missing from Redis back on the delay set, then moves due members to `QUEUED` and onto the matching ready list (100 per pass)
  - every 10 seconds, reclaims expired processing leases
- **Workers** claim `QUEUED` rows, set `PROCESSING` with a 5-minute `locked_until` lease, run the handler, then mark `COMPLETED` or schedule a retry.

`main` listens on `:8080`, starts one scheduler, and starts three workers on the `default` queue. Connection strings are the local defaults in `main.go` (`postgres://scheduler:scheduler_pass@localhost:5432/task_db` and `localhost:6379`). The API, scheduler, and workers only share Postgres and Redis.

## Setup

1. Start Postgres and Redis. The compose file applies `schema.sql` the first time the Postgres volume is created:

```bash
docker compose up -d
```

After a schema change, recreate the volume:

```bash
docker compose down -v && docker compose up -d
```

2. Run the app:

```bash
go run .
```

3. Create a task. `run_at` is RFC3339. A time in the past is eligible on the next scheduler pass, about one second later. Only the `default` queue has workers in `main`.

```bash
curl -X POST http://localhost:8080/tasks \
     -H "Content-Type: application/json" \
     -d '{
       "queue_name": "default",
       "payload": {"key": "value"},
       "run_at": "2027-01-01T00:00:00Z"
     }'
```

The demo handler sleeps one second. Payloads that contain `fail_me` fail, which exercises retries.

Compiled binaries are gitignored. Build one with:

```bash
go build -o bin/fluxtier .
```

## State machine

| From | To | When |
| --- | --- | --- |
| `PENDING` | `QUEUED` | Scheduler claims a due task (`UPDATE ... WHERE state = 'PENDING'`) and pushes the id onto the ready list |
| `QUEUED` | `PROCESSING` | A worker claims it, increments `attempts`, and sets `locked_until` to 5 minutes ahead |
| `PROCESSING` | `COMPLETED` | The handler succeeds and the row is still `PROCESSING` |
| `PROCESSING` | `PENDING` | The handler fails and `attempts < max_attempts` (default 3). `run_at` becomes now plus the backoff, and the id is added to the delay set |
| `PROCESSING` | `FAILED` | The handler fails at the attempt limit, or the lease sweeper finds an expired lease that is already out of attempts |
| `PROCESSING` | `PENDING` | The lease sweeper finds `locked_until < now()` and attempts remain |

Completion and failure updates require `state = 'PROCESSING'`. If the sweeper has already reclaimed the row, a late worker does not overwrite it.

If the ready-list push fails after the row becomes `QUEUED`, the scheduler sets the row back to `PENDING` and leaves the delay-set member in place. A Postgres error while claiming a due id also leaves that member in place. Due `PENDING` rows missing from Redis are inserted again on the next dispatch pass, including a task whose delay-set write failed and whose `run_at` has since arrived.

## Lease sweeper

Claiming a task sets `locked_until`. If the worker stops before it finishes, the row stays `PROCESSING` until that time. Every 10 seconds the scheduler:

1. Locks up to 100 expired rows with `SELECT ... FOR UPDATE SKIP LOCKED` where `state = 'PROCESSING' AND locked_until < now()`. A `PROCESSING` row with a null `locked_until` is left alone.
2. When `attempts >= max_attempts` and `max_attempts > 0`, sets `FAILED` and `last_error` to `processing lease expired`.
3. Otherwise sets `PENDING`, clears `locked_until`, sets `run_at` to now, stores the same `last_error`, and adds the id to `tasks:delayed`.

`max_attempts <= 0` does not cap retries.

Concurrent schedulers take disjoint rows because of `SKIP LOCKED`. The delay-set claim does not use a row lock. It uses `UPDATE ... WHERE state = 'PENDING'`, so only one scheduler's update matches. The others see no row and remove the id from the delay set.

## Retries

A failed attempt waits `2^attempts` seconds before it is due again: 2s, then 4s, then 8s, and so on, capped at `2^16` seconds. `attempts` increments when the worker claims the task, so a crash counts toward the budget once the sweeper observes that incremented value. The default `max_attempts` is 3.

## Tests

Unit tests do not need Docker:

```bash
go test ./...
```

Integration tests start Postgres 15 and Redis 7 with [testcontainers-go](https://golang.testcontainers.org/):

```bash
go test -tags=integration ./...
```

GitHub Actions runs `gofmt`, `go vet`, the unit tests, and the integration tests on pull requests and on pushes to `main`.
