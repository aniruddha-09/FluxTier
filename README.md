# Distributed Task Scheduler (Go)

A highly reliable and distributed task scheduler designed to handle thousands of delayed tasks with "Exactly-Once" delivery semantics. 

## Architecture
- **PostgreSQL**: Serves as the Source of Truth. All task states (`PENDING`, `QUEUED`, `PROCESSING`, `COMPLETED`, `FAILED`) are tracked here.
- **Redis (Sorted Sets)**: Acts as the Delay Queue. Provides fast O(log N) inserts and polling based on execution time.
- **Redis (Lists)**: The Ready Queue where workers block via `BRPOP`.
- **API Producer**: Receives HTTP `POST` requests, protected by a Token-Bucket Rate Limiter (Redis Lua script).
- **Scheduler**: A daemon that sweeps Redis Sorted Sets for tasks whose trigger time has passed and conditionally moves them to the Ready Queue.
- **Workers**: Decoupled consumer nodes that pull from Ready Queue and safely execute tasks.

## Setup & Run

1. Start Infrastructure: 
```bash
docker-compose up -d
```
2. Run Scheduler App:
```bash
go mod tidy
go run main.go
```
3. Send a task:
```bash
curl -X POST http://localhost:8080/tasks \
     -H "Content-Type: application/json" \
     -d '{
       "queue_name": "default",
       "payload": {"key": "value"},
       "run_at": "2026-03-22T20:00:00Z"
     }'
```

## Edge Case Handling

### 1. The "Thundering Herd" Problem
When multiple Scheduler instances run concurrently, they all might try to poll the delayed queue and dispatch tasks, causing severe contention on the database and Redis.
**Solution**: 
- **API Load Shedding**: Prevented by utilizing a highly scalable Redis-backed Token-Bucket rate limiter, shedding excess load before it even reaches Postgres.
- **Scheduler Synchronization via PostgreSQL**: Instead of locking the whole table, Schedulers run an atomic `UPDATE tasks SET state = 'QUEUED' WHERE id = ? AND state = 'PENDING' RETURNING queue_name`. Even if multiple Schedulers fetch the same taskID from Redis simultaneously, only the first one to hit Postgres succeeds in transitioning the state. The others encounter `pgx.ErrNoRows` and dynamically drop the task. This essentially behaves similarly to `SKIP LOCKED` but is entirely safe against deadlocks. This eliminates the need for heavyweight distributed locks like Redlock.

### 2. Double Processing (Exactly-Once Semantics)
If a worker crashes mid-processing, or a network partition delays a Redis acknowledge, the system risks processing the task twice.
**Solution**:
- **Strict Postgres State Transitions**: A worker claims a task by firing an atomic SQL query: `UPDATE tasks SET state = 'PROCESSING' WHERE id = ? AND state = 'QUEUED'`. The database dictates ownership.
- **Idempotency**: Tasks are inherently considered idempotent on the Database level using their unique UUID primary key constraint.
- **Resiliency & Crash Recovery**: When a task moves to `PROCESSING`, a `locked_until` lease (e.g., +5 minutes) is set. A sweeper daemon or recurring cron easily identifies zombies by finding `locked_until < NOW()` and reverts them back to `PENDING`.
- **Exponential Backoff**: Transient process failures naturally fall back to the Redis Delayed Set, computing the new activation timestamp as an exponential function of their retries limit (`attempts`).
