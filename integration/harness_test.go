//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/distributed-scheduler/api"
	"github.com/distributed-scheduler/models"
	"github.com/distributed-scheduler/scheduler"
	"github.com/distributed-scheduler/storage"
	"github.com/distributed-scheduler/worker"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

var (
	pgStore    *storage.PostgresStore
	redisStore *storage.RedisStore
)

func TestMain(m *testing.M) {
	code, err := setupAndRun(m)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration setup failed: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func setupAndRun(m *testing.M) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	gin.SetMode(gin.TestMode)

	pgContainer, err := tcpostgres.Run(ctx, "postgres:15-alpine",
		tcpostgres.WithDatabase("task_db"),
		tcpostgres.WithUsername("scheduler"),
		tcpostgres.WithPassword("scheduler_pass"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return 0, fmt.Errorf("start postgres: %w", err)
	}
	defer func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer termCancel()
		_ = pgContainer.Terminate(termCtx)
	}()

	redisContainer, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		return 0, fmt.Errorf("start redis: %w", err)
	}
	defer func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer termCancel()
		_ = redisContainer.Terminate(termCtx)
	}()

	dsn, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return 0, fmt.Errorf("postgres dsn: %w", err)
	}
	if err := applySchema(ctx, dsn); err != nil {
		return 0, err
	}

	pgStore, err = storage.NewPostgresStore(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("postgres store: %w", err)
	}
	defer pgStore.Close()

	redisURL, err := redisContainer.ConnectionString(ctx)
	if err != nil {
		return 0, fmt.Errorf("redis address: %w", err)
	}
	addr := strings.TrimPrefix(redisURL, "redis://")
	redisStore, err = storage.NewRedisStore(ctx, addr, "", 0)
	if err != nil {
		return 0, fmt.Errorf("redis store: %w", err)
	}
	defer redisStore.Close()

	return m.Run(), nil
}

func applySchema(ctx context.Context, dsn string) error {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return fmt.Errorf("locate schema.sql")
	}
	body, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "schema.sql"))
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect for schema: %w", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.PgConn().Exec(ctx, string(body)).ReadAll(); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	return nil
}

func reset(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := pgStore.Pool.Exec(ctx, `TRUNCATE tasks`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if err := redisStore.Client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
}

func insertTask(t *testing.T, queue, state string, attempts, maxAttempts int, runAtSQL, lockedSQL, payload string) uuid.UUID {
	t.Helper()
	if queue == "" {
		queue = "default"
	}
	if payload == "" {
		payload = `{"ok":true}`
	}
	if runAtSQL == "" {
		runAtSQL = "NOW()"
	}
	if lockedSQL == "" {
		lockedSQL = "NULL"
	}
	id := uuid.New()
	q := fmt.Sprintf(`
		INSERT INTO tasks (id, queue_name, payload, state, run_at, attempts, max_attempts, locked_until)
		VALUES ($1, $2, $3::jsonb, $4, %s, $5, $6, %s)
	`, runAtSQL, lockedSQL)
	_, err := pgStore.Pool.Exec(context.Background(), q, id, queue, payload, state, attempts, maxAttempts)
	if err != nil {
		t.Fatalf("insert task: %v", err)
	}
	return id
}

type storedTask struct {
	State       models.TaskState
	Attempts    int
	MaxAttempts int
	LastError   *string
	LockedUntil *time.Time
	Queue       string
	Payload     []byte
	RunAt       time.Time
}

func fetchTask(t *testing.T, id uuid.UUID) storedTask {
	t.Helper()
	var task storedTask
	var state string
	err := pgStore.Pool.QueryRow(context.Background(), `
		SELECT queue_name, payload, state, run_at, attempts, max_attempts, last_error, locked_until
		FROM tasks WHERE id = $1
	`, id).Scan(&task.Queue, &task.Payload, &state, &task.RunAt, &task.Attempts, &task.MaxAttempts, &task.LastError, &task.LockedUntil)
	if err != nil {
		t.Fatalf("fetch task %s: %v", id, err)
	}
	task.State = models.TaskState(state)
	return task
}

func delayScore(t *testing.T, id uuid.UUID) (float64, bool) {
	t.Helper()
	score, err := redisStore.Client.ZScore(context.Background(), storage.DelayedSetKey, id.String()).Result()
	if err == redis.Nil {
		return 0, false
	}
	if err != nil {
		t.Fatalf("zscore: %v", err)
	}
	return score, true
}

func readyLen(t *testing.T, queue string) int64 {
	t.Helper()
	n, err := redisStore.Client.LLen(context.Background(), storage.ReadyQueueKey(queue)).Result()
	if err != nil {
		t.Fatalf("llen: %v", err)
	}
	return n
}

func postTask(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	srv := api.NewServer(pgStore, redisStore)
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func fastWorker(opts ...worker.Option) *worker.Worker {
	base := []worker.Option{
		worker.WithExecutor(worker.Evaluate),
		worker.WithRetryDelay(func(int) time.Duration { return 0 }),
	}
	return worker.NewWorker("default", pgStore, redisStore, append(base, opts...)...)
}

func newScheduler() *scheduler.Scheduler {
	return scheduler.NewScheduler(pgStore, redisStore)
}

func requireState(t *testing.T, id uuid.UUID, state models.TaskState) storedTask {
	t.Helper()
	task := fetchTask(t, id)
	if task.State != state {
		t.Fatalf("state = %s, want %s (attempts=%d last_error=%v)", task.State, state, task.Attempts, task.LastError)
	}
	return task
}

func decodeJSON(t *testing.T, raw []byte, dest any) {
	t.Helper()
	if err := json.Unmarshal(raw, dest); err != nil {
		t.Fatalf("json: %v (%s)", err, raw)
	}
}
