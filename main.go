package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/distributed-scheduler/api"
	"github.com/distributed-scheduler/scheduler"
	"github.com/distributed-scheduler/storage"
	"github.com/distributed-scheduler/worker"
)

func main() {
	ctx := context.Background()

	pgURL := "postgres://scheduler:scheduler_pass@localhost:5432/task_db"
	redisAddr := "localhost:6379"

	pgStore, err := storage.NewPostgresStore(ctx, pgURL)
	if err != nil {
		log.Fatalf("Failed to connect to Postgres: %v", err)
	}
	defer pgStore.Close()

	redisStore, err := storage.NewRedisStore(ctx, redisAddr, "", 0)
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	defer redisStore.Close()

	log.Println("Database and Redis connected successfully.")

	// Start API Server
	apiServer := api.NewServer(pgStore, redisStore)
	go func() {
		log.Println("Starting API server on :8080")
		if err := apiServer.Start(":8080"); err != nil {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	// Start Scheduler
	sched := scheduler.NewScheduler(pgStore, redisStore)
	sched.Start()
	defer sched.Stop()

	// Start Workers (e.g., 3 standard workers for "default" queue)
	workers := make([]*worker.Worker, 3)
	for i := 0; i < 3; i++ {
		workers[i] = worker.NewWorker("default", pgStore, redisStore)
		workers[i].Start()
		defer workers[i].Stop()
	}

	// Graceful Shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down Distributed Task Scheduler...")
}
