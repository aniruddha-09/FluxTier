package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/distributed-scheduler/models"
	"github.com/distributed-scheduler/storage"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Server struct {
	router *gin.Engine
	pg     *storage.PostgresStore
	redis  *storage.RedisStore
}

func NewServer(pg *storage.PostgresStore, rdb *storage.RedisStore) *Server {
	s := &Server{
		router: gin.Default(),
		pg:     pg,
		redis:  rdb,
	}

	s.router.Use(RequestIDMiddleware())
	// Rate limit: 5 requests per second, burst capacity of 10
	s.router.Use(TokenBucketRateLimiter(rdb.Client, 5, 10))

	s.router.POST("/tasks", s.CreateTask)

	return s
}

func (s *Server) Start(addr string) error {
	return s.router.Run(addr)
}

func (s *Server) Handler() http.Handler {
	return s.router
}

type CreateTaskRequest struct {
	QueueName string          `json:"queue_name" binding:"required"`
	Payload   json.RawMessage `json:"payload" binding:"required"`
	RunAt     time.Time       `json:"run_at" binding:"required"`
}

func (s *Server) CreateTask(c *gin.Context) {
	reqID := c.GetString("request_id")
	var req CreateTaskRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	task := models.Task{
		ID:          uuid.New(),
		QueueName:   req.QueueName,
		Payload:     req.Payload,
		State:       models.StatePending,
		RunAt:       req.RunAt,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
		Attempts:    0,
		MaxAttempts: 3,
	}

	ctx := context.Background()

	// 1. Save to Postgres (Source of truth)
	_, err := s.pg.Pool.Exec(ctx,
		`INSERT INTO tasks (id, queue_name, payload, state, run_at, created_at, updated_at, attempts, max_attempts) 
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		task.ID, task.QueueName, task.Payload, task.State, task.RunAt, task.CreatedAt, task.UpdatedAt, task.Attempts, task.MaxAttempts,
	)
	if err != nil {
		log.Printf("[%s] Failed to insert task to db: %v\n", reqID, err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to save task"})
		return
	}

	// 2. Add to Redis Sorted Set
	err = s.redis.Client.ZAdd(ctx, storage.DelayedSetKey, redis.Z{
		Score:  float64(task.RunAt.UnixMilli()),
		Member: task.ID.String(),
	}).Err()

	if err != nil {
		log.Printf("[%s] Failed to add task to redis: %v\n", reqID, err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to schedule task"})
		return
	}

	log.Printf("[%s] Task created successfully. ID=%s\n", reqID, task.ID)
	c.JSON(http.StatusCreated, gin.H{
		"message": "Task created",
		"task_id": task.ID,
	})
}
