CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY,
    queue_name VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    state VARCHAR(50) NOT NULL, -- PENDING, QUEUED, PROCESSING, COMPLETED, FAILED
    run_at TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    attempts INT DEFAULT 0,
    max_attempts INT DEFAULT 3,
    last_error TEXT,
    locked_until TIMESTAMP WITH TIME ZONE
);

CREATE INDEX IF NOT EXISTS idx_tasks_queue_state ON tasks(queue_name, state);
CREATE INDEX IF NOT EXISTS idx_tasks_run_at ON tasks(run_at);

-- Lease sweeper: PROCESSING rows whose locked_until has passed.
CREATE INDEX IF NOT EXISTS idx_tasks_processing_lease
    ON tasks (locked_until)
    WHERE state = 'PROCESSING' AND locked_until IS NOT NULL;

-- Dispatch repair: PENDING rows that are already due.
CREATE INDEX IF NOT EXISTS idx_tasks_pending_run_at
    ON tasks (run_at)
    WHERE state = 'PENDING';
