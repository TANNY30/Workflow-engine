-- ============================================================================
-- V1: Chronos Durable Workflow Engine Core Schema
-- Event-sourced history with Optimistic Concurrency Control (OCC),
-- deterministic shard routing, SKIP LOCKED task queues, and durable timers.
-- ============================================================================

CREATE TABLE IF NOT EXISTS workflow_executions (
    namespace            TEXT        NOT NULL,
    workflow_id          TEXT        NOT NULL,
    run_id               UUID        NOT NULL,
    shard_id             INTEGER     NOT NULL CHECK (shard_id >= 0),
    workflow_type        TEXT        NOT NULL,
    task_queue           TEXT        NOT NULL,
    status               TEXT        NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED', 'CANCELED', 'TIMED_OUT')),
    input_json           JSONB       NOT NULL DEFAULT '{}'::jsonb,
    result_json          JSONB,
    error_json           JSONB,
    next_event_id        BIGINT      NOT NULL DEFAULT 1 CHECK (next_event_id >= 1),
    execution_timeout_at TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at         TIMESTAMPTZ,
    PRIMARY KEY (namespace, workflow_id, run_id)
);

-- Guarantees at most one RUNNING execution per (namespace, workflow_id)
CREATE UNIQUE INDEX IF NOT EXISTS uq_workflow_running
    ON workflow_executions (namespace, workflow_id)
    WHERE status = 'RUNNING';

CREATE INDEX IF NOT EXISTS idx_workflow_executions_status_created
    ON workflow_executions (namespace, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_workflow_executions_timeout
    ON workflow_executions (execution_timeout_at)
    WHERE status = 'RUNNING' AND execution_timeout_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_workflow_executions_shard
    ON workflow_executions (shard_id, status);

-- Append-only Event History (Source of Truth for Deterministic Replay)
CREATE TABLE IF NOT EXISTS history_events (
    namespace    TEXT        NOT NULL,
    workflow_id  TEXT        NOT NULL,
    run_id       UUID        NOT NULL,
    event_id     BIGINT      NOT NULL CHECK (event_id >= 1),
    shard_id     INTEGER     NOT NULL,
    event_type   TEXT        NOT NULL,
    payload_json JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (namespace, workflow_id, run_id, event_id),
    FOREIGN KEY (namespace, workflow_id, run_id)
        REFERENCES workflow_executions (namespace, workflow_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_history_events_shard_run
    ON history_events (shard_id, run_id, event_id);

-- Durable Task Queues (Workflow Tasks & Activity Tasks)
CREATE TABLE IF NOT EXISTS task_queues (
    task_id                   UUID        PRIMARY KEY,
    shard_id                  INTEGER     NOT NULL,
    namespace                 TEXT        NOT NULL,
    task_queue                TEXT        NOT NULL,
    task_type                 TEXT        NOT NULL CHECK (task_type IN ('WORKFLOW', 'ACTIVITY')),
    workflow_id               TEXT        NOT NULL,
    run_id                    UUID        NOT NULL,
    scheduled_event_id        BIGINT      NOT NULL,
    activity_type             TEXT,
    activity_id               TEXT,
    input_json                JSONB       NOT NULL DEFAULT '{}'::jsonb,
    attempt                   INTEGER     NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    max_attempts              INTEGER     NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    retry_policy_json         JSONB,
    status                    TEXT        NOT NULL CHECK (status IN ('PENDING', 'LEASED', 'COMPLETED', 'FAILED', 'CANCELED')),
    worker_id                 TEXT,
    visible_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_expires_at          TIMESTAMPTZ,
    start_to_close_timeout_ms BIGINT      NOT NULL DEFAULT 30000 CHECK (start_to_close_timeout_ms > 0),
    heartbeat_timeout_ms      BIGINT,
    last_heartbeat_at         TIMESTAMPTZ,
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (namespace, workflow_id, run_id)
        REFERENCES workflow_executions (namespace, workflow_id, run_id)
        ON DELETE CASCADE
);

-- Fast SKIP LOCKED polling index
CREATE INDEX IF NOT EXISTS idx_task_queues_poll
    ON task_queues (namespace, task_queue, task_type, visible_at, created_at)
    WHERE status = 'PENDING';

-- Fast expired lease / timeout reaper index
CREATE INDEX IF NOT EXISTS idx_task_queues_lease_expiry
    ON task_queues (lease_expires_at)
    WHERE status = 'LEASED';

-- Prevent duplicate active WORKFLOW tasks for the same run
CREATE UNIQUE INDEX IF NOT EXISTS uq_active_workflow_task
    ON task_queues (namespace, workflow_id, run_id)
    WHERE task_type = 'WORKFLOW' AND status IN ('PENDING', 'LEASED');

-- Durable Timers (workflow.sleep)
CREATE TABLE IF NOT EXISTS timers (
    timer_id         UUID        PRIMARY KEY,
    shard_id         INTEGER     NOT NULL,
    namespace        TEXT        NOT NULL,
    workflow_id      TEXT        NOT NULL,
    run_id           UUID        NOT NULL,
    started_event_id BIGINT      NOT NULL,
    fire_at          TIMESTAMPTZ NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('PENDING', 'FIRED', 'CANCELED')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    fired_at         TIMESTAMPTZ,
    FOREIGN KEY (namespace, workflow_id, run_id)
        REFERENCES workflow_executions (namespace, workflow_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_timers_due
    ON timers (fire_at)
    WHERE status = 'PENDING';
