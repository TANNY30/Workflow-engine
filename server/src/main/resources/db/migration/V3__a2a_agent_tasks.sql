-- ============================================================================
-- V3: A2A Durable Multi-Agent Task Runner Schema
-- Tracks agent step checkpoints with UNIQUE(idempotency_key) so crashed agents
-- or workers never duplicate side-effecting tool calls.
-- ============================================================================

CREATE TABLE IF NOT EXISTS a2a_tasks (
    task_id         TEXT        PRIMARY KEY,
    workflow_id     TEXT        NOT NULL,
    agent_name      TEXT        NOT NULL,
    step_name       TEXT        NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    idempotency_key TEXT        NOT NULL UNIQUE,
    input_json      JSONB       NOT NULL DEFAULT '{}'::jsonb,
    artifact_json   JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_a2a_tasks_workflow
    ON a2a_tasks (workflow_id, created_at);
