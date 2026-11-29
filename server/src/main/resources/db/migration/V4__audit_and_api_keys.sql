-- ============================================================================
-- V4: Security (Hashed API Keys) and Audit Trail
-- ============================================================================

CREATE TABLE IF NOT EXISTS api_keys (
    key_id      UUID        PRIMARY KEY,
    key_hash    TEXT        NOT NULL UNIQUE,
    namespace   TEXT        NOT NULL,
    role        TEXT        NOT NULL CHECK (role IN ('ADMIN', 'WORKER', 'CLIENT')),
    description TEXT        NOT NULL DEFAULT '',
    active      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit_logs (
    log_id      BIGSERIAL   PRIMARY KEY,
    namespace   TEXT        NOT NULL,
    actor       TEXT        NOT NULL,
    action      TEXT        NOT NULL,
    resource_id TEXT        NOT NULL,
    details     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_logs_namespace_time
    ON audit_logs (namespace, created_at DESC);
