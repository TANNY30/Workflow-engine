-- ============================================================================
-- V2: Double-Entry Ledger Schema (Money-Transfer Saga Demo)
-- Enforces balance non-negativity, OCC versioning, and UNIQUE(idempotency_key)
-- so at-least-once activity execution guarantees exactly-once balance mutations.
-- ============================================================================

CREATE TABLE IF NOT EXISTS ledger_accounts (
    account_id    TEXT        PRIMARY KEY,
    owner_name    TEXT        NOT NULL,
    currency      TEXT        NOT NULL DEFAULT 'USD',
    balance_cents BIGINT      NOT NULL CHECK (balance_cents >= 0),
    version       BIGINT      NOT NULL DEFAULT 1,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ledger_transfers (
    transfer_id     TEXT        PRIMARY KEY,
    workflow_id     TEXT        NOT NULL,
    from_account_id TEXT        NOT NULL REFERENCES ledger_accounts(account_id),
    to_account_id   TEXT        NOT NULL REFERENCES ledger_accounts(account_id),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents > 0),
    currency        TEXT        NOT NULL DEFAULT 'USD',
    status          TEXT        NOT NULL CHECK (status IN (
        'INITIATED', 'DEBITED', 'CREDITED', 'COMPLETED', 'COMPENSATING', 'COMPENSATED', 'FAILED'
    )),
    failure_reason  TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (from_account_id <> to_account_id)
);

CREATE INDEX IF NOT EXISTS idx_ledger_transfers_workflow
    ON ledger_transfers (workflow_id);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id        UUID        PRIMARY KEY,
    transfer_id     TEXT        NOT NULL REFERENCES ledger_transfers(transfer_id),
    account_id      TEXT        NOT NULL REFERENCES ledger_accounts(account_id),
    direction       TEXT        NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents > 0),
    idempotency_key TEXT        NOT NULL UNIQUE,
    description     TEXT        NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_transfer
    ON ledger_entries (transfer_id, created_at);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_account
    ON ledger_entries (account_id, created_at DESC);
