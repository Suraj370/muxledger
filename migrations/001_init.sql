-- 001_init.sql: credit ledger + export job queue.
--
-- Credit model: balance_credits is what the account owns; reserved_credits is
-- the part of it promised to in-flight exports (sum of HELD credit_holds).
-- Spendable = balance_credits - reserved_credits, which the CHECKs keep >= 0.

BEGIN;

CREATE TABLE accounts (
    id               uuid        PRIMARY KEY,
    balance_credits  bigint      NOT NULL,
    reserved_credits bigint      NOT NULL DEFAULT 0,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT accounts_balance_nonneg  CHECK (balance_credits >= 0),
    CONSTRAINT accounts_reserved_nonneg CHECK (reserved_credits >= 0),
    CONSTRAINT accounts_no_overdraft    CHECK (reserved_credits <= balance_credits)
);

CREATE TABLE export_jobs (
    id              uuid        PRIMARY KEY,
    account_id      uuid        NOT NULL REFERENCES accounts (id),
    idempotency_key text        NOT NULL,
    status          text        NOT NULL DEFAULT 'PENDING',
    cost_credits    bigint      NOT NULL,
    total_chunks    integer     NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT export_jobs_idempotency UNIQUE (account_id, idempotency_key),
    CONSTRAINT export_jobs_key_nonempty CHECK (length(idempotency_key) BETWEEN 1 AND 255),
    CONSTRAINT export_jobs_status_valid CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED')),
    CONSTRAINT export_jobs_cost_pos     CHECK (cost_credits > 0),
    CONSTRAINT export_jobs_chunks_pos   CHECK (total_chunks > 0)
);

-- One hold per job. HELD -> CAPTURED (charged) or HELD -> VOIDED (released).
CREATE TABLE credit_holds (
    id         uuid        PRIMARY KEY,
    job_id     uuid        NOT NULL UNIQUE REFERENCES export_jobs (id),
    account_id uuid        NOT NULL REFERENCES accounts (id),
    amount     bigint      NOT NULL,
    status     text        NOT NULL DEFAULT 'HELD',
    created_at timestamptz NOT NULL DEFAULT now(),
    settled_at timestamptz,
    CONSTRAINT credit_holds_amount_pos   CHECK (amount > 0),
    CONSTRAINT credit_holds_status_valid CHECK (status IN ('HELD', 'CAPTURED', 'VOIDED')),
    CONSTRAINT credit_holds_settled_iff  CHECK ((status = 'HELD') = (settled_at IS NULL))
);

CREATE INDEX idx_credit_holds_account ON credit_holds (account_id);

CREATE TABLE export_chunks (
    id               uuid        PRIMARY KEY,
    job_id           uuid        NOT NULL REFERENCES export_jobs (id),
    chunk_index      integer     NOT NULL,
    start_ms         bigint      NOT NULL,
    end_ms           bigint      NOT NULL,
    status           text        NOT NULL DEFAULT 'PENDING',
    attempts         integer     NOT NULL DEFAULT 0,
    lease_owner      text,
    lease_expires_at timestamptz,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT export_chunks_job_index    UNIQUE (job_id, chunk_index),
    CONSTRAINT export_chunks_index_nonneg CHECK (chunk_index >= 0),
    CONSTRAINT export_chunks_range_valid  CHECK (start_ms >= 0 AND end_ms > start_ms),
    CONSTRAINT export_chunks_status_valid CHECK (status IN ('PENDING', 'LEASED', 'DONE', 'FAILED')),
    CONSTRAINT export_chunks_attempts_nonneg CHECK (attempts >= 0),
    -- A lease exists exactly when the chunk is LEASED.
    CONSTRAINT export_chunks_lease_iff CHECK (
        (status = 'LEASED') = (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
    )
);

-- Workers claim with:
--   WHERE status = 'PENDING' OR (status = 'LEASED' AND lease_expires_at < now())
--   ORDER BY created_at ... FOR UPDATE SKIP LOCKED
-- Only claimable rows are indexed, so DONE/FAILED history never bloats the scan.
CREATE INDEX idx_chunks_claimable
    ON export_chunks (status, lease_expires_at, created_at)
    WHERE status IN ('PENDING', 'LEASED');

COMMIT;
