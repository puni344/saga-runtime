-- Saga Runtime PostgreSQL Schema v3
-- Durable payment & refund operations with monotonic fencing tokens and expiring leases.

ALTER TABLE sagas
  ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0);

CREATE TABLE IF NOT EXISTS payment_operations (
  operation_id         TEXT PRIMARY KEY,
  saga_id              TEXT NOT NULL REFERENCES sagas(saga_id) ON DELETE CASCADE,
  operation_type       TEXT NOT NULL CHECK (operation_type IN ('PAYMENT_SUBMIT', 'PAYMENT_RECONCILE', 'REFUND')),
  idempotency_key      TEXT NOT NULL,
  amount_decimal       NUMERIC(18, 4) NOT NULL CHECK (amount_decimal > 0),
  provider_payment_id  TEXT,
  provider_refund_id   TEXT,
  status               TEXT NOT NULL CHECK (
                         status IN (
                           'AUTHORIZED', 'CLAIMED', 'SUBMITTED',
                           'EXTERNAL_UNKNOWN', 'SUCCEEDED', 'FAILED', 'MANUAL_REVIEW'
                         )
                       ),
  attempt_count        INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  max_attempts         INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
  fencing_token        BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
  lease_owner          TEXT,
  lease_expires_at     TIMESTAMPTZ,
  next_retry_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_error           TEXT,
  authorized_by        TEXT NOT NULL DEFAULT 'system',
  created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (operation_type, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_payment_operations_recoverable
  ON payment_operations (next_retry_at, lease_expires_at)
  WHERE status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN');

CREATE INDEX IF NOT EXISTS idx_payment_operations_saga_id
  ON payment_operations (saga_id);
