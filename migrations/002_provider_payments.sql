-- Saga Runtime PostgreSQL Schema v2
-- Independently durable simulated payment provider boundary.
-- Transactions on provider_sim.* commit independently of public.sagas so
-- provider-side charges and refunds survive local saga rollbacks and crashes.

CREATE SCHEMA IF NOT EXISTS provider_sim;

CREATE TABLE IF NOT EXISTS provider_sim.payments (
  payment_id          TEXT PRIMARY KEY,
  provider_payment_id TEXT NOT NULL UNIQUE,
  payment_attempt_id  TEXT NOT NULL,
  order_id            TEXT NOT NULL,
  idempotency_key     TEXT NOT NULL UNIQUE,
  amount              NUMERIC(18, 4) NOT NULL CHECK (amount > 0),
  status              TEXT NOT NULL CHECK (
                        status IN ('CREATED', 'SUCCEEDED', 'FAILED', 'UNKNOWN', 'REFUNDED')
                      ),
  refunded            BOOLEAN NOT NULL DEFAULT FALSE,
  refund_id           TEXT,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_provider_payments_order_id
  ON provider_sim.payments (order_id);

CREATE TABLE IF NOT EXISTS provider_sim.refunds (
  refund_id           TEXT PRIMARY KEY,
  payment_id          TEXT NOT NULL REFERENCES provider_sim.payments(payment_id) ON DELETE RESTRICT,
  idempotency_key     TEXT NOT NULL UNIQUE,
  amount              NUMERIC(18, 4) NOT NULL CHECK (amount > 0),
  status              TEXT NOT NULL CHECK (status IN ('REFUNDED', 'FAILED', 'UNKNOWN')),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
