-- Saga Runtime PostgreSQL Schema v1
-- Core saga aggregate, ledger-backed snapshot, rail payment mirror, and webhook events.

CREATE TABLE IF NOT EXISTS sagas (
  saga_id             TEXT PRIMARY KEY,
  idempotency_key     TEXT NOT NULL UNIQUE,
  payment_intent_id   TEXT NOT NULL,
  amount_minor        NUMERIC(18, 4) NOT NULL CHECK (amount_minor > 0),
  state               TEXT NOT NULL CHECK (
                        state IN (
                          'CREATED', 'AUTHORIZED', 'PROCESSING',
                          'EXTERNAL_UNKNOWN', 'RECONCILING', 'SUCCEEDED',
                          'COMPENSATING', 'REFUNDED', 'FAILED'
                        )
                      ),
  provider_payment_id TEXT,
  snapshot            JSONB NOT NULL,
  version             INTEGER NOT NULL CHECK (version >= 1),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sagas_provider_payment_id
  ON sagas (provider_payment_id)
  WHERE provider_payment_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sagas_updated_at
  ON sagas (updated_at);

CREATE TABLE IF NOT EXISTS rail_payments (
  payment_id          TEXT PRIMARY KEY,
  provider_payment_id TEXT,
  payment_attempt_id  TEXT,
  order_id            TEXT,
  amount              NUMERIC(18, 4) NOT NULL CHECK (amount > 0),
  status              TEXT NOT NULL,
  idempotency_key     TEXT,
  refunded            BOOLEAN NOT NULL DEFAULT FALSE,
  refund_id           TEXT,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_rail_payments_idempotency_key
  ON rail_payments (idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS events (
  event_id            TEXT PRIMARY KEY,
  provider_payment_id TEXT,
  event_type          TEXT NOT NULL,
  received_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  payload_hash        TEXT,
  signature           TEXT,
  applied_at          TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_events_received_at
  ON events (received_at);
