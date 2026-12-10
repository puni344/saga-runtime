# Saga Runtime S2 — PostgreSQL Persistence & Independent Provider Boundary

## 1. Schema & Versioned Migrations (`migrations/` + `src/persistence/migrate.js`)
- `migrations/001_init.sql`: Creates `public.sagas`, `public.rail_payments`, and `public.events` with PK/UNIQUE/CHECK constraints and partial indexes (`idx_sagas_provider_payment_id`, `idx_rail_payments_idempotency_key`).
- `migrations/002_provider_payments.sql`: Creates an isolated schema `provider_sim` (`provider_sim.payments`, `provider_sim.refunds`) representing an independently durable simulated external payment provider.
- `runMigrations()` serializes concurrent execution using `pg_advisory_lock(847291002)`, applies each SQL migration inside an explicit transaction, records SHA-256 checksums in `schema_migrations`, rolls back failed migrations cleanly, and rejects checksum drift or incompatible schema versions (`verifySchemaVersion()`).

## 2. Independent Provider Durability & Recovery Protocol (`src/rail-durable.js`)
- `PostgresProviderRail` uses its own connection pool and transaction boundaries against `provider_sim.*`, **outside** `PostgresStore.save()`'s `sagas` transaction.
- **Recovery protocol:**
  1. `PostgresStore.begin()` durably stores `{ sagaId, paymentIntentId, idempotencyKey, amount }` at `version = 1` before any provider call.
  2. `SagaEngine.attempt()` submits `submitPaymentAsync(orderId, amount, idempotencyKey)` which commits atomically to `provider_sim.payments` (`UNIQUE(idempotency_key)`).
  3. If the application crashes, aborts locally, or fails optimistic CAS *after* external commit, `provider_sim.payments` preserves the payment record independently.
  4. A new worker reloads the saga (`CREATED` or `EXTERNAL_UNKNOWN`), calls `attempt()` / `reconcileAsync()`, queries/re-submits by stable `idempotencyKey`, observes the existing `provider_payment_id` without issuing a second charge, and commits `commitLedger()` once.
- **Boundary honesty:** This establishes single-instance PostgreSQL + independent durable provider recovery. Multi-replica HTTP load balancing, Nginx upstream routing, distributed recovery workers, and load/chaos testing remain scoped for S3.

## 3. Configuration (`src/persistence/factory.js`)
- `STORE_BACKEND`: `sqlite` (default) or `postgres`. Any other value throws `INVALID_STORE_BACKEND`.
- `DATABASE_URL` (or `PGHOST` / standard libpq variables): required when `STORE_BACKEND=postgres`. Missing configuration or connectivity failure terminates startup cleanly; never falls back to SQLite.
- `PG_POOL_MAX`, `PG_PROVIDER_POOL_MAX`, `PG_CONNECT_TIMEOUT_MS`, `PG_STATEMENT_TIMEOUT_MS`, `PG_AUTO_MIGRATE`: bounded pool and timeout controls.
