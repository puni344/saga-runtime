# ADR 002: Pinned `pg` PostgreSQL Adapter & Schema Design

## Decision
Introduce `PostgresStore` (`src/persistence/postgres-store.js`) using pinned `pg@8.23.1` without an ORM, configured via `STORE_BACKEND=postgres` and `DATABASE_URL` (`src/persistence/factory.js`). Preserve `SqliteStore` (`src/persistence/sqlite-store.js`) as the standalone local reference implementation when `STORE_BACKEND=sqlite` (default). Never silently fall back to SQLite when PostgreSQL is selected and unavailable.

## Rationale
- **`pg` without an ORM:** Payment saga persistence relies on explicit transaction boundaries (`BEGIN ISOLATION LEVEL READ COMMITTED ... COMMIT / ROLLBACK`), row-level locking (`SELECT ... FOR UPDATE`), `INSERT ... ON CONFLICT DO NOTHING`, and optimistic version compare-and-swap (`UPDATE ... WHERE saga_id = $6 AND version = $7`). Raw SQL via parameterized `pg` queries makes every transaction boundary explicit and keeps the dependency surface minimal (`pg@8.23.1` only).
- **Monetary representation (`NUMERIC(18, 4)`):** Binary floats (`REAL` / `DOUBLE PRECISION`) are avoided for monetary amounts (`sagas.amount_minor`, `rail_payments.amount`, `provider_sim.payments.amount`, `provider_sim.refunds.amount`). Existing finite positive numeric currency semantics are preserved and constraint-checked (`CHECK (amount > 0)`).
- **`JSONB` snapshot trade-offs:** `sagas.snapshot JSONB` retains full compatibility with `SagaEngine.toResult()` snapshots and structured AI context while promoting authoritative query/constraint fields (`idempotency_key`, `payment_intent_id`, `amount_minor`, `state`, `provider_payment_id`, `version`) to typed relational columns with indexes and `CHECK` constraints. Trade-off: snapshot schema evolution requires JSON defaults on load (`SagaEngine` constructor) until normalized further in later phases.

## Concurrency & Failure Classification
- **Absent-row creation race (`begin()`):** `SELECT FOR UPDATE` cannot lock a row that does not exist yet. `PostgresStore.begin()` uses `INSERT INTO sagas (...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING ...` followed by authoritative `SELECT` on conflict to resolve concurrent identical creation safely.
- **State mutations (`save()`):** Uses `READ COMMITTED` + `SELECT version FROM sagas WHERE saga_id = $1 FOR UPDATE` + `UPDATE ... WHERE version = $expected`. Stale writers throw `CONCURRENT_ACCESS`.
- **Retry semantics:** Connection/timeout/serialization errors (`40001`, `40P01`, `57P01`, `57014`, `ECONNREFUSED`) must **never** blindly re-execute an external charge outside a transaction; recovery must reload authoritative saga state and reconcile against durable provider state (`provider_sim.payments`).
