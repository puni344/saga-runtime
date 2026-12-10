# Saga Runtime S1 — Persistence Abstraction & Provider Boundary

## 1. Internal Dependency & Ownership Map

| Component | Module | Owns Business State? | Performs Durable Writes? | Owns External Effects? | Atomic Tx Boundary? | Process-Local State? |
|---|---|---|---|---|---|---|
| HTTP Boundary | `src/server.js` | No | Delegates via `adapter` (`store.asAsync()`) | No | No | `server` socket, `adapter._store._locks` |
| Persistence Contract | `src/persistence/contract.js` | No | Contract definition only | No | Defines atomic commit boundary | None |
| SQLite Reference Adapter | `src/persistence/sqlite-store.js` (`SqliteStore`, `AsyncSqliteAdapter`) | Holds hydrated snapshot cache `this.sagas` + `this._versions` | Yes (`sagas`, `rail_payments`, `events` in `data/sagas.db`) | No | Yes (`BEGIN IMMEDIATE ... COMMIT` over saga + rail row + event row) | `this.sagas`, `this._versions`, `this._locks` |
| Saga State Machine | `src/saga.js` (`SagaEngine`) | In-memory aggregate state during transition | Calls `this.store.save(this)` | Invokes `this.rail` methods | Relies on `Store.save()` | `SagaEngine` instance fields + `_pendingEvent` |
| Payment Rail Simulator | `src/rail.js` (`PaymentRailSimulator`) | No (emulates provider) | No (piggybacks on `Store.save()` for `rail_payments`) | Yes (simulated `createOrder`, `submitPayment`, `getPaymentStatus`, `refundPayment`) | None of its own | `this._payments`, `_failMode`, `_refundFailMode` |
| Provider Contract | `src/rail-contract.js` | No | Contract definition only | No | Documents external boundary | None |
| Invariant Verifier | `src/verifier.js` | No (pure verifier) | No | No | No | None |
| Webhook HMAC | `src/webhook.js` | No (pure crypto) | No | No | No | None |
| AI Risk & Policy | `src/ai/risk-analyzer.js`, `src/ai/policy.js`, `src/ai/schema.js` | No (advisory interpretation + pure rules) | No | Optional `LLMRiskAnalyzer` HTTP call when `AI_API_KEY` set | No | None |

## 2. Synchronous vs. Asynchronous Callers

- **Synchronous reference callers preserved:** `demo/crash-recovery.js`, `tests/saga.test.js`, `tests/security-hardening.test.js`, `tests/verifier.test.js`, `tests/webhook.test.js`, and `SagaEngine.run()`/`benchmark()` rely on synchronous `SqliteStore` methods (`begin`, `load`, `save`, `delete`, `list`, `hasEvent`, `recordEvent`, `listEvents`, `findSagaByProviderPaymentId`) and synchronous `SagaEngine` methods (`reconcile`, `compensate`, `applyEvent`, `resolveReview`). Both `src/safety-scorecard.js` and `demo/excellence-demo.js` now `await` Promise-returning persistence/engine calls cleanly.
- **Async-compatible HTTP boundary (`src/server.js`):** Every HTTP endpoint operates exclusively through `adapter = store.asAsync()` (`assertPersistenceAdapter(adapter)` with `isAsync === true`) and `await`s `adapter.begin`, `adapter.load`, `adapter.save`, `adapter.list`, `adapter.hasEvent`, `adapter.recordEvent`, `adapter.listEvents`, `adapter.findSagaByProviderPaymentId`, `adapter.healthCheck`, plus `SagaEngine` async methods (`attempt`, `retry`, `reconcileAsync`, `compensateAsync`, `applyEventAsync`, `resolveReviewAsync`). Error responses map `CONCURRENT_ACCESS` -> `409`, `BODY_TOO_LARGE` -> `413`, `PERSISTED_STATE_CORRUPT`/`STORE_NOT_READY` -> `503`, and validation/JSON errors -> `400`.
- **Pre-execution async-guard & explicit versioned snapshots:** `SagaEngine._assertSyncStore()` checks `isAsyncPersistenceStore(this.store)` (`store.isAsync === true`) **before** invoking any persistence call or mutating durable state, throwing `ASYNC_STORE_REQUIRES_ASYNC_METHOD` with zero initiated writes or unhandled rejections. `getVersionedSnapshot(sagaId)` returns a deep-cloned `{ sagaId, snapshot, version }` pair, and `SagaEngine._expectedVersion` preserves the loaded decision base across `save(saga, this._expectedVersion)` regardless of separate reads.

## 3. Single-Process vs. Future Distributed Guarantees

- **Guaranteed today (single process or shared local SQLite file):**
  - `UNIQUE (idempotency_key)` on `sagas` prevents duplicate saga creation under concurrent `begin()` calls.
  - `BEGIN IMMEDIATE` + `version` compare-and-swap in `SqliteStore.save()` rejects stale writers with `CONCURRENT_ACCESS`.
  - `events.event_id PRIMARY KEY` + `INSERT OR IGNORE` deduplicates webhook deliveries.
- **Still single-process today (addressed in S2 PostgreSQL + multi-replica phase):**
  - `SqliteStore._locks` (`withLock`) is an in-memory map; across multiple Node.js processes, two containers do not share `_locks` or `this.sagas`.
  - `AsyncSqliteAdapter.load()` intentionally retains `SqliteStore`'s hydrated snapshot cache to preserve baseline stale-writer rejection semantics (`tests/process-restart.test.js`), whereas `getSnapshot()`, `getVersion()`, `list()`, and `findSagaByProviderPaymentId()` query SQLite directly.
  - In S2, `PostgresStore` will use authoritative DB reads on `load()` and PostgreSQL row-level locking (`SELECT ... FOR UPDATE`) / optimistic `WHERE version = $expected` updates without process-local snapshot caches.

## 4. Payment Provider Durability Boundary (`src/rail-contract.js`)

A real payment gateway executes and persists charges **independently** of the application database. A crash between `submitPayment()` returning success (or timing out) and `Store.save()` committing must still leave the charge durable on the provider side so post-crash `getPaymentStatus()` recovers truth.

**Current `PaymentRailSimulator` limitations (documented, not disguised):**
1. `_payments` is an in-memory JavaScript object hydrated at `Store` startup from the `rail_payments` table in `sagas.db`.
2. In `Store.save()`, the `sagas` snapshot and `rail_payments` row commit inside the **same** SQLite transaction. Therefore, if a real `SIGKILL` occurred *inside* `Store.save()` during `submitPayment`, the simulator's charge would roll back with the local saga rather than surviving independently like a real gateway.
3. `_failMode` and `_refundFailMode` are transient process-local flags, not durable provider state.

Separating `rail_payments` into an independently durable provider store / table written at `submitPayment()` time (outside the saga commit transaction) is scoped for S2.
