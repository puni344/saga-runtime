# ADR-001: Explicit Persistence Contract & Async Adapter Boundary (Saga S1)

- **Status:** Accepted (Phase S1)
- **Context Commit:** `bed5187ade2ae82e200e7457e8ab92a6b3a545bb`

## Problem

`src/store.js` previously coupled SQLite (`node:sqlite` `DatabaseSync`), in-process hydration caches (`this.sagas`, `this._versions`), synchronous method signatures, and HTTP request handling in `src/server.js`. Migrating directly to PostgreSQL without first isolating a persistence contract and async application boundary would either break synchronous tests/demos or obscure transaction and concurrency semantics behind an ORM.

## Constraints

1. Preserve all 261 existing tests, CLI demos, and HTTP behavior without weakening invariants.
2. Zero third-party runtime dependencies or ORMs.
3. Keep transaction boundaries, optimistic version CAS, and atomic saga+rail+event writes explicit.
4. Ensure a missing `await` against a future async PostgreSQL adapter cannot silently drop persistence.

## Alternatives Considered

1. **Adopt an ORM / query builder (Prisma / Knex / Drizzle):** Rejected — introduces runtime dependencies, schema abstractions that hide explicit `BEGIN IMMEDIATE` / `SELECT ... FOR UPDATE` boundaries, and unnecessary migration churn.
2. **Convert every `Store` and `SagaEngine` method unconditionally to `async`:** Rejected for S1 — breaks existing synchronous callers (`tests/saga.test.js`, `tests/webhook.test.js`, `tests/security-hardening.test.js`, `src/safety-scorecard.js`, `demo/*`) without providing any extra architectural clarity over an explicit adapter boundary.
3. **Explicit Persistence Contract (`src/persistence/contract.js`) + `SqliteStore` reference + `AsyncSqliteAdapter` (`store.asAsync()`):** Selected.

## Selected Design

- Define `PERSISTENCE_ADAPTER_METHODS`, `PERSISTENCE_ERRORS`, and `assertPersistenceAdapter()` in `src/persistence/contract.js`.
- Preserve `SqliteStore` (`src/persistence/sqlite-store.js`, re-exported via `src/store.js`) with synchronous reference methods intact, while exposing `store.asAsync()` (`AsyncSqliteAdapter`) whose methods return Promises and implement the full async contract.
- Update `src/server.js` to interact exclusively through `adapter = store.asAsync()` and `SagaEngine` async methods (`attempt`, `retry`, `reconcileAsync`, `compensateAsync`, `applyEventAsync`, `resolveReviewAsync`), sharing core state-machine transitions via private helpers (zero duplicated logic).
- Guard synchronous `SagaEngine._persist()` and `applyEvent()` against accidentally receiving a Promise-returning store (`ASYNC_STORE_REQUIRES_ASYNC_METHOD`).

## Trade-offs

- **Pro:** Zero breaking changes to the 261 baseline tests; `tests/store-contract.test.js` runs directly against `AsyncSqliteAdapter` today and can run identically against `PostgresStore` in S2.
- **Con:** `SagaEngine` temporarily carries paired sync (`reconcile`) and async (`reconcileAsync`) entry points wrapping shared internal helpers until SQLite sync callers are retired or migrated.

## Failure Modes & Mitigations

- **Missing `await` in future callers:** Mitigated by explicit sync-vs-async method separation and runtime `typeof res.then === 'function'` rejection in `_persist()`.
- **Stale per-process cache on `AsyncSqliteAdapter.load()`:** Explicitly preserved in S1 for SQLite reference compatibility (`tests/process-restart.test.js`), documented as single-process only, and replaced by authoritative DB reads on `PostgresStore` in S2.

## Verification Strategy

- Run full `npm test` (261 original + S1 characterization, contract, property-based, and graceful-HTTP tests).
- Run `npm run coverage` (`c8`) to verify coverage across both in-process tests and gracefully terminated `src/server.js` child processes.

## Rollback Strategy

`src/store.js` still exports `Store` (`SqliteStore`), and all SQLite tables (`sagas`, `rail_payments`, `events`) and HTTP payloads are unchanged; reverting to baseline requires only `git checkout bed5187 -- src/ package.json`.
