# Engineering Case Studies — Saga Runtime

These seven case studies document genuine correctness, concurrency, infrastructure, performance, and precision bugs uncovered and fixed during the S1–S5 verification programme.

---

## Case Study 1: Stale Snapshot & Version Consistency (`load()` vs `save()`)
- **Problem:** Under concurrent execution, a business decision evaluated on snapshot version `N` could query `getVersion()` separately at commit time and inadvertently issue conditional `save(..., N+1)` over a changed state.
- **Reproduction:** Two adapters load version `1`; Writer A commits version `2`; Writer B inspects `state` at version `1`, sleeps, then reads fresh `getVersion() -> 2` and overwrites Writer A's outcome.
- **Root Cause:** Separating snapshot reads from version token acquisition allowed time-of-check to time-of-use (TOCTOU) version drift.
- **Why Missed Initially:** Sequential single-writer unit tests always read the latest version.
- **Fix:** Unified atomic `getVersionedSnapshot(sagaId)` returning deep-cloned `{ sagaId, snapshot, version }`, bound `engine._expectedVersion` onto `load()`, and passed the decision-time version token cleanly to CAS `UPDATE ... WHERE version = $expected`.
- **Regression Test:** [`tests/s1-1-hardening.test.js`](../../tests/s1-1-hardening.test.js) & [`tests/store-contract.test.js`](../../tests/store-contract.test.js).
- **Trade-offs:** Deep cloning on read adds minor CPU allocation in exchange for immunity against shared-reference mutation across async awaits.

---

## Case Study 2: PostgreSQL `40P01` AB-BA Deadlock Between Lock Paths
- **Problem:** Under 25–100 VU contention, PostgreSQL aborted competing transactions with SQLSTATE `40P01` (`deadlock detected`) after `1000ms` `deadlock_timeout`, spiking tail latency above `2,000 ms`.
- **Reproduction:** Transaction 1 (recovery claim/finalization) locked `payment_operations FOR UPDATE` then `sagas FOR UPDATE`, while Transaction 2 (`/api/review` or HTTP begin/attempt) locked `sagas FOR UPDATE` then `payment_operations FOR UPDATE`.
- **Root Cause:** Inconsistent row-lock acquisition order across `OperationCoordinator` methods plus shared process-wide `lease_owner` colliding with unique worker claims.
- **Why Missed Initially:** Single-worker S2 tests and sequential crash tests had zero lock overlap across concurrent DB transactions.
- **Fix:** Enforced canonical lock ordering (**always lock `public.sagas FOR UPDATE` before `public.payment_operations FOR UPDATE`**) across all coordinator paths and assigned per-attempt unique `claimOwner = ${replicaId}:${randomHex}`.
- **Regression Test:** Deterministic two-connection barrier with `deadlock_timeout = '30ms'` in [`tests/s31-verification-hardening.test.js`](../../tests/s31-verification-hardening.test.js) + PG mutation `PG_M23_LOCK_ORDER_REGRESSION`.
- **Measured Outcome:** Live Compose `replay_25vu` `p95` dropped from `1,036.77 ms` to `31.49 ms`, `retry_storm_100vu` `p99` dropped from `2,045.09 ms` to `251.89 ms`, with `0` deadlocks and `maxLockWaiters: 0` during benchmark/soak runs.

---

## Case Study 3: Human-Review Denial After Provider Charge Commit
- **Problem:** If human review transitioned `APPROVED -> DENIED` after a worker submitted and settled a provider charge on `provider_sim.payments`, blocking finalization stranded the external charge in `SUCCEEDED` without recording a local `DEBIT` or issuing a refund.
- **Reproduction:** Worker claims `PAYMENT_SUBMIT` and commits external charge; concurrently `/api/review` sets `DENIED`; `finalizeWithFence()` previously threw `REVIEW_GATE_BLOCKED`.
- **Root Cause:** Ambiguous authorization linearization boundary (`DENIED` allowed after irreversible provider submission) and treating `DENIED` with committed external money identically to `DENIED` before provider submission.
- **Why Missed Initially:** Baseline review tests only called `/api/review` deny on `CREATED` sagas parked before `attempt()`.
- **Fix:** Defined exact authorization linearization (`PENDING -> APPROVED` before active `PAYMENT_SUBMIT` claim). `resolveReviewTransaction()` locks `sagas -> payment_operations FOR UPDATE` and rejects `deny` with `409 REVIEW_CANNOT_DENY_AFTER_SUBMISSION` if active/settled. As defense-in-depth, `finalizeWithFence()` reconciles any post-commit denial by committing an honest `DEBIT`, transitioning to `COMPENSATING`, and enqueuing an `AUTHORIZED` `REFUND` (`policy:post_commit_denial`).
- **Regression Test:** 8-stage race matrix in [`tests/s31-verification-hardening.test.js`](../../tests/s31-verification-hardening.test.js) + mutations `PG_M22` and `PG_M26`.

---

## Case Study 4: Unhandled `pg.Pool` Idle-Client `57P01` Replica Crash
- **Problem:** During S4 Chaos Experiment `C3` (`docker compose restart postgres`), idle pooled TCP sockets emitted uncaught Node `EventEmitter` `'error'` events with code `57P01`, crashing both live API replicas cleanly down instead of surviving with `503`.
- **Reproduction:** Start Compose replicas -> keep idle DB pool open -> execute `docker compose restart postgres`.
- **Root Cause:** Neither `PostgresStore` nor `PostgresProviderRail` registered a `pool.on('error', ...)` listener on internally owned `pg.Pool` instances.
- **Why Missed Initially:** Process-restart unit tests killed the Node app container, not the PostgreSQL server while Node replicas remained alive.
- **Fix:** Registered defensive `pool.on('error', ...)` handlers in [`postgres-store.js`](../../src/persistence/postgres-store.js) and [`rail-durable.js`](../../src/rail-durable.js), incrementing telemetry `db_errors_total` and logging without crashing.
- **Regression Test:** `C3` in [`scripts/s4-chaos.js`](../../scripts/s4-chaos.js) (`replicaRestartCountsDuringPgOutage: { replicaA: 0, replicaB: 0 }`) + synthetic emit check in [`tests/s4-reliability-and-gates.test.js`](../../tests/s4-reliability-and-gates.test.js).

---

## Case Study 5: Shared Mutable `this.rail._failMode` Concurrency Race
- **Problem:** Under Chaos `C5` burst concurrency (40 concurrent requests alternating `clean` and `crash_after_success` across replicas), clean payments intermittently failed into `EXTERNAL_UNKNOWN` and exhausted recovery into `MANUAL_REVIEW`.
- **Reproduction:** Launch parallel `executeHttpAttempt()` calls mixing `clean` and `crash_after_success` on one `PostgresProviderRail` instance.
- **Root Cause:** `OperationCoordinator` mutated `this.rail._failMode` around an `await this.rail.submitPaymentAsync(...)` call; Node interleaved another payment across the `await`, overwriting `_failMode`.
- **Why Missed Initially:** Early crash tests executed attempts sequentially or isolated one saga per child process.
- **Fix:** Eliminated shared instance mutation across async yields by passing per-call `opts.failMode` explicitly through [`rail-durable.js`](../../src/rail-durable.js), [`rail.js`](../../src/rail.js), [`saga.js`](../../src/saga.js), and [`operations.js`](../../src/recovery/operations.js).
- **Regression Test:** Parallel 20-way mixed `clean`/`crash_after_success` test in [`tests/s4-chaos-and-crash.test.js`](../../tests/s4-chaos-and-crash.test.js).

---

## Case Study 6: Monetary Float Pre-Rounding at API & Persistence Boundaries
- **Problem:** Amounts near `Number.MAX_SAFE_INTEGER` with 4+ decimals (e.g., `'900000000000.12345'` or `'899999999999.9999'`) lose low-order decimal accuracy if coerced through IEEE-754 `Number` before exact decimal scaling, or bypass 5-decimal validation on HTTP JSON ingress.
- **Root Cause:** Coercing string JSON amounts through JS `Number` prior to `parseMoneyScaled()`, plus `Number(payment.amount)` on `rail_payments` writes.
- **Why Missed Initially:** Small integer test amounts (`1000`, `5000`) fit well inside float exactness.
- **Fix:** Switched [`money.js`](../../src/money.js) to exact $10^4$-scaled `BigInt` validation (`(0, 900000000000]`), preserved raw JSON amounts from HTTP endpoints into `parseMoneyScaled()`, and validated against the standalone `oracle.js` BigInt math engine.
- **Regression Test:** Boundary matrix & HTTP 5-decimal rejection test in [`tests/s31-verification-hardening.test.js`](../../tests/s31-verification-hardening.test.js) + `PG_M11`/`PG_M24`.

---

## Case Study 7: Hot-Path Replay & Indexed Provider Lookup Optimization
- **Problem:** Under 25-VU idempotent replay traffic and 28,000+ accumulated DB rows, `PostgresStore.begin()` always instantiated `SagaEngine` + JSON snapshots and hit `INSERT ... ON CONFLICT`, while `findSagaByProviderPaymentId()` executed a `Seq Scan on sagas` (`0.493 ms` per lookup at `1,500` rows) because `OR (snapshot->>'paymentId' = $1)` prevented planner index selection. Also `verifyGlobalDatabaseInvariants` ran `O(N)` per-saga round trips (~`250s` at `28,000` sagas).
- **Fix:** Added a fast indexed `idempotency_key` pre-check before `SagaEngine` construction (falling through to `INSERT ... ON CONFLICT DO NOTHING` under race), split `findSagaByProviderPaymentId()` into a fast indexed `WHERE provider_payment_id = $1 LIMIT 1` query (`Index Scan using idx_sagas_provider_payment_id` at `0.047 ms`, ~`10.5x` faster) with JSONB fallback only for legacy rows, tuned Compose pool sizes, and refactored the global oracle to bulk-fetch tables (~`1,432 ms` for `28,448` sagas).
- **Trade-offs:** Read-before-insert assumes replay requests usually hit committed rows; new unique inserts pay one fast index lookup (~0.05 ms) while replays avoid wasted snapshot allocation and write-lock churn.
