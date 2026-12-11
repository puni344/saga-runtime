# Saga Runtime — Comprehensive Engineering & Interview Guide

> Grounded directly in the actual implementation of `puni344/saga-runtime` (`src/`, `migrations/`, `tests/`, `deploy/`, `scripts/`).

---

## Part 1: Beginner-to-Advanced Architecture Progression

1. **The Core Problem:** Network requests fail ambiguously. If an app submits a charge to a payment provider, the provider commits it, and the HTTP response drops or the Node.js process dies before committing locally, a naive retry charges the customer twice.
2. **Saga State Machine (`src/saga.js`):** Explicit states `CREATED -> AUTHORIZED -> PROCESSING -> EXTERNAL_UNKNOWN -> RECONCILING -> SUCCEEDED -> COMPENSATING -> REFUNDED | FAILED` with an invariant verifier (`src/verifier.js`) checking conservation of ledger entries and valid resting/terminal states.
3. **Why Retry Must Be Blocked (`EXTERNAL_UNKNOWN`):** While external settlement status is unknown, calling `retry()` throws/returns `EXTERNAL_STATE_UNRESOLVED`. Only external truth resolution (`reconcile()` or a signed webhook) transitions to `SUCCEEDED` or `FAILED`.
4. **Idempotency & Optimistic Concurrency (`SqliteStore` & `PostgresStore`):**
   - `UNIQUE(idempotency_key)` guarantees at most one saga per client/intent key; conflicting amounts on replay return `AMOUNT_MISMATCH`.
   - Version CAS (`WHERE version = $expected`) detects concurrent writers under `READ COMMITTED` and throws `CONCURRENT_ACCESS` (`409`).
5. **Dual-Write Failure & Independent Provider Boundary (`src/rail-durable.js`):**
   - Local PostgreSQL (`public.*`) and simulated provider (`provider_sim.*`) commit in **separate** pools and **separate** transactions (`002_provider_payments.sql`). No transaction is ever held open across a provider call.
6. **Durable Operation Intents, Leases & Fencing (`003_durable_operations.sql`, `src/recovery/operations.js`):**
   - Before contacting the provider, `authorizeAndClaim()` records a persistent intent (`payment_operations`), increments `attempt_count`, sets a short `lease_expires_at`, and increments a monotonic `fencing_token`.
   - Workers finalize with `WHERE version = $expected AND fencing_token = $expected`; any slow/stale worker whose lease expired is rejected (`STALE_LEASE` / `CONCURRENT_ACCESS`).
7. **Row Locks, `SKIP LOCKED`, & Canonical Lock Ordering:**
   - `RecoveryWorker` claims expired/due operations with `FOR UPDATE OF po SKIP LOCKED` so multiple stateless workers never stall behind the same row lock.
   - All multi-table updates acquire row locks in strict canonical order (`public.sagas FOR UPDATE` before `public.payment_operations FOR UPDATE`), eliminating PostgreSQL `40P01` AB-BA deadlocks.
8. **Ambiguous `COMMIT`:**
   - If the TCP socket drops while receiving PG's `COMMIT` response, `finalizeWithFence()` tags `err.commitAmbiguous = true`. Neither caller nor worker assumes rollback; recovery reloads authoritative DB state first (`DB_COMMIT_OUTCOME_UNKNOWN`).
9. **Exact Fixed-Point Money Arithmetic (`src/money.js`, `NUMERIC(18,4)`):**
   - Avoids IEEE-754 float drift by scaling positive amounts up to 4 fractional digits into `BigInt` (`scale = 10000n`, ceiling `900000000000`), parsing raw JSON strings/numbers safely at HTTP boundaries.
10. **Independent Verification, Chaos & Security (`oracle.js`, Docker, Auth, Rate Limits):**
    - `oracle.js` verifies ledger, saga, operation, and provider tables independently without sharing `money.js` or `verifier.js`.
    - `src/security.js` enforces deny-by-default scoped API keys, cross-tenant ownership isolation, spoof-resistant rate limits, HMAC rotation, and least-privilege `saga_app` DB roles.

---

## Part 2: 42 Real Implementation Interview Questions & Answers

### Fundamentals & Saga State Machine (Q1–Q10)
1. **Q: Why isn't HTTP status `200` enough to prevent double charges in payment systems?**
   - **A:** Because crashes or network timeouts occur *between* the external provider committing a charge and the local DB persisting it (`crash_after_success`), or between local `COMMIT` and sending the HTTP response. Without persistent idempotency and reconciliation, client retries re-charge the customer.
2. **Q: What does `EXTERNAL_UNKNOWN` represent, and how does `SagaEngine` handle retries during it?**
   - **A:** `EXTERNAL_UNKNOWN` means a request reached or may have reached the provider without a confirmed outcome. `retry()` explicitly refuses (`EXTERNAL_STATE_UNRESOLVED`) until `reconcile()` or a verified webhook resolves the external truth.
3. **Q: Why is `commitLedger()` inside `src/saga.js` keyed on `paymentId` AND guarded against any second `DEBIT`?**
   - **A:** To enforce at-most-one financial `DEBIT` per saga even if reconciliation and webhook channels converge concurrently or if an operation re-runs with corrupted state.
4. **Q: Explain `invariantPass` vs `retryWasBlocked` vs `status: 'AWAITING_REVIEW'` in `src/verifier.js`.**
   - **A:** `invariantPass` checks financial/state conservation invariants; `retryWasBlocked` tracks policy enforcement separately so policy flags never mask monetary invariants; `AWAITING_REVIEW` denotes a saga validly parked at `CREATED` behind an unresolved `PENDING` human review with zero money moved.
5. **Q: How does `compensationCount` work for refunds?**
   - **A:** Only one successful `REFUND` ledger entry is permitted per payment. `PostgresProviderRail.refundPaymentAsync()` also checks `provider_sim.payments.refunded` and `UNIQUE(idempotency_key)` on `provider_sim.refunds` inside an independent TX.
6. **Q: Why keep SQLite (`node:sqlite`) as a reference adapter alongside PostgreSQL?**
   - **A:** It enables zero-dependency local dev, fast unit/model runs, deterministic comparison in shared adapter contract tests (`tests/store-contract.test.js`), and cross-process file locking baseline tests (`tests/process-restart.test.js`).
7. **Q: How do you avoid an async caller accidentally hitting a sync SQLite store or vice versa?**
   - **A:** `Contract` checks explicit `isAsync` flags (`isAsyncPersistenceStore`), and synchronous `SagaEngine` helpers assert before executing persistence side effects (`ASYNC_STORE_REQUIRES_ASYNC_METHOD`).
8. **Q: Why is monetary `amount` parsed via `BigInt` (`SCALE = 10000n`) instead of JS `Number` math?**
   - **A:** Binary floating-point math cannot represent decimals like `0.1 + 0.2` or values near safe-integer bounds with 4 fractional digits accurately; `server.js` passes raw values straight into `parseMoneyScaled()` before storage in `NUMERIC(18,4)`.
9. **Q: What does `sagas.amount_minor` store despite its name?**
   - **A:** Preserved for S2 schema compatibility, it has type `NUMERIC(18, 4)` and stores exact decimal currency units (e.g., `19.9900`), not scaled integers (documented in `docs/architecture/s3-distributed-correctness-spec.md`).
10. **Q: Does AI (`MockRiskAnalyzer` or `LLMRiskAnalyzer`) ever authorize or modify a payment amount?**
    - **A:** Never. AI only emits untrusted structured interpretations; `validateAndEvaluatePolicy()` enforces deterministic hard rules (`AMOUNT_POSITIVE`, `AMOUNT_REASONABLE <= 1,000,000`, `INSTRUCTION_EXISTS`) and always uses the caller's request amount.

### PostgreSQL, Transactions & Distributed Coordination (Q11–Q24)
11. **Q: Why run under PostgreSQL `READ COMMITTED` instead of `SERIALIZABLE` everywhere?**
    - **A:** Under `READ COMMITTED`, short explicit row locks (`FOR UPDATE`), unique constraints, version CAS (`WHERE version = $expected`), and fencing checks avoid high `40001` serialization abort rates under skew/retry storms while preserving exact financial invariants.
12. **Q: Why do `PostgresStore` and `PostgresProviderRail` use separate connection pools and transactions?**
    - **A:** A payment gateway lives outside your app DB. Holding a DB transaction open across a provider network call exhausts connections (`pool saturation`), while committing provider operations in `provider_sim.*` separately faithfully reproduces partial crash states where external money moved but local persistence did not.
13. **Q: Why aren't unique DB constraints and `WHERE version = $N` enough without `payment_operations`?**
    - **A:** Version CAS protects local DB overwrites, *not* what happens when Replica A crashes after paying the provider but before local `COMMIT`. A durable `PAYMENT_SUBMIT` operation recorded *before* calling the provider guarantees another replica knows an in-flight payment must be reconciled.
14. **Q: How does a stale recovery worker get prevented from overwriting a newer worker's decision?**
    - **A:** Each claim increments `fencing_token = fencing_token + 1` and sets `lease_owner`. `finalizeWithFence()` re-reads the row `FOR UPDATE` and rejects the caller if `op.fencing_token !== expectedToken` or `op.lease_owner !== expectedOwner` or `sRow.fencing_token > fencingToken`.
15. **Q: How does `SKIP LOCKED` help `RecoveryWorker` horizontally?**
    - **A:** In `claimRecoveryBatch()`, `FOR UPDATE OF po SKIP LOCKED` lets two or more replicas concurrently drain disjoint backlog rows without blocking each other.
16. **Q: What caused the PostgreSQL `40P01` deadlocks in S3, and how was it eliminated?**
    - **A:** Claim/finalize vs review paths acquired row locks on `sagas` and `payment_operations` in opposite orders (AB-BA). Enforcing canonical lock ordering (`sagas FOR UPDATE` then `payment_operations FOR UPDATE`) eliminated `40P01` deadlocks cleanly.
17. **Q: Why won't `RecoveryWorker` accidentally submit a `CREATED` saga waiting for approval?**
    - **A:** Recovery only polls existing rows in `payment_operations` (`AUTHORIZED`, `CLAIMED`, `SUBMITTED`, `EXTERNAL_UNKNOWN`) AND filters out `PAYMENT_SUBMIT` operations whose saga `review.status` is `PENDING` or `DENIED`.
18. **Q: What happens if human review switches to `DENIED` while a payment is already settled at the provider?**
    - **A:** `resolveReviewTransaction()` locks `sagas -> payment_operations FOR UPDATE` and blocks `deny` (`409 REVIEW_CANNOT_DENY_AFTER_SUBMISSION`) once active/settled. As defense-in-depth, if a post-commit `DENIED` still lands before finalization, `finalizeWithFence()` commits the `DEBIT`, transitions to `COMPENSATING`, and enqueues an automatic `REFUND` (`policy:post_commit_denial`).
19. **Q: How does the system handle a TCP connection drop during PostgreSQL `COMMIT`?**
    - **A:** `finalizeWithFence()` inspects errors occurring on `COMMIT` (`err.commitAmbiguous = true`). Because either outcome (committed on server vs aborted before commit) is indistinguishable over the dropped socket, subsequent reconciliation reloads authoritative `sagas` state before taking any action.
20. **Q: What does the SQLite `BEGIN IMMEDIATE` model guarantee compared to PostgreSQL?**
    - **A:** `BEGIN IMMEDIATE` acquires SQLite's single-writer database lock up front across processes, whereas PostgreSQL relies on row-level `FOR UPDATE` locks and unique constraints over concurrent pooled sessions.
21. **Q: Why did `findSagaByProviderPaymentId()` show up as a hotspot in `EXPLAIN ANALYZE`, and how did you optimize it?**
    - **A:** `WHERE provider_payment_id = $1 OR snapshot->>'paymentId' = $1` forced PostgreSQL into a `Seq Scan on sagas` (`0.493 ms` at `1,500` rows). Splitting an indexed `WHERE provider_payment_id = $1 LIMIT 1` fast path switched it to `Index Scan using idx_sagas_provider_payment_id` (`0.047 ms`, ~`10.5x` faster).
22. **Q: Why did `PostgresStore.begin()` benefit from an indexed pre-check `SELECT` before `INSERT ... ON CONFLICT DO NOTHING`?**
    - **A:** Hot replay traffic previously allocated `SagaEngine` objects, serialized snapshots, and attempted writes before conflicting on `idempotency_key`. Fast index lookup returns replays directly while concurrent first writers still converge atomically via `ON CONFLICT DO NOTHING`.
23. **Q: How do you prove failed or ambiguous refunds cannot silently mark a saga `REFUNDED`?**
    - **A:** If `refundPaymentAsync()` returns `'FAILED'` or `'UNKNOWN'`, `saga.state` moves to/stays in `COMPENSATING` or `EXTERNAL_UNKNOWN` with zero `REFUND` ledger entries; `oracle.js` also independently verifies that every `REFUNDED` saga matches a settled `provider_sim.refunds` row.
24. **Q: Why can you NOT claim "exactly-once delivery" here?**
    - **A:** HTTP clients, webhooks, and worker crashes are inherently at-least-once over unreliable networks. The defensible claim is **effectively-once financial effects** given durable operation intents, unique provider/app idempotency keys, and bounded recovery.

### Security, Webhooks & Container Hardening (Q25–Q34)
25. **Q: Why verify webhook HMAC-SHA256 signatures over `rawBody` *before* `JSON.parse()`?**
    - **A:** Re-serializing parsed JSON alters key ordering/whitespace and invalidates signatures, while parsing unauthenticated attacker JSON exposes the parser to algorithmic/nesting DoS before auth checks run.
26. **Q: How is zero-downtime webhook secret rotation handled?**
    - **A:** `webhook.js` accepts comma-separated `WEBHOOK_SECRET` / `WEBHOOK_PREVIOUS_SECRET`, verifying incoming SHA-256 hex signatures via constant-time `crypto.timingSafeEqual` against active and previous secrets while new deliveries sign with the primary secret.
27. **Q: What is the trade-off of timestamp-based webhook replay rejection (`WEBHOOK_MAX_SKEW_SECONDS`)?**
    - **A:** Rejecting old timestamps blocks offline captured replays, at the cost of rejecting genuinely delayed webhooks delivered after long downstream outages — which is safe here because background `RecoveryWorker` still reconciles stale payments directly via `getPaymentStatusAsync()`.
28. **Q: How are multi-tenant callers isolated in `enforced` auth mode?**
    - **A:** Every client API key carries an explicit `clientId` and minimal role scopes; `/api/begin` scopes `idempotencyKey` as `${clientId}::${rawKey}`, `/api/attempt`/`/compensate`/`/reconcile` verify `saga.clientId === principal.clientId` (`403` otherwise), and `/api/sagas` filters to the caller's `clientId`.
29. **Q: How do you prevent an attacker from bypassing rate limits using spoofed `X-Forwarded-For` headers?**
    - **A:** `TRUST_PROXY` defaults to `false` (ignoring forwarding headers completely). Even when `TRUST_PROXY=true` behind Nginx, `resolveClientIp()` uses `X-Real-IP` / the *rightmost* hop appended by Nginx rather than attacker-controlled leftmost entries.
30. **Q: Why disable `/api/simulate`, `/api/benchmark`, and arbitrary `scenario` fault parameters in production mode?**
    - **A:** Letting callers choose `scenario: 'crash_after_success'` or invoke CPU-heavy `/api/benchmark` loops enables trivial fault abuse and DoS; they require both `ALLOW_DEMO_CONTROLS=true` AND an explicit `demo:run` scope.
31. **Q: Why refuse `ALLOW_INSECURE_DEMO=true` or `AUTH_MODE=demo` when `NODE_ENV=production`?**
    - **A:** Fails closed on misconfiguration at process boot (`UNSAFE_CONFIG`) so production deployments cannot accidentally run unauthenticated.
32. **Q: Why separate `saga` (migrator) from `saga_app` (runtime DB user) in PostgreSQL?**
    - **A:** Runtime replicas only run `SELECT, INSERT, UPDATE` (`PG_AUTO_MIGRATE=false`) via `saga_app`. Even with SQL execution bugs, the runtime DB connection gets `42501 permission denied` on `DROP`, `ALTER`, `CREATE`, or `DELETE`.
33. **Q: How does Docker Compose harden runtime containers beyond `USER node`?**
    - **A:** Replicas run with `read_only: true`, small `noexec,nosuid` `/tmp` `tmpfs`, `cap_drop: [ALL]`, `no-new-privileges:true`, bounded `pids_limit: 128`, `mem_limit: 256m`, and localhost-only port bindings (`127.0.0.1`).
34. **Q: Why does `LLMRiskAnalyzer` scrub error messages before logging or rethrowing?**
    - **A:** Gemini endpoints pass API keys in `?key=...` query strings; scrubbing `?key=` and `Bearer ...` ensures network/HTTP errors logged via `Telemetry` never leak secrets.

### Verification, Benchmarking, Chaos & AI Eval (Q35–Q42)
35. **Q: Why build `oracle.js` separately instead of calling `SagaEngine.verify()` in tests?**
    - **A:** Using the application's own verifier as the sole test oracle creates single-point false positives if a bug affects both. `oracle.js` queries raw PostgreSQL tables directly with standalone `BigInt` math and was negative-control tested against 11 injected DB corruptions.
36. **Q: Why distinguish HTTP `req/s` from unique settled payments/s in benchmarks?**
    - **A:** `replay_25vu` hits `~1,500+ HTTP req/s` by returning cached/indexed replays in 1 transaction, whereas `normal_10vu` and `refund_25vu` execute multi-step provider + local persistence transactions. Conflating replay RPS with new payment settlement throughput misleads capacity planning.
37. **Q: What did Live Chaos Experiments `C3` and `C5` find that unit tests missed?**
    - **A:** `C3` (real PostgreSQL restart) uncovered an unhandled `pg.Pool` `'error'` crash (`57P01`); `C5` (real multi-replica saturation) uncovered an interleaved `this.rail._failMode` race across `await`s. Neither appeared in isolated single-saga unit tests.
38. **Q: What is targeted mutation verification (`scripts/mutate-pg.js`) vs whole-project StrykerJS?**
    - **A:** `mutate-pg.js` injects 26 hand-selected critical distributed/PostgreSQL security & financial defects in an isolated temp workspace and verifies our tests kill them. It verifies high-risk invariants directly rather than claiming an exhaustive AST mutation score across trivial lines.
39. **Q: Why test ambiguous `COMMIT` with both a TCP proxy and `pool.connect` mocks?**
    - **A:** A `pool.connect` wrapper tests coordinator error handling cleanly, while the `net.createServer()` TCP forwarder actually severs real PostgreSQL wire frames pre-`COMMIT` and post-`COMMIT` ACK inside `node-postgres` to verify real driver behavior (`commitAmbiguous = true`).
40. **Q: How is AI evaluation kept honest (`75.0%` HIGH_RISK recall)?**
    - **A:** Evaluation splits 60 dev / 40 contaminated holdout / 45 frozen test cases, reporting `HIGH_RISK` recall honestly (`75%`) and proving via `adversarial-benchmark.js` that deterministic hard policy gates compensate for imperfect classifier recall.
41. **Q: Why bound `Soak` monitoring with `final_drained` backlog and `stuck_leases` checks?**
    - **A:** Passing throughput during a 10-minute run can hide memory leaks (`postgres-store` buffers), leaked PG connections, or un-reclaimed leases. Sampling `docker stats`, `pg_stat_activity`, `stuck_leases`, and running the global oracle after drain proves stability over `68,806` cycles.
42. **Q: What remains out-of-scope or intentionally unimplemented?**
    - **A:** Multi-region active-active PG replication, real PCI card tokenization, external distributed Redis rate limiting (current rate limiter is intentionally per-instance + Nginx layer), and real external Gemini/Groq/Stripe network calls in offline CI.
