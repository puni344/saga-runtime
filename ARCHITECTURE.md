# Saga Runtime — Architecture

This document describes the verified architecture of `puni344/saga-runtime` across its default PostgreSQL 16 multi-replica runtime, preserved `node:sqlite` reference adapter, security boundary, and AI risk gate. Detailed formal specifications live in [`docs/architecture/s3-distributed-correctness-spec.md`](docs/architecture/s3-distributed-correctness-spec.md), [`docs/security/threat-model.md`](docs/security/threat-model.md), and [`docs/architecture/reliability-and-failure-modes.md`](docs/architecture/reliability-and-failure-modes.md).

> **Headline Contract:** *Untrusted AI interprets structured intent -> deterministic policy enforces hard limits & human review gates -> `OperationCoordinator` authorizes durable pre-submit intents -> external simulated rail executes independently -> fenced conditional writes & `RecoveryWorker` ensure effectively-once financial state recovery.*

---

## 1. Deployment & Runtime Topology

- **HTTP Ingress & Replicas ([`src/server.js`](src/server.js), [`deploy/nginx.conf`](deploy/nginx.conf), [`deploy/nginx-tls.conf`](deploy/nginx-tls.conf)):** Stateless Node.js 24 replicas behind Nginx enforce scoped RBAC authentication, per-client idempotency isolation, spoof-proof rate limiting (`TRUST_PROXY`), request size caps (`64 KiB` JSON / `128 KiB` webhook), CORS allowlists, security headers, and `/api/ready` + `/metrics` endpoints.
- **Persistence Abstraction ([`src/persistence/`](src/persistence/contract.js)):**
  - [`PostgresStore`](src/persistence/postgres-store.js) (production-target backend): PostgreSQL 16 via `pg`, checksum-verified versioned SQL migrations ([`migrations/001_init.sql`](migrations/001_init.sql)–[`003_durable_operations.sql`](migrations/003_durable_operations.sql), [`migrate.js`](src/persistence/migrate.js)), advisory migration locking, optimistic version CAS (`WHERE version = $N`), socket-safe pool checkout (`withCheckedOutClient`), and SQLSTATE-to-persistence error normalization ([`pg-errors.js`](src/persistence/pg-errors.js)).
  - [`SqliteStore` / `Store`](src/persistence/sqlite-store.js) ([`src/store.js`](src/store.js)): synchronous `node:sqlite` reference implementation behind `asAsync()` for zero-dependency local testing and differential oracle parity.
  - Fail-closed backend selection in [`factory.js`](src/persistence/factory.js) (`STORE_BACKEND=postgres|sqlite`; never silently falls back to SQLite when Postgres is selected or unreachable).
- **Least-Privilege Runtime Role ([`deploy/postgres-init-roles.sql`](deploy/postgres-init-roles.sql)):** Schema migrations execute under the `saga` migration role (`pg-migrate` init container in [`docker-compose.yml`](docker-compose.yml)); live replicas run under DML-only `saga_app` with `read_only` root filesystems and non-root OS users.

---

## 2. Independent Provider Boundary & Distributed Recovery

- **Provider Durability Split ([`src/rail-durable.js`](src/rail-durable.js), [`src/rail.js`](src/rail.js)):** `PostgresProviderRail` uses an isolated connection pool and commits charges/refunds into `provider_sim.payments` and `provider_sim.refunds` independently of application transactions on `public.*`. A replica crash (`SIGKILL`) or local transaction rollback after provider commit leaves the charge durable on the provider side, exercising realistic lost-ack recovery rather than masking it inside one shared transaction.
- **Durable Pre-Submit Protocol & Fencing ([`src/recovery/operations.js`](src/recovery/operations.js)):**
  - Before calling `submitPaymentAsync` or `refundPaymentAsync`, `OperationCoordinator.authorizeAndClaim()` records a durable `PAYMENT_SUBMIT` or `REFUND` intent in `public.payment_operations` with an expiring lease and incremented monotonic `fencing_token`.
  - Finalization (`finalizeWithFence()`) acquires locks in canonical order (`public.sagas FOR UPDATE` -> `public.payment_operations FOR UPDATE`), rejects stale versions (`CONCURRENT_ACCESS`) and stale fencing tokens (`STALE_LEASE`), and commits snapshot + ledger + operation status atomically.
  - `executeHttpCompensate()` reconciles unresolved external states (`EXTERNAL_UNKNOWN` / `RECONCILING` / `PROCESSING`) via `executeHttpReconcile()` before finalizing compensation, preventing stranded provider charges or terminal `FAILED` sagas with open operations.
- **Background Reconciliation ([`src/recovery/worker.js`](src/recovery/worker.js)):** `RecoveryWorker` claims expired/unclaimed operations (`FOR UPDATE SKIP LOCKED`), excludes `PENDING`/`DENIED` pre-commit review operations, resolves authoritative external state first, handles post-commit review denials by enqueuing refund compensation rather than stranding debits, and escalates retry exhaustion (`attempt_count >= max_attempts`) to `MANUAL_REVIEW`.
- **Independent State Oracle ([`src/recovery/oracle.js`](src/recovery/oracle.js)):** Verifies global database invariants across `sagas`, relational columns vs JSONB snapshots, `payment_operations` ownership/fencing progression, `provider_sim.*` records, ledger `BigInt` sums, and `events` without importing `SagaEngine`.

---

## 3. Exact Money, Auth, Webhook & AI Boundaries

- **Monetary Representation ([`src/money.js`](src/money.js)):** Parses JSON monetary inputs without IEEE-754 float coercion using `BigInt` $10^4$ scaling (`(0, 900_000_000_000]`, up to 4 fractional digits) paired with PostgreSQL `NUMERIC(18, 4)`.
- **Authentication & Authorization ([`src/security.js`](src/security.js)):** Deny-by-default API keys when `NODE_ENV=production` or `AUTH_MODE=enforced` (refusing `ALLOW_INSECURE_DEMO`), constant-time SHA-256 key verification, live rotation/revocation via `API_KEYS_FILE`, collision-free tenant idempotency scoping (`cid:<urlenc(clientId)>:<urlenc(rawKey)>`), and default-disabled simulation/evaluation/fault-injection routes (`ALLOW_DEMO_CONTROLS=true` + `demo:run`).
- **Webhook Verification ([`src/webhook.js`](src/webhook.js)):** Constant-time HMAC-SHA256 verification over exact raw request bytes (`WEBHOOK_SECRET`, optional `WEBHOOK_PREVIOUS_SECRET`), cryptographically MAC-bound replay timestamps (`signTimestamped` / signed JSON timestamp, rejecting unsigned `X-Webhook-Timestamp` spoofing with `401`), and atomic `events` deduplication + payload-hash conflict detection (`409`).
- **AI Safety Gate ([`src/ai/`](src/ai/policy.js)):** [`MockRiskAnalyzer`](src/ai/risk-analyzer.js) (default offline analyzer) or [`LLMRiskAnalyzer`](src/ai/risk-analyzer.js) produces schema-validated ([`schema.js`](src/ai/schema.js)) intent (`HIGH_RISK` recall `75.0%` / accuracy `82.2%` on the frozen 45-example dataset in [`eval-dataset.js`](src/ai/eval-dataset.js)). [`policy.js`](src/ai/policy.js) treats AI output strictly as untrusted data: request amounts override AI `expected_amount`, hard limits emit `BLOCK`, and risk/override/ambiguity gates emit `REVIEW` enforceable via [`SagaEngine.verify()`](src/verifier.js) and human `/api/review` resolution.

---

## 4. Explicit Non-Claims

- **Simulated Payment Rails:** `provider_sim.*` and `PaymentRailSimulator` model independent failure/durability boundaries locally; this repository is not connected to live banking gateways and is not a PCI DSS-certified processor.
- **Single Primary Database & Per-Replica Rate Limits:** Compose targets a single PostgreSQL primary; rate limiting operates per replica (`src/security.js`) plus Nginx edge controls without external Redis clustering.

---

## 5. Module Map

| Concern | Primary Modules |
|---|---|
| HTTP server, routing, validation, graceful shutdown | [`src/server.js`](src/server.js), [`src/telemetry.js`](src/telemetry.js) |
| State machine, lifecycle transitions, sync/async store guards | [`src/saga.js`](src/saga.js), [`src/verifier.js`](src/verifier.js), [`src/money.js`](src/money.js) |
| Persistence contract, PostgreSQL 16 & SQLite stores, migrations | [`src/persistence/contract.js`](src/persistence/contract.js), [`postgres-store.js`](src/persistence/postgres-store.js), [`sqlite-store.js`](src/persistence/sqlite-store.js), [`migrate.js`](src/persistence/migrate.js), [`pg-errors.js`](src/persistence/pg-errors.js), [`factory.js`](src/persistence/factory.js), [`src/store.js`](src/store.js) |
| Durable operations, recovery worker, independent oracle | [`src/recovery/operations.js`](src/recovery/operations.js), [`worker.js`](src/recovery/worker.js), [`oracle.js`](src/recovery/oracle.js) |
| Simulated providers & contract | [`src/rail-durable.js`](src/rail-durable.js), [`src/rail.js`](src/rail.js), [`src/rail-contract.js`](src/rail-contract.js), [`src/payment.js`](src/payment.js) |
| Security, RBAC, webhooks | [`src/security.js`](src/security.js), [`src/webhook.js`](src/webhook.js) |
| AI risk analysis, policy, schema, evaluation | [`src/ai/risk-analyzer.js`](src/ai/risk-analyzer.js), [`policy.js`](src/ai/policy.js), [`schema.js`](src/ai/schema.js), [`evaluate.js`](src/ai/evaluate.js), [`eval-dataset.js`](src/ai/eval-dataset.js), [`adversarial-benchmark.js`](src/ai/adversarial-benchmark.js) |
| SQL schema & hardened deployment | [`migrations/001_init.sql`](migrations/001_init.sql)–[`003_durable_operations.sql`](migrations/003_durable_operations.sql), [`docker-compose.yml`](docker-compose.yml), [`Dockerfile`](Dockerfile), [`deploy/`](deploy/nginx.conf) |
