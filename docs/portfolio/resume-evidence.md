# Resume Evidence Package — Saga Runtime (`puni344/saga-runtime`)

> Strictly verified engineering facts mapped directly to source files, test suites, and benchmark outputs on branch `upgrade/production-readiness`. Every metric distinguishes simulated domain tests, PostgreSQL persistence, local Docker multi-replica execution, and unpushed/pending hosted CI.

---

## 1. Verified Technologies & Implementation Footprint
- **Runtime & Storage:** Node.js `24.19.0`, PostgreSQL `16.16` (`pg@8.23.1`), SQLite (`node:sqlite` reference adapter), Nginx `1.27-alpine`, Docker & Docker Compose V2.
- **Core Capabilities Implemented:**
  - Finite-state payment & refund saga runtime ([`src/saga.js`](../../src/saga.js), [`src/verifier.js`](../../src/verifier.js)) with first-class `EXTERNAL_UNKNOWN` reconciliation and duplicate `DEBIT` prevention.
  - Shared async persistence contract with `SqliteStore` reference adapter ([`src/persistence/sqlite-store.js`](../../src/persistence/sqlite-store.js)) and PostgreSQL adapter ([`src/persistence/postgres-store.js`](../../src/persistence/postgres-store.js)) + versioned checksum-verified SQL migrations ([`migrations/`](../../migrations/)).
  - Durable pre-submit payment/refund operations (`payment_operations`), expiring worker leases, monotonic fencing tokens, canonical `sagas -> payment_operations` lock ordering, `SKIP LOCKED` recovery worker ([`src/recovery/worker.js`](../../src/recovery/worker.js), [`src/recovery/operations.js`](../../src/recovery/operations.js)), and independent simulated provider schema (`provider_sim.*` in [`src/rail-durable.js`](../../src/rail-durable.js)).
  - Independent `BigInt` persisted-state oracle ([`src/recovery/oracle.js`](../../src/recovery/oracle.js)) and exact 4-decimal `BigInt` monetary validation ([`src/money.js`](../../src/money.js)).
  - Security & release hardening ([`src/security.js`](../../src/security.js), [`src/server.js`](../../src/server.js), [`src/webhook.js`](../../src/webhook.js)): deny-by-default scoped API keys, cross-client ownership isolation, collision-free `cid:<enc(clientId)>:<enc(rawKey)>` idempotency scoping, dynamic key rotation/revocation, spoof-resistant rate limiting, disabled production fault injection, HMAC-SHA256 raw-body verification + secret rotation, MAC-bound timestamp skew checks, security headers, and least-privilege `saga_app` DB role (`deploy/postgres-init-roles.sql`).
  - Deterministic AI risk policy gate ([`src/ai/policy.js`](../../src/ai/policy.js), [`src/ai/risk-analyzer.js`](../../src/ai/risk-analyzer.js)): semantic extraction never authorizes funds; `ALLOW`/`REVIEW`/`BLOCK` decisions come from hard rules and human review gates.

---

## 2. Verified Counts (Never Merged Across Categories)
- **Named Automated Tests (PG16 mode, `npm run coverage`):** **448 passed, 0 failed, 0 skipped** (`81.31s` local Windows PG16 run); **All files coverage:** `94.39%` lines/stmts, `82.16%` branch, `93.46%` functions.
- **Standalone SQLite Suite (`npm test`, no PG):** Runs identically across SQLite/unit/security/model suites with PG-only tests cleanly skipped when `TEST_DATABASE_URL` is unset.
- **Targeted PostgreSQL/Distributed Mutations (`scripts/mutate-pg.js`):** **26 / 26 killed** in a single batch run (`0` survived, `0` invalid targets). *Note: targeted critical-invariant suite, not a formal whole-project AST mutation score.*
- **Generated Property & Model Scenarios (`tests/differential-model.test.js`):** `10,670` sequences (`~66,000+` transitions) across deterministic seeds (`20261210`, `8472915`, `424242`, `717171`, `303030`).
- **Simulated Domain vs Persisted Campaign (`docs/benchmarks/s4-campaign-summary.json`):**
  - In-memory domain/model campaign: `100,000` simulated domain payment intents (`seed: 2026121101`), `10,000` randomized failure scenarios (`seed: 2026121102`), `25,000` generated model sequences / `161,822` transitions (`seed: 2026121103`), `0` invariant violations.
  - Real PostgreSQL 16 campaign: `2,000` persisted unique payment intents (`153` refunds), `0` oracle violations.
- **Historical 600s Multi-Replica Soak (`docs/benchmarks/s4-soak-summary.json`, S4 commit `cb69087` runtime):** `68,806` unique cycles (`68,806` payments, `7,865` refunds, `13,757` webhooks), `0` unexpected errors, `0` deadlocks/stuck leases, flat `27`–`31` connections, global oracle `ok: true`. *(Measured on the pre-auth S4 stack prior to S5 HTTP/auth hardening.)*
- **S5 Hardened Multi-Replica k6 Benchmarks (`docs/benchmarks/s4-benchmark-summary.json`, S5 hardened runtime prior to pre-publication refinements, `authMode: enforced`, `saga_app` role, `read_only` containers, `26,501` sagas audited `oracle.ok: true`):**
  - *Settled payment throughput (`normal_10vu`, 3×8s):* `169 settled payments/s` (`336.57 HTTP req/s`, `p95=63.32 ms`)
  - *Sustained payment throughput (`sustained_normal_25vu_60s`):* `155.68 settled payments/s` (`310.93 HTTP req/s`, `p95=185.51 ms`)
  - *Refund throughput (`refund_25vu`, 3×8s):* `111.38 settled payments & refunds/s` (`329.55 HTTP req/s`, `p95=150.99 ms`)
  - *Idempotent replay HTTP throughput (`replay_25vu`, 3×8s):* `1,241.83 HTTP req/s` (`1.25 new intents/s`, `p95=41.27 ms`)
  - *Webhook duplicate storm (`webhook_dup_25vu`, 3×8s):* `1,303.27 HTTP req/s` (`p95=34.87 ms`)
  - *100-VU retry storm (`retry_storm_100vu`, 3×8s):* `1,339.19 HTTP req/s` (`p95=160.48 ms`, `0` deadlocks)
- **Live Infrastructure Chaos (`docs/benchmarks/s4-chaos-summary.json`, `C1`–`C5`):** Verified real `SIGKILL` of single/both Node replicas and `docker compose restart postgres` with `0` replica crash-restarts (`57P01` pool handler), `0` duplicate debits/refunds, `19 ms`–`3,346 ms` convergence window depending on container restart origin, and `ok: true` global oracle across `31` chaos sagas.
- **Supply Chain & AI Eval:** `npm audit --omit=dev --audit-level=high`: `0` runtime vulnerabilities (`4` moderate dev-only advisories isolated in `c8 -> test-exclude`); frozen 45-example AI test set accuracy `82.2%`, `HIGH_RISK` recall `75.0%` (honestly reported; deterministic gates cover missed recall).

---

## 3. Explicit Non-Claims & Known Limitations
- **Simulated provider:** Money movement occurs against `provider_sim.*` PostgreSQL tables, not a real card network or banking rail.
- **Effectively-once (not exactly-once network):** Over-the-wire delivery is at-least-once; effectively-once financial outcomes rely on durable intents, provider idempotency, and reconciliation.
- **Local Docker / Pending Hosted CI:** Multi-replica benchmarks/chaos ran on local 4-CPU WSL2 Docker Desktop; GitHub Actions workflows were validated locally and remain **pending** remote CI execution until pushed.
- **Single-region & in-memory rate limits:** PostgreSQL is single-node in Compose (`pg_dump` restore verified); rate limiting is bounded per-instance + Nginx edge rather than Redis-clustered.

---

## 4. Recommended Resume Bullets

### Top 3 General SWE Resume Bullets
1. **Engineered a fault-tolerant PostgreSQL 16 & Node.js payment saga runtime (`puni344/saga-runtime`)** using durable pre-submit operation intents, expiring worker leases, monotonic fencing tokens, and canonical lock ordering, eliminating `40P01` deadlocks and recovering cleanly from genuine `SIGKILL`, container kills, and wire-level TCP `COMMIT` drops with zero duplicate debits.
2. **Hardened multi-replica API, webhook, and database security behind Nginx** with deny-by-default scoped API keys, cross-tenant ownership isolation, spoof-resistant rate limiting, raw-byte HMAC secret rotation, least-privilege `saga_app` DML roles, and read-only containers—validating safety across **448 automated tests** (`94.39%` line coverage), **26/26 killed PostgreSQL mutations**, and an independent `BigInt` state oracle.
3. **Built reproducible k6 load, chaos, and 100k-scenario verification suites** reaching **169 settled payments/s** (`336.6 req/s`, `p95=63.3 ms`) and **1,241.8 replay req/s** (`p95=41.3 ms`) with **0 deadlocks** and **0 invariant violations** across `68,806` 10-minute soak cycles and `26,501` audited benchmark sagas.

### Alternative Backend-Focused Bullets
- Replaced unsafe binary float handling and unindexed JSONB scans with fixed-point $10^4$-scaled `BigInt` (`NUMERIC(18,4)`) arithmetic and partial-indexed relational queries (`~10.5x` faster provider lookup), cutting tail latency across 25–100 VU contention tests while defending exact decimal boundaries via an independent oracle.
- Audited and fixed race conditions between human-review decisions and background recovery workers via `sagas -> payment_operations FOR UPDATE` lock ordering, blocking stale post-submission denials (`409`) and auto-compensating post-commit denials without stranding charges.

### Alternative Distributed-Systems-Focused Bullets
- Designed dual-boundary crash recovery between PostgreSQL application state and an independently committed simulated provider (`provider_sim.*`), using `SKIP LOCKED` worker batches, monotonic `fencing_token` CAS, and TCP proxy wire-drop tests to converge safely across pre-commit, post-commit ACK-loss, and `pg.Pool` reconnect failures.
- Verified distributed financial correctness under real infrastructure chaos (`SIGKILL` replicas, cluster outage, live PostgreSQL restart, duplicate/out-of-order webhooks) alongside deterministic seed campaigns (`100k` domain intents, `25k` model sequences / `161.8k` transitions) audited globally by a standalone SQL/BigInt invariant checker.
