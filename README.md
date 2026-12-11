# Saga Runtime

[![Saga Runtime CI](https://github.com/puni344/saga-runtime/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/puni344/saga-runtime/actions/workflows/ci.yml)

A fault-tolerant **payment & refund orchestration runtime** demonstrating effectively-once financial state recovery across multiple stateless Node.js replicas, shared PostgreSQL 16 (with a `node:sqlite` reference adapter), hardened API security, and deterministic AI safety gating.

> **Disclaimer (Simulated Provider & Verification Scope):** Financial charges and refunds execute against an independently durable **simulated payment provider** (`provider_sim.*` tables in PostgreSQL / `PaymentRailSimulator` in SQLite), not live banking networks or PCI-certified rails. Benchmarks and chaos suites reflect local Docker Desktop runs; automated SQLite, PG16 distributed/mutation, and Docker supply-chain jobs run in GitHub Actions CI.

---

## 1. Why Distributed Payment Recovery Is Difficult
When a replica calls an external payment provider, the network can fail **after** the provider charges the account but **before** the local database persists the charge or returns HTTP `200`. Blindly retrying creates duplicate debits; silently rolling back strands settled charges; allowing slow workers to resume after lease timeout causes split-brain overwrites.

Saga Runtime solves this through **durable pre-submit operation intents, fenced conditional writes, external truth reconciliation, and independent correctness auditing**.

---

## 2. Architecture

```mermaid
flowchart LR
    C[Authenticated Clients / Ops / Reviewers] -->|Bearer / X-API-Key| NX[Nginx Reverse Proxy]
    W[Webhook Senders] -->|HMAC-SHA256 Raw Body| NX
    AI_EXT[Optional External LLM] -.->|Untrusted Interpretation| R1
    NX --> R1[Stateless Replica A + RecoveryWorker]
    NX --> R2[Stateless Replica B + RecoveryWorker]
    R1 -->|DML Only: saga_app| PG[("PostgreSQL 16: public.* & provider_sim.*")]
    R2 -->|DML Only: saga_app| PG
    MIG[pg-migrate Init Container] -->|Schema Owner: saga| PG
```

- **Stateless Replicas (`src/server.js`):** Enforce auth/RBAC, per-tenant ownership, rate limiting, and forward-only transaction boundaries.
- **Persistent App Layer (`src/persistence/postgres-store.js`, `sqlite-store.js`):** Optimistic version CAS (`WHERE version = $N`), unique client-scoped idempotency keys, and checksum-verified SQL migrations ([`migrations/`](migrations/)).
- **Independent Provider Simulation (`src/rail-durable.js`):** Separate connection pool and ACID transactions on `provider_sim.*` so provider charges survive local rollback or replica `SIGKILL`.
- **Background Recovery (`src/recovery/worker.js`, `operations.js`):** Claims expired/unclaimed operations via `SKIP LOCKED`, queries provider truth first, and finalizes under strict canonical lock order (`sagas -> payment_operations`) and monotonic `fencing_token`.

---

## 3. Payment Lifecycle & Durable Operation Protocol

States (`src/saga.js`): `CREATED -> AUTHORIZED -> PROCESSING -> EXTERNAL_UNKNOWN -> RECONCILING -> SUCCEEDED -> COMPENSATING -> REFUNDED | FAILED`.

```mermaid
sequenceDiagram
    participant C as Client
    participant R1 as Replica A
    participant DB as PostgreSQL (sagas + payment_operations)
    participant P as Provider (provider_sim.*)
    participant R2 as Replica B (RecoveryWorker)

    C->>R1: POST /api/begin (idempotencyKey, amount)
    R1->>DB: INSERT sagas ON CONFLICT DO NOTHING -> CREATED
    C->>R1: POST /api/attempt (sagaId)
    R1->>DB: TX begin, authorize PAYMENT_SUBMIT & CLAIM(fence=1), commit
    R1->>P: submitPaymentAsync(idempotencyKey)
    P-->>P: COMMIT provider_sim.payments (SUCCEEDED)
    Note over R1: Replica A killed (SIGKILL) before local commit!
    Note over DB: Lease on fence=1 expires
    R2->>DB: Reclaim via SKIP LOCKED (fence=2)
    R2->>P: getPaymentStatusAsync(idempotencyKey) -> SUCCEEDED
    R2->>DB: TX begin, assert version & fence=2, commit DEBIT
```

- **Idempotency & Client Isolation:** Replays with identical amounts return the existing saga idempotently; differing amounts return `conflict: AMOUNT_MISMATCH`. Under enforced auth, keys use collision-free encoding (`cid:<urlenc(clientId)>:<urlenc(idempotencyKey)>`) and cross-tenant saga access returns `403`.
- **Stale Fencing:** Slow workers holding `fence < current` are rejected (`409 STALE_LEASE`) before modifying local state.
- **No Claim of Exactly-Once Delivery:** HTTP requests and webhooks are at-least-once; **effectively-once financial effects** come from pre-call durable intents, provider uniqueness constraints, and reconciliation.

---

## 4. Exact Monetary Representation
Money values use fixed-point **`BigInt` scaling (`10^4`)** in [`src/money.js`](src/money.js) (`(0, 900_000_000_000]`, up to 4 fractional digits) and `NUMERIC(18, 4)` in PostgreSQL, bypassing binary IEEE-754 float coercion on JSON ingestion (`src/server.js`) and provider storage. (`sagas.amount_minor` preserves its S2 column name while storing `NUMERIC(18, 4)` decimal units.)

---

## 5. AI-Assisted Risk Analysis & Hard Boundaries
`MockRiskAnalyzer` (offline default, `$0` cost) or `LLMRiskAnalyzer` ([`src/ai/risk-analyzer.js`](src/ai/risk-analyzer.js)) extracts structured payment intent (`payee`, `authority_claim`, `override_language`, `confidence`), treated strictly as **untrusted data**:
- Deterministic [`src/ai/policy.js`](src/ai/policy.js) enforces hard limits (`BLOCK`) and evidence gates (`REVIEW`) regardless of prompt injections claiming `ALLOW`.
- **Honest AI Evaluation (frozen 45-example test set):** `82.2%` overall accuracy, **`75.0%` `HIGH_RISK` recall** (never hidden; adversarial attack suites prove deterministic hard rules and human `/api/review` gates still hold even when the classifier misses high-risk inputs).

---

## 6. Security Model
Full threat model in [`docs/security/threat-model.md`](docs/security/threat-model.md). Summary:
- **Deny-by-default authentication (`src/security.js`):** Enabled automatically when `NODE_ENV=production` or `AUTH_MODE=enforced` (refuses `ALLOW_INSECURE_DEMO` / `AUTH_MODE=demo` in production). Supports SHA-256 constant-time lookup and live key rotation/revocation via `API_KEYS_FILE`.
- **Scoped RBAC & Multi-Client Ownership:** Distinct permissions (`payments:write`, `payments:read`, `payments:read_all`, `payments:reconcile`, `payments:refund`, `reviews:decide`, `observability:read`, `admin:manage`, `demo:run`). Regular clients cannot view or mutate other tenants' sagas (`403`).
- **Dangerous Controls Disabled by Default:** `/api/simulate`, `/api/benchmark`, `/api/evaluate`, and arbitrary fault-injection `scenario`/`faultPoint` parameters return `403` unless `ALLOW_DEMO_CONTROLS=true` AND caller holds `demo:run`.
- **HTTP, Webhook & PG Hardening:** `64 KiB` JSON / `128 KiB` webhook limits, `415`/`405`/`414` enforcement, security headers, strict CORS allowlist, spoof-proof per-instance rate limiting (`TRUST_PROXY`), raw-byte HMAC rotation (`WEBHOOK_PREVIOUS_SECRET`), cryptographically bound replay timestamp validation (`signTimestamped` / signed JSON timestamp), secret/URL scrubbing, and DML-only `saga_app` PG runtime user (`deploy/postgres-init-roles.sql`).

---

## 7. Verification, Chaos & Benchmark Evidence

| Verification Layer | Result & Scope | Reference |
|---|---|---|
| **Full Automated Suite (PG16)** | **449 / 449 passed**, `0` failed (updated baseline + migration timeout regression; see CI run) | `npm run coverage` |
| **Targeted PG Mutations** | **26 / 26 killed** in single batch run (`0` survived; targeted suite, not full AST mutation) | `npm run test:mutate` |
| **Synthetic Domain & PG Campaigns** *(historical S4 baseline commit `cb69087`, pre-auth PG16)* | Domain: `100k` intents, `10k` random failures, `25k` sequences / `161.8k` transitions (`0` violations); PG16: `2k` persisted intents (`0` violations) | [`s4-campaign-summary.json`](docs/benchmarks/s4-campaign-summary.json) |
| **k6 Multi-Replica Benchmarks** *(historical commit `a93e16a`, S5 Docker Desktop `AUTH_MODE=enforced`, `saga_app`, `read_only`)* | Normal `10VU`: **`169 settled/s`** (`336.6 req/s`, `p95=63.3ms`); Refund `25VU`: **`111.4 refunds/s`** (`p95=151ms`); Sustained `60s`: **`155.7 settled/s`** (`9,341` payments); Replay `25VU`: **`1,241.8 req/s`** (`p95=41.3ms`); Retry storm `100VU`: **`1,339.2 req/s`** (`0` deadlocks). `26,501` sagas audited `oracle.ok: true` | [`s4-benchmark-summary.json`](docs/benchmarks/s4-benchmark-summary.json) |
| **Live Infrastructure Chaos** *(historical commit `a93e16a`, S5 hardened Docker Desktop Compose)* | `C1` replica `SIGKILL`, `C2` cluster outage, `C3` live PG restart (`0` replica crashes), `C4` webhook storm, `C5` saturation (`31` sagas `oracle.ok: true`, `0` duplicates) | [`s4-chaos-summary.json`](docs/benchmarks/s4-chaos-summary.json) |
| **600s Extended Soak** *(historical S4 baseline commit `cb69087`, pre-auth PG16)* | `68,806` unique cycles, `0` errors/deadlocks/stuck leases, flat PG connections (`27`–`31`), global oracle `ok: true` | [`s4-soak-summary.json`](docs/benchmarks/s4-soak-summary.json) |
| **Backup & Restore Drill** *(historical commit `a93e16a`, S5 Docker Desktop Compose)* | `pg_dump` restored to clean PG16 DB, verified schema `[1,2,3]`, drained pending recovery op, oracle `ok: true` | [`s4-backup-restore-summary.json`](docs/benchmarks/s4-backup-restore-summary.json) |
| **Supply Chain Audit** | `npm audit --omit=dev`: **`0` runtime vulns** (`4` moderate dev-only advisories in `c8`) | [`supply-chain-and-audit.md`](docs/security/supply-chain-and-audit.md) |

---

## 8. Quick Start

### Option A — Local SQLite (Zero External Dependencies)
```bash
npm ci
npm test                        # Runs unit, domain, HTTP, security & SQLite suites
npm run demo:excellence         # Runs 5-scene AI policy + crash recovery walkthrough
```

### Option B — Local PostgreSQL 16 (Tests, Walkthrough & Mutations)
```bash
# Requires PostgreSQL 16 running locally (see .env.example)
export TEST_DATABASE_URL="postgres://saga_test:saga_test_pw@127.0.0.1:15434/saga_test_db"
npm run coverage                # Full 448-test PG16 + c8 coverage suite
npm run test:security           # Security, least-privilege & wire-level TCP drop suite
npm run test:mutate             # Full 26-mutant PG verification batch
npm run demo:walkthrough        # 3-minute 2-replica PG16 crash + review + oracle walkthrough
```

### Option C — Hardened Multi-Replica Docker Compose
```bash
docker compose up -d --build --wait
# Nginx edge on http://127.0.0.1:18080 (enforced auth, saga_app DB role, read-only containers)
docker compose down -v          # Clean teardown including volume
```

---

## 9. Known Limitations
1. Single PostgreSQL primary in Compose; multi-region active-active failover is out of scope.
2. Fixed-window rate limiting runs per replica + Nginx proxy without external Redis coordination.
3. Continuous integration in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) covers SQLite, PG16, security, coverage, mutations, audit, SBOM, and Docker builds; performance k6 benchmarks and live Compose chaos suites remain separate reproducible local/runner scripts.
4. Provider side (`provider_sim.*`) models local durability boundaries rather than live PSP network SLAs or PCI DSS infrastructure.

---

## 10. Deeper Engineering Documentation
- **Walkthrough & Core Specs:** [`ARCHITECTURE.md`](ARCHITECTURE.md) | [`s3-distributed-correctness-spec.md`](docs/architecture/s3-distributed-correctness-spec.md)
- **Failure Modes & Traceability:** [`reliability-and-failure-modes.md`](docs/architecture/reliability-and-failure-modes.md) | [`traceability-matrix.md`](docs/architecture/traceability-matrix.md)
- **Security & Supply Chain:** [`threat-model.md`](docs/security/threat-model.md) | [`supply-chain-and-audit.md`](docs/security/supply-chain-and-audit.md)
- **Runbooks & Benchmarks:** [`recovery-and-backup.md`](docs/runbooks/recovery-and-backup.md) | [`s4-chaos-and-benchmarks.md`](docs/architecture/s4-chaos-and-benchmarks.md)
- **Case Studies & Portfolio:** [`engineering-case-studies.md`](docs/case-studies/engineering-case-studies.md) | [`resume-evidence.md`](docs/portfolio/resume-evidence.md) | [`interview-guide.md`](docs/portfolio/interview-guide.md)
