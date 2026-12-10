# Saga Runtime S3 — Multi-Replica Operations, Benchmarks & Verification

## 1. Architecture Summary
- **Cross-replica coordination:** `OperationCoordinator` ([src/recovery/operations.js](../../src/recovery/operations.js)) backed by PostgreSQL 16 table `public.payment_operations` ([migrations/003_durable_operations.sql](../../migrations/003_durable_operations.sql)), monotonic per-saga `fencing_token`, expiring leases (`lease_owner`, `lease_expires_at`), and `FOR UPDATE OF po SKIP LOCKED` disjoint recovery claiming. No Redis, Kafka, or open DB transaction across external calls.
- **Recovery worker:** `RecoveryWorker` ([src/recovery/worker.js](../../src/recovery/worker.js)) runs bounded indexed polling (`idx_payment_operations_recoverable`), jittered exponential backoff, bounded concurrency, `MANUAL_REVIEW` escalation upon `max_attempts`, and skips never-authorized `CREATED` sagas and `PENDING`/`DENIED` human-review sagas.
- **Observability & Shutdown:** [src/telemetry.js](../../src/telemetry.js) provides secret-redacted structured logging, request/correlation IDs, `X-Replica-Id`, JSON `/api/metrics`, Prometheus `/metrics`, and readiness draining (`/api/ready` returning `503` during graceful shutdown).
- **Independent correctness oracle:** [src/recovery/oracle.js](../../src/recovery/oracle.js) audits persisted PostgreSQL tables (`sagas`, `payment_operations`, `events`, `provider_sim.payments`, `provider_sim.refunds`) without calling `SagaEngine.verify()`.

## 2. Multi-Replica Compose & Nginx Topology
- Configured in [Dockerfile](../../Dockerfile) (`node:24.19.0-alpine`, non-root `USER node`, `/api/ready` healthcheck), [deploy/nginx.conf](../../deploy/nginx.conf) (`replica-a:3000` & `replica-b:3000`, `proxy_next_upstream off`), and [docker-compose.yml](../../docker-compose.yml) (`postgres:16.16-alpine`, `nginx:1.27-alpine`, `replica-a`, `replica-b`).
- Verified round-robin distribution (`X-Replica-Id`), non-root container execution (`uid=1000(node)`), container kill (`SIGKILL`) recovery of `EXTERNAL_UNKNOWN -> SUCCEEDED` on surviving replica, and observed Nginx transient `504` window on dead-container `GET` under `proxy_next_upstream off`.

## 3. Initial Multi-Replica k6 Benchmark Results
Measured on `win32/x64` (`Intel i5-1235U`, 16 GB RAM, 4 GB WSL cap, commit baseline `2df12f3`) against live 2-replica Compose + Nginx (`http://127.0.0.1:18080`) + `postgres:16.16-alpine`:

| Workload | VUs | Duration | HTTP Reqs | Rate (req/s) | OK Ops | Expected 409 | Unexpected Errors | p50 (ms) | p95 (ms) | p99 (ms) | Replica Split (A / B) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `normal` | 10 | 8s | 3,682 | 458.83 | 1,841 | 0 | 0 | 20.55 | 47.11 | 68.78 | 1,841 / 1,841 |
| `replay` | 25 | 8s | 1,518 | 189.21 | 560 | 199 | 0 | 14.83 | 1,036.77 | 1,081.41 | 759 / 759 |
| `mixed` | 50 | 8s | 5,548 | 685.04 | 3,180 | 0 | 0 | 50.25 | 190.02 | 223.40 | 2,775 / 2,773 |
| `retry_storm` | 100 | 8s | 6,464 | 799.91 | 2,604 | 628 | 0 | 59.11 | 201.89 | 2,045.09 | 3,232 / 3,232 |

- **Post-run independent global DB oracle (`4,235` total sagas):** `0` invariant failures, `0` duplicate provider charges/refunds, `0` duplicate saga keys, `0` orphan operations.
- **Recovery backlog drain probe (`12` injected `crash_after_success` sagas):** `12/12` recovered (`totalDrainWallMs: 6367`, `p50: 6573 ms`, `p95: 6741 ms`, `max: 6741 ms`).

## 4. CI Workflow Status (`.github/workflows/ci.yml`)
- Configured locally (`sqlite-tests`, `postgres-distributed-tests`, `docker-and-supply-chain`).
- **Distinction:** CI configuration has not been executed on GitHub-hosted runners because no branch was pushed (`no push` rule). Every underlying step (`npm ci`, SQLite tests, PostgreSQL 16 tests + `c8` coverage, `docker build`, `npm audit --omit=dev --audit-level=high`) was verified locally.

## 5. S3.8 Canonical Lock Ordering & Final Verification Summary
- **AB-BA deadlock fix (`40P01`):** Under `c8` V8 coverage load on 100-way `/api/begin` + `/api/attempt` concurrency, `OperationCoordinator.finalizeWithFence()` and `scheduleRetryOrEscalate()` previously locked `payment_operations FOR UPDATE` before `sagas FOR UPDATE`, opposing `authorizeAndClaim()` (`sagas` -> `payment_operations`). Both paths in [src/recovery/operations.js](../../src/recovery/operations.js) were standardized to acquire `sagas FOR UPDATE` first and `payment_operations FOR UPDATE` second.
- **Final post-edit verification:**
  - PostgreSQL 16 `npm test`: `344` passed, `0` failed, `0` skipped (`46.82s`).
  - PostgreSQL 16 `npm run coverage` (`c8`): `344` passed, `0` failed, `0` skipped (`39.18s`), `90.63%` lines/stmts, `79.67%` branches, `89.31%` functions (`src/persistence`: `93.83%` lines / `77.00%` branches; `src/recovery`: `78.65%` lines / `62.53%` branches).
  - Standalone SQLite `npm test`: `305` passed, `0` failed, `8` skipped PostgreSQL suites (`38.75s`).
  - `node scripts/mutate-pg.js`: `14/14` PostgreSQL & distributed mutations killed (`PG_M01`–`PG_M14`).
  - `node demo/excellence-demo.js`: all 5 scenes passed (`frozen final-45 check: accuracy 82.2% | HIGH_RISK recall 75.0%`).
  - `npm audit --omit=dev --audit-level=high`: `0` vulnerabilities.
- **Safe rollback:** Preserve `upgrade/production-readiness` history and roll back via `git branch backup/s3-head`, worktrees, or `git revert`, or inspect `s2-checkpoint` (`5502bcbaa3bb02b33e9d4f18748937107ba76f37`). See [rollback.md](./rollback.md).
