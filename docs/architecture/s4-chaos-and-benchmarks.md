# Saga Runtime S4 — Chaos, Reliability, Benchmarks & Verification Report

## 1. Benchmark Environment & Methodology (Final Hardened Build)
- **Evaluated Commit (runtime/compose):** `f4d310030c1ccbf6ea2b3c5f22dc7de7d00dd42f`
- **Host:** `win32/x64` (`12th Gen Intel(R) Core(TM) i5-1235U`, `12` logical cores, `15.68 GiB` host RAM; WSL2 capped at `4 GB` RAM / `4` processors / `2 GB` swap)
- **Container Images & Digests:**
  - App Replicas (`replica-a`, `replica-b`, non-root `USER node`, `256m` mem limit each): `node:24.19.0-alpine@sha256:d32cdf619f63fe0471182d08996dd516c6275bb5fd31ae06e55a570bd9e1ad43`
  - PostgreSQL (`512m` mem limit): `postgres:16.16-alpine@sha256:a0aa83bb6b608d6d3471e79745b6be0fd25f09d1ae6a2ad87bb4b0074816ffbf` (`server_version = 16.16`)
  - Nginx Proxy (`64m` mem limit, `proxy_next_upstream off`): `nginx:1.27-alpine@sha256:65645c7bb6a0661892a8b03b89d0743208a18dd2f3f17a54ef4b76fb8e2f2a10`
- **Load Driver & Seed:** `k6.exe v2.4.0 (commit/dd9395906d, go1.26.11, windows/amd64)`, workload seed `20261211`, warm-up `5s`, cool-down `800ms`, `3` paired trials per core workload plus `60s` sustained window.
- **Pool & Recovery Tuning:** `PG_POOL_MAX=12`, `PG_PROVIDER_POOL_MAX=8` per replica; `RECOVERY_INTERVAL_MS=250`, `RECOVERY_LEASE_MS=2000`.
- **Raw Machine-Readable Artifacts:**
  - [s4-benchmark-summary.json](../benchmarks/s4-benchmark-summary.json)
  - [s4-chaos-summary.json](../benchmarks/s4-chaos-summary.json)
  - [s4-soak-summary.json](../benchmarks/s4-soak-summary.json)
  - [s4-campaign-summary.json](../benchmarks/s4-campaign-summary.json)
  - [s4-backup-restore-summary.json](../benchmarks/s4-backup-restore-summary.json)

## 2. Multi-Trial & Sustained Workload Measurements
All throughput denominators are separated from persisted PostgreSQL counters and verified post-run (`27,522` sagas: `0` oracle failures, `0` deadlocks, `0` unexpected errors):

| Stage | VUs | Trials × Window | HTTP req/s (Median [Range]) | Unique Intents/s | Settled Pay/s | Settled Refund/s | p50 / p95 / p99 (Median ms) | Max PG Conns / Locks |
|---|---:|---|---:|---:|---:|---:|---|---:|
| `normal_10vu` | 10 | 3 × 8s | 430.25 [347.22–436.32] | 216.00 | 216.00 | 0 | 23.56 / 45.65 / 57.57 | 28 / 0 |
| `replay_25vu` | 25 | 3 × 8s | 1,519.89 [1,475.49–1,552.36] | 1.25 | 1.25 | 0 | 14.73 / 31.49 / 45.45 | 29 / 0 |
| `conflict_25vu` | 25 | 1 × 8s | 1,681.60 | 0.63 (`13,204` `409`/conflict) | 0 | 0 | 13.65 / 28.06 / 34.66 | 25 / 0 |
| `mixed_50vu` | 50 | 3 × 8s | 420.64 [401.33–438.48] | 184.00 | 184.00 (`61.38` rec/s) | 0 | 95.29 / 259.71 / 343.56 | 41 / 0 |
| `refund_25vu` | 25 | 3 × 8s | 289.74 [288.70–295.53] | 98.75 | 98.75 | 98.75 | 86.46 / 165.78 / 223.62 | 41 / 0 |
| `webhook_dup_25vu` | 25 | 3 × 8s | 858.66 [820.40–963.56] | 0.75 | 0.75 | 0 | 27.24 / 54.31 / 70.65 | 33 / 0 |
| `review_gate_10vu` | 10 | 1 × 8s | 512.89 | 513.63 | 0 (gated) | 0 | 18.02 / 30.77 / 42.22 | 17 / 0 |
| `retry_storm_100vu` | 100 | 3 × 8s | 959.11 [948.69–1,039.23] | 0.50 (`137` `409`) | 0.50 | 0 | 91.01 / 220.77 / 251.89 | 29 / 0 |
| `sustained_normal_25vu_60s` | 25 | 1 × 60s | 356.84 | 178.68 (`10,721` intents) | 178.68 | 0 | 59.76 / 156.85 / 203.76 | 41 / 0 |

### Saturation Root-Cause & Optimization Evidence
- **Pre-fix spike diagnosis (`replay_25vu p95 = 1,036.77 ms`, `retry_storm_100vu p99 = 2,045.09 ms`):** Prior to S3.8/S4.0, replicas shared `lease_owner = telemetry.replicaId` across concurrent HTTP requests on the same instance and acquired `payment_operations` before `sagas` in `finalizeWithFence()`. Concurrent replay bursts collided in AB-BA `40P01` deadlocks hitting PostgreSQL's `1000 ms` `deadlock_timeout` (`~1s`/`~2s` latency spikes). Enforcing per-request `claimOwner` and canonical `sagas -> payment_operations` lock order reduced `replay_25vu` p95 from `1,036.77 ms` to **`31.49 ms`** and `retry_storm_100vu` p99 from `2,045.09 ms` to **`251.89 ms`** with **0 deadlocks**.
- **`EXPLAIN ANALYZE` improvement:** `findSagaByProviderPaymentId()` previously used `OR (snapshot->>...)`, forcing a `Seq Scan on sagas` (`0.493 ms` at `1,500` rows). Splitting a relational indexed fast path (`WHERE provider_payment_id = $1 LIMIT 1`) restored `Index Scan using idx_sagas_provider_payment_id` (`0.047 ms`, ~10.5x faster).
- **`PostgresStore.begin()` duplicate fast path:** Checking indexed `sagas.idempotency_key` before constructing `SagaEngine`/JSONB snapshots doubled `replay_25vu` median HTTP throughput (`189.21 req/s -> 1,519.89 req/s`) without in-memory caching.

## 3. Infrastructure Chaos & 10-Minute Soak Summary
- **Live Compose Chaos (`C1`–`C5`, post-chaos oracle `ok: true` over `32` sagas):**
  - `C1_SINGLE_REPLICA_SIGKILL`: `6/6` operations recovered (`32 ms` financial convergence), `7` interrupted HTTP requests (`proxy_next_upstream off`), `3,476 ms` availability recovery.
  - `C2_BOTH_REPLICAS_SIGKILL`: outage detected, `202 ms` readiness recovery post-start, `6/6` converged in `111 ms`, `0` duplicates.
  - `C3_POSTGRES_RESTART`: `/api/ready` returned `503` during PG restart; `replicaA` and `replicaB` RestartCount stayed **`0`** (after fixing unhandled idle `pg.Pool` `57P01` socket errors); `4/4` converged in `19 ms`.
  - `C4_WEBHOOK_STORM_OUT_OF_ORDER`: `16` concurrent duplicate webhooks produced `1` apply; delayed `FAILED` did not regress `SUCCEEDED`.
  - `C5_SATURATION_CONCURRENT_RECOVERY`: `40` burst attempts over `10` keys yielded `16` `200`, `24` `409`, `0` unexpected errors (discovered & fixed shared `this.rail._failMode` async mutation across concurrent requests via per-call `opts.failMode`).
- **10-Minute Soak (`SOAK_SECONDS=600`, `12` VUs):**
  - `68,806` unique cycles (`68,806` payments, `7,865` refunds, `13,757` webhooks), `0` unexpected errors, `0` unhandled rejections, `0` deadlocks, `0` stuck leases.
  - Connections stayed flat (`27`–`31` PG conns); replica memory plateaued (`replica-a: 56.01 MiB / 256 MiB`, `replica-b: 57.55 MiB / 256 MiB`, `postgres: 337.7 MiB / 512 MiB`); interval p95 remained `88`–`123 ms`; `final_drained` oracle passed cleanly (`ok: true`, `68,806` sagas).

## 4. Large-Scale Correctness Campaign & Backup/Restore
- **Persisted PG16 Campaign (`s4-campaign.js`):** `2,000` unique persisted intents (`153` refunds), `oracleOk: true`, `0` duplicate charges/orphans.
- **Domain & Stateful Model Campaign (explicitly separate from DB campaign):** `100,000` unique simulated intents (`77,220` `SUCCEEDED`, `14,248` `REFUNDED`, `8,532` `FAILED`, `0` failures, seed `2026121101`); `10,000` randomized failure scenarios (`0` violations, seed `2026121102`); `25,000` `fast-check` sequences (`161,822` operation transitions, `0` violations, seed `2026121103`).
- **Backup & Restore (`verify:backup`):** `pg_dump` (`21,174` bytes) restored into isolated `dst` DB verified migrations `[1, 2, 3]`, drained `1` pre-backup unresolved op via `RecoveryWorker`, and passed global oracle (`3/3` sagas, `ok: true`).

## 5. Final Coverage & Remaining Uncovered Critical Branches
Measured on PostgreSQL 16 (`npm run coverage` — `434` passed, `0` failed, `0` skipped; `All files`: **94.54%** Lines/Stmts, **82.45%** Branches, **92.56%** Funcs):
- `src/recovery/operations.js` (`89.94%` L / `72.57%` B): uncovered branches are primarily defensive catch guards when `ROLLBACK` itself errors after a dropped socket and rare stale-row missing-saga error arms.
- `src/recovery/worker.js` (`88.85%` L / `75.20%` B): uncovered lines (`309-312`, `321-324`) correspond to post-exhaustion manual telemetry branches under `REFUND_FAILED` and non-critical `getBacklogCount` ignore catches.
- `src/persistence/postgres-store.js` (`91.08%` L / `70.25%` B) & `src/server.js` (`90.27%` L / `77.36%` B): uncovered branches are secondary `ROLLBACK` cleanup catches on dead TCP sockets, CLI startup exit paths (`process.exit(1)`), and forced-`SIGKILL` exits that bypass V8 coverage flushing by design.

## 6. Exact Reproduction Commands
```powershell
# Start isolated PG16 for local test suites:
docker run -d --name saga-pg-test -e POSTGRES_USER=saga_test -e POSTGRES_PASSWORD=saga_test_pw -e POSTGRES_DB=saga_test -p 127.0.0.1:15432:5432 postgres:16.16-alpine -c max_connections=150
$env:TEST_DATABASE_URL="postgres://saga_test:saga_test_pw@127.0.0.1:15432/saga_test"

npm run test:unit
npm run test:integration
npm run test:distributed
npm run test:chaos
npm run test:model
npm run coverage
npm run test:mutate
npm run campaign
npm run verify:backup

# Multi-replica Compose benchmarks, chaos & soak:
docker compose up -d --build
npm run bench
node scripts/s4-chaos.js
$env:SOAK_SECONDS="600"; npm run soak
```
