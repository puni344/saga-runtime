# Saga Runtime — Reliability Architecture & Failure-Mode Matrix (S4)

## 1. Reliability & Coordination Architecture
- **PostgreSQL 16 Authoritative State (`public.sagas`, `public.payment_operations`, `public.events`):**
  - Every saga transitions explicitly via optimistic version CAS (`WHERE saga_id = $1 AND version = $2`) paired with monotonic per-operation `fencing_token` checks.
  - All coordinator transactions acquire row locks in strict canonical order (`sagas FOR UPDATE` before `payment_operations FOR UPDATE`) to eliminate AB-BA PostgreSQL `40P01` deadlocks under contention.
  - Background recovery workers claim disjoint expired/eligible operations using `FOR UPDATE OF po SKIP LOCKED` on the indexed partial queue `idx_payment_operations_recoverable`.
  - No PostgreSQL transaction is ever held open across external provider calls.
- **External Provider Boundary (`provider_sim.*`):**
  - `PostgresProviderRail` commits charges and refunds on an independent connection pool and transaction scope so provider-side debits and refunds survive local saga rollbacks and `SIGKILL` crashes.
  - Failure-mode flags (`failMode`) are passed per invocation via call options (`opts.failMode`) rather than mutating a replica-shared property across `await` boundaries.
- **Connection Pool & Replica Resilience:**
  - `PostgresStore` and `PostgresProviderRail` bind pool-level `error` listeners so PostgreSQL server restarts (`57P01`) terminate idle sockets without crashing replica Node.js processes; pools automatically reconnect once PostgreSQL accepts traffic.
  - `/api/ready` returns HTTP `503` while PostgreSQL is unreachable or while the replica is draining on `SIGTERM`/`SIGINT`.
  - Webhook lookups use relational `provider_payment_id` indexed via `idx_sagas_provider_payment_id` (O(log N) Index Scan) with JSONB fallback only for legacy rows.

## 2. Failure-Mode & Recovery Matrix

| Failure Mode / Boundary | Detection Mechanism | Durability & Containment | Automatic Recovery Path |
|---|---|---|---|
| **Pre-authorization invalid input / crash** | Schema/money validator (`parseMoneyScaled`), DB `CHECK` constraints | Nothing persisted (`0` saga, `0` charge) | Caller retries `/api/begin` safely |
| **Authorized (`AUTHORIZED`) or claimed (`CLAIMED`) worker crash** | Lease expiry (`lease_expires_at <= NOW()`) | Durable `payment_operations` row survives | `RecoveryWorker` reclaims, bumps `fencing_token`, executes once |
| **During provider call before provider `COMMIT`** | Provider TX rollback / connection error | `provider_sim.payments` has `0` rows | Op marked `EXTERNAL_UNKNOWN`; worker retries idempotently |
| **`SIGKILL` after provider `COMMIT` before app ACK** | Lease expires on dead replica PID | Provider holds `1` `SUCCEEDED` row; `sagas` stays `CREATED` | Surviving replica queries provider truth, commits `1` `DEBIT`, zero second charge |
| **Provider response lost / timeout (`EXTERNAL_UNKNOWN`)** | Response timeout or `UNKNOWN` status | Retry blocked (`NAIVE_RETRY_BLOCKED`); op `EXTERNAL_UNKNOWN` | Worker / `/api/reconcile` / webhook converges via provider query |
| **Pre-commit app error / rollback** | Explicit `ROLLBACK` on `client.query` exception | App state rolled back cleanly; provider unchanged | Worker reconciles existing provider record without re-charging |
| **Ambiguous PostgreSQL `COMMIT` (TCP drop)** | `err.commitAmbiguous = true` on `COMMIT` catch | Client does NOT assume rollback | Recovery inspects authoritative DB `sagas.version`/`state` first; converges either way |
| **Post-commit HTTP response lost before client read** | Idempotent key / terminal state check | Already committed in `sagas` + ledger | Client retry receives idempotent `SUCCEEDED` replay (`0` second debit) |
| **`SIGKILL` / failure after provider refund `COMMIT`** | Expired `REFUND` lease or `COMPENSATING` state | `provider_sim.refunds` holds `1` `REFUNDED` row | Surviving worker queries `getRefundStatusAsync`, finalizes `REFUNDED` + `1` credit |
| **Post-commit human review denial race** | `resolveReviewTransaction` (`409`) + `finalizeWithFence` check | Cannot silence settled external charge | Rejects late HTTP `/api/review` `deny`; if flipped in DB post-commit, records debit + auto-enqueues `REFUND` |
| **Duplicate / out-of-order / conflicting webhook** | `events` PK + `payload_hash` check + monotonic transitions | Terminal states cannot regress; conflict returns `409` | First valid fact reconciles once; replays return `DUPLICATE_EVENT` |
| **Max recovery retries exhausted** | `attempt_count >= max_attempts` | Automatic retry halts; zero guessed ledger entries | Transitions operation to `MANUAL_REVIEW` for operator triage |

## 3. Explicit Known Limitations
- **Proxy non-idempotent POST safety (`proxy_next_upstream off`):** Nginx does not automatically replay in-flight `POST` requests to the surviving upstream if a replica crashes mid-connection, resulting in client-visible HTTP `502`/`504` failures on interrupted sockets during `SIGKILL` recovery windows; callers recover safely via idempotent HTTP retry or background worker drain.
- **Simulator vs real payment processor SLA:** `provider_sim.*` shares the local PostgreSQL host hardware/IOPS envelope (using an isolated schema and separate connection pool) rather than traversing WAN TLS latency to an external third-party gateway.
- **Process-local metrics / rate state:** Per-replica counters exported at `/metrics` and `/api/metrics` reset upon container restart; persistent state remains in PostgreSQL.
- **Simulated AI classifier:** CI and chaos runs use `MockRiskAnalyzer` to avoid paid external AI API calls.
