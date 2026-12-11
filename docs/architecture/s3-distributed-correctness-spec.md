# Saga Runtime S3 — Distributed Correctness Specification

## 1. Scope & Defensible Claim
- **Target property:** Effectively-once financial effects per payment intent (`idempotencyKey`) and per refund intent across multiple stateless Node.js replicas backed by shared PostgreSQL 16 and an independently durable simulated payment provider (`provider_sim.*`).
- **Explicit non-claim:** We do **not** claim exactly-once network delivery over HTTP or webhook channels. At-least-once HTTP retries, duplicate webhook deliveries, worker crashes, and network timeouts are assumed normal; safety rests on durable idempotency constraints, fenced conditional state transitions, and independent provider truth queries.

---

## 2. Failure & Isolation Assumptions
- **Process crashes:** Any replica or background worker may suffer `SIGKILL` / container kill at any instruction boundary (before provider call, after provider commit before ACK, between provider commit and local saga DB commit, mid-recovery, or after DB commit before HTTP response).
- **Concurrent execution:** Multiple HTTP replicas and recovery workers run concurrently with independent heaps, local locks, and connection pools sharing one PostgreSQL 16 cluster.
- **Database isolation:** `READ COMMITTED` transactions paired with explicit row locks (`SELECT ... FOR UPDATE`), `SKIP LOCKED` work claiming, unique constraints (`UNIQUE`), optimistic compare-and-swap (`WHERE version = $expected`), and monotonic fencing tokens (`WHERE fencing_token = $expected`). No database transaction is ever held open across an external provider call.
- **Database commit ambiguity:** If `COMMIT` fails after network transmission (or pool drop), the worker does **not** assume rollback; subsequent recovery reloads authoritative PostgreSQL state before acting (`DB_COMMIT_OUTCOME_UNKNOWN`).
- **Provider guarantees (`PostgresProviderRail` on `provider_sim.*`):**
  - Independent commit boundary outside `public.sagas` transactions.
  - Idempotent charge submission keyed by `idempotency_key` (`UNIQUE`).
  - Idempotent refund submission keyed by refund `idempotency_key` (`UNIQUE`).
  - Durable status queries (`getPaymentStatusAsync`, `getRefundStatusAsync`) reflecting committed provider state even after app crash.

---

## 3. Core Safety Invariants
1. **No duplicate debit:** For any `sagaId` / `paymentIntentId`, committed ledger entries contain at most one `DEBIT`, and `provider_sim.payments` contains at most one charge row for its `idempotency_key`.
2. **No duplicate refund:** For any `sagaId`, committed ledger entries contain at most one `REFUND`, and `provider_sim.refunds` contains at most one successful refund row for its `refund_idempotency_key`.
3. **Authorization & human review safety:** A payment awaiting `review.status === 'PENDING'` or rejected via `'DENIED'`, or blocked by AI hard policy rules (`BLOCK`), cannot be submitted or recovered automatically. Never-authorized `CREATED` sagas (no authorized operation or `AUTHORIZED`/`PROCESSING`/`EXTERNAL_UNKNOWN`/`RECONCILING` record) are **not** auto-submitted by recovery workers.
   - **Exact authorization linearization point:** `review.status` transitioning `PENDING -> APPROVED` before `PAYMENT_SUBMIT` acquires an active lease (`authorizeAndClaim`).
   - **Post-authorization denial semantics:** Via `/api/review` (`OperationCoordinator.resolveReviewTransaction`), denial is permitted atomically BEFORE irreversible submission begins; once `PAYMENT_SUBMIT` holds an active claim or a charge already exists on `provider_sim.payments`, `/api/review` rejects denial (`409 REVIEW_CANNOT_DENY_AFTER_SUBMISSION`). As defense-in-depth, if a race sets `review.status = 'DENIED'` after `provider_sim.payments` already committed `SUCCEEDED`, `finalizeWithFence()` and `RecoveryWorker` refuse to strand the external debit: they record the honest `DEBIT`, transition to `COMPENSATING`, and enqueue an automatic `REFUND` operation (recovery exempts `REFUND` ops from `PENDING`/`DENIED` blocks) so net financial balance converges to `0` (`REFUNDED`). If no provider charge settled, finalization aborts with `REVIEW_GATE_BLOCKED`.
4. **No unsafe retry:** Retrying payment submission while `state IN ('EXTERNAL_UNKNOWN', 'RECONCILING', 'COMPENSATING')` is forbidden until reconciliation resolves external truth.
5. **Monotonic terminal outcomes & event precedence:** Terminal states (`SUCCEEDED`, `FAILED` when externally failed/denied, `REFUNDED`) cannot regress due to delayed or out-of-order webhooks. Only `SUCCEEDED -> COMPENSATING -> REFUNDED` (or `COMPENSATING -> FAILED/EXTERNAL_UNKNOWN`) is legal post-capture. Conflicting webhook payloads reusing an existing `event_id` (`payload_hash` mismatch) are rejected (`EVENT_PAYLOAD_CONFLICT`).
6. **Stale-worker & stale-writer fencing:** Any replica or worker finalizing a payment or refund operation must satisfy both `sagas.version = $expectedVersion` and `payment_operations.fencing_token = $expectedToken`. A stale worker whose lease expired and was superseded by a newer claim (`fencing_token` incremented) cannot overwrite the newer decision. All coordinator transactions acquire row locks in strict canonical order (`public.sagas FOR UPDATE` before `public.payment_operations FOR UPDATE`) to eliminate AB-BA deadlocks (`40P01`).
7. **Failed/ambiguous refunds never falsely complete:** A `FAILED` or `UNKNOWN` refund leaves state `COMPENSATING` / `EXTERNAL_UNKNOWN` (never `REFUNDED` and zero `REFUND` ledger entry) and remains eligible for refund reconciliation or manual escalation when permanently failing.
8. **Monetary boundary & exact arithmetic:** Amounts are finite positive decimal values with at most 4 fractional digits (`(0, 900_000_000_000]`), represented in PostgreSQL as `NUMERIC(18, 4)` and validated/scaled via $10^4$-scaled `BigInt` arithmetic in [src/money.js](../../src/money.js) without binary float pre-rounding at API JSON boundaries (`src/server.js` passes raw JSON strings/numbers directly to `parseMoneyScaled`). **Legacy column clarification:** `public.sagas.amount_minor` (`NUMERIC(18, 4)`) retains its S2 column identifier for backward schema compatibility, while storing exact fixed-point decimal currency units (up to 4 fractional digits, e.g. `19.9900`) rather than scaled integers.

---

## 4. Linearization Points

| Operation | Linearization Point |
|---|---|
| Saga creation (`begin`) | Commit of `INSERT INTO sagas ... ON CONFLICT (idempotency_key) DO NOTHING` |
| Payment authorization | Commit of `PAYMENT_SUBMIT` operation in `payment_operations` (`status = 'AUTHORIZED'`) |
| Worker claim & fence | Commit of `UPDATE payment_operations SET status = 'CLAIMED', lease_owner = ..., lease_expires_at = ..., fencing_token = fencing_token + 1` |
| External charge settlement | Independent commit of `INSERT INTO provider_sim.payments ... ON CONFLICT (idempotency_key) DO NOTHING` |
| Local debit finalization | Commit of `UPDATE sagas SET version = version + 1 ... WHERE version = $expected` + `UPDATE payment_operations ... WHERE fencing_token = $expected` |
| External refund settlement | Independent commit of `provider_sim.refunds` + `provider_sim.payments` update |
| Local refund finalization | Commit of `REFUNDED` saga update + `REFUND` op completion under CAS + fencing check |
| Webhook deduplication | `INSERT INTO events ... ON CONFLICT (event_id) DO NOTHING` + `payload_hash` equality check |

---

## 5. Recovery Eligibility & Liveness Expectations
- **Eligible for background recovery:**
  - `PAYMENT_SUBMIT` in `status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')` where the saga is NOT `review.status IN ('PENDING', 'DENIED')`, lease is unclaimed or expired (`lease_expires_at <= NOW()`), `next_retry_at <= NOW()`, and `attempt_count < max_attempts`.
  - `PAYMENT_RECONCILE` / `REFUND` in `status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')` whose lease is unclaimed or expired and `attempt_count < max_attempts`.
- **Ineligible / terminal / escalated:**
  - `CREATED` sagas with no `PAYMENT_SUBMIT` operation (never authorized).
  - Any saga with `review.status IN ('PENDING', 'DENIED')`.
  - Operations exceeding `max_attempts` transition to `MANUAL_REVIEW` and stop automatic retries cleanly without inventing financial entries.
- **Liveness expectation:** Provided at least one healthy replica runs its bounded recovery worker and PostgreSQL + provider are reachable, any interrupted eligible operation with `attempt_count < max_attempts` converges to `SUCCEEDED`, `FAILED`, or `REFUNDED` (or `MANUAL_REVIEW` after retry budget exhaustion) within bounded lease + backoff time.

---

## 6. Protocol Sequence Diagrams

### A. Crash After External Commit & Cross-Replica Recovery
```mermaid
sequenceDiagram
    participant C as Client
    participant R1 as Replica A
    participant DB as PostgreSQL (sagas + payment_operations)
    participant P as Provider (provider_sim.*)
    participant R2 as Replica B (Recovery Worker)

    C->>R1: POST /api/attempt (sagaId)
    R1->>DB: TX begin, authorize PAYMENT_SUBMIT & CLAIM(fence=1), commit
    R1->>P: submitPaymentAsync(idempotencyKey)
    P-->>P: COMMIT provider_sim.payments (SUCCEEDED)
    Note over R1: SIGKILL / Crash before local finalization!
    Note over DB: Lease on fence=1 expires
    R2->>DB: Claim expired op (fence=2, lease_owner=R2)
    R2->>P: getPaymentStatusAsync(idempotencyKey)
    P-->>R2: SUCCEEDED (same paymentId, zero duplicate charge)
    R2->>DB: TX begin, assert sagas.version & fence=2, commitLedger()
```

### B. Stale Worker Fencing
```mermaid
sequenceDiagram
    participant W1 as Slow Worker 1 (fence=1)
    participant DB as PostgreSQL
    participant W2 as Worker 2
    participant P as Provider

    W1->>DB: Claim op (fence=1, TTL=100ms)
    Note over W1: Paused beyond TTL
    W2->>DB: Claim expired op (fence=2)
    W2->>P: getPaymentStatusAsync() -> SUCCEEDED
    W2->>DB: Finalize WHERE version=v1 AND fencing_token=2 -> COMMIT (v2)
    W1->>DB: Attempt finalize WHERE version=v1 AND fencing_token=1
    DB-->>W1: 0 rows matched -> STALE_LEASE / CONCURRENT_ACCESS (rejected)
```

### C. Refund Recovery
```mermaid
sequenceDiagram
    participant C as Caller / Worker
    participant R as Replica
    participant DB as PostgreSQL
    participant P as Provider

    C->>R: compensate(sagaId)
    R->>DB: TX begin, authorize REFUND op (refundIdempotencyKey) & CLAIM, commit
    R->>P: refundPaymentAsync(paymentId, refundKey)
    alt Timeout / UNKNOWN
        R->>DB: Mark op EXTERNAL_UNKNOWN, saga EXTERNAL_UNKNOWN
        Note over R: Recovery worker queries getRefundStatusAsync(refundKey)
        P-->>R: REFUNDED -> finalize REFUNDED + 1 REFUND ledger entry
    else Confirmed FAILED
        R->>DB: Saga stays COMPENSATING, op scheduled with backoff (or MANUAL_REVIEW)
    end
```
