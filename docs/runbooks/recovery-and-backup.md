# Saga Runtime — Operations, Recovery & Backup/Restore Runbook (S4)

## 1. Recovery Backlog & `MANUAL_REVIEW` Operator Procedures
1. **Inspect recovery backlog and active leases:**
   ```sql
   SELECT operation_type, status, COUNT(*), MIN(next_retry_at) AS oldest_retry
     FROM payment_operations
    GROUP BY operation_type, status
    ORDER BY operation_type, status;
   ```
2. **Inspect operations escalated to `MANUAL_REVIEW` (`attempt_count >= max_attempts`):**
   ```sql
   SELECT po.operation_id, po.saga_id, po.operation_type, po.idempotency_key,
          po.last_error, s.state, s.provider_payment_id
     FROM payment_operations po
     JOIN sagas s ON s.saga_id = po.saga_id
    WHERE po.status = 'MANUAL_REVIEW'
    ORDER BY po.updated_at ASC;
   ```
3. **Inspect authoritative provider state before manual action:**
   ```sql
   SELECT payment_id, idempotency_key, amount, status, refunded, refund_id
     FROM provider_sim.payments
    WHERE idempotency_key = '<key>';
   ```
4. **Reconcile or retry safely:**
   - For payment uncertainty: query `/api/reconcile` with `{ "sagaId": "<sagaId>" }`.
   - For exhausted refunds whose provider issue cleared: call `POST /api/compensate/retry` with `{ "sagaId": "<sagaId>", "reason": "operator-verified-retry" }`.
   - Never manually delete `DEBIT` ledger entries or force terminal state regressions in SQL; let the independent oracle (`src/recovery/oracle.js`) audit after remediation.

## 2. Replicated Stack Bring-Up & Graceful Shutdown
```powershell
docker compose up -d --build
# Verify both replicas healthy behind Nginx:
curl http://127.0.0.1:18080/api/ready
```
- `SIGTERM` drains active requests, stops accepting new `POST` mutations (`/api/ready` returns `503`), halts claiming new recovery operations, drains in-flight workers within `SHUTDOWN_DEADLINE_MS`, and closes PG pools cleanly.

## 3. PostgreSQL Backup & Restore Runbook
1. **Create a logical backup:**
   ```bash
   docker exec saga-runtime-postgres-1 pg_dump -U saga saga_runtime > saga_backup.sql
   ```
2. **Restore into an isolated verification database:**
   ```bash
   docker exec -i saga-runtime-postgres-1 psql -v ON_ERROR_STOP=1 -U saga -d saga_restore < saga_backup.sql
   ```
3. **Verify schema version and boot recovery worker:**
   - Run `verifySchemaVersion` (expects migrations `[1, 2, 3]` applied cleanly).
   - Start a replica or `RecoveryWorker` against `saga_restore` to drain any pre-backup `EXTERNAL_UNKNOWN` / `COMPENSATING` operations.
   - Run `verifyGlobalDatabaseInvariants` to confirm zero orphaned operations or split ledger pairs.
4. **Critical External-Provider Warning (Production PSP Limitation):**
   - In local simulation, `provider_sim.*` lives inside PostgreSQL so `pg_dump` snapshots both application and simulated provider tables consistently at one point in time.
   - In production with external third-party PSPs (Stripe/Adyen/banks), restoring an older application database backup **does NOT revert real external charges or refunds settled after the backup timestamp**. Operators must treat post-restore discrepancies by reconciling forward against external PSP APIs/settlement reports and webhook logs rather than re-running stale authorizations blindly.
