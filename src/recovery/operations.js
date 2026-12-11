const crypto = require('crypto');
const { PERSISTENCE_ERRORS, createPersistenceError } = require('../persistence/contract');
const { mapPgError, withCheckedOutClient } = require('../persistence/pg-errors');
const { parseMoneyScaled, scaledToPgString } = require('../money');

function staleLeaseError(detail = 'CONCURRENT_ACCESS: stale worker lease or fencing token superseded') {
  const err = createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, detail);
  err.staleLease = true;
  return err;
}

function reviewGateError(status, detail) {
  const err = new Error(detail || `REVIEW_GATE_BLOCKS_OPERATION:${status}`);
  err.code = 'REVIEW_GATE_BLOCKED';
  err.reviewStatus = status;
  return err;
}

class OperationCoordinator {
  constructor(opts = {}) {
    this.store = opts.store;
    this.pool = opts.pool || opts.store?.pool;
    this.rail = opts.rail || opts.store?.rail;
    this.telemetry = opts.telemetry || null;
  }

  _opId() {
    return 'op_' + crypto.randomBytes(8).toString('hex');
  }

  // Authorize and atomically claim an operation inside a short PostgreSQL
  // transaction BEFORE performing any external provider network call.
  async authorizeAndClaim({
    sagaId,
    operationType,
    idempotencyKey,
    leaseOwner,
    leaseMs = 5000,
    maxAttempts = 5,
    authorizedBy = 'api'
  }) {
    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        const sagaRes = await client.query(
          'SELECT saga_id, idempotency_key, amount_minor, state, snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE',
          [sagaId]
        );
        if (sagaRes.rows.length === 0) {
          await client.query('ROLLBACK');
          return { notFound: true };
        }
        const sRow = sagaRes.rows[0];
        const snapshot = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : sRow.snapshot;
        const reviewStatus = snapshot.review?.status || null;
        if (operationType === 'PAYMENT_SUBMIT' && (reviewStatus === 'PENDING' || reviewStatus === 'DENIED')) {
          await client.query('ROLLBACK');
          throw reviewGateError(reviewStatus, `REVIEW_${reviewStatus}_BLOCKS_MONEY`);
        }

        const effectiveKey = idempotencyKey || (operationType === 'REFUND' ? `${sRow.idempotency_key}:refund` : sRow.idempotency_key);
        const opRes = await client.query(
          'SELECT * FROM payment_operations WHERE operation_type = $1 AND idempotency_key = $2 FOR UPDATE',
          [operationType, effectiveKey]
        );

        let opRow = opRes.rows[0] || null;
        if (opRow) {
          if (opRow.status === 'SUCCEEDED' || opRow.status === 'FAILED' || opRow.status === 'MANUAL_REVIEW') {
            await client.query('COMMIT');
            return {
              alreadySettled: true,
              operation: this._mapOp(opRow),
              snapshot,
              version: Number(sRow.version)
            };
          }
          // Reject concurrent execution on another active non-expired lease
          const leaseActive = opRow.lease_owner &&
            opRow.lease_owner !== leaseOwner &&
            opRow.lease_expires_at &&
            new Date(opRow.lease_expires_at).getTime() > Date.now();
          if (leaseActive) {
            await client.query('ROLLBACK');
            if (this.telemetry) this.telemetry.inc('version_conflicts_total');
            throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS: operation actively leased by another replica');
          }
          const nextFence = Math.max(Number(sRow.fencing_token || 0), Number(opRow.fencing_token || 0)) + 1;
          const upd = await client.query(
            `UPDATE payment_operations
                SET status = 'CLAIMED',
                    lease_owner = $1,
                    lease_expires_at = NOW() + ($2::text || ' milliseconds')::interval,
                    fencing_token = $3,
                    attempt_count = attempt_count + 1,
                    updated_at = NOW()
              WHERE operation_id = $4
              RETURNING *`,
            [leaseOwner, Math.max(50, Number(leaseMs)), nextFence, opRow.operation_id]
          );
          opRow = upd.rows[0];
        } else {
          const initialFence = Number(sRow.fencing_token || 0) + 1;
          const ins = await client.query(
            `INSERT INTO payment_operations (
               operation_id, saga_id, operation_type, idempotency_key, amount_decimal,
               provider_payment_id, status, attempt_count, max_attempts, fencing_token,
               lease_owner, lease_expires_at, authorized_by
             ) VALUES (
               $1, $2, $3, $4, $5, $6, 'CLAIMED', 1, $7, $8, $9,
               NOW() + ($10::text || ' milliseconds')::interval, $11
             )
             RETURNING *`,
            [
              this._opId(),
              sagaId,
              operationType,
              effectiveKey,
              scaledToPgString(parseMoneyScaled(sRow.amount_minor)),
              snapshot.paymentId || null,
              maxAttempts,
              initialFence,
              leaseOwner,
              Math.max(50, Number(leaseMs)),
              authorizedBy
            ]
          );
          opRow = ins.rows[0];
        }

        await client.query('COMMIT');
        return {
          alreadySettled: false,
          operation: this._mapOp(opRow),
          snapshot,
          version: Number(sRow.version)
        };
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    }, { telemetry: this.telemetry });
  }

  // Ensure a durable operation exists without claiming it (used for testing
  // recovery from AUTHORIZED/SUBMITTED/EXTERNAL_UNKNOWN checkpoints or escalation).
  async ensureOperation({
    sagaId,
    operationType,
    idempotencyKey,
    status = 'AUTHORIZED',
    providerPaymentId = null,
    providerRefundId = null,
    maxAttempts = 5,
    attemptCount = 0,
    nextRetryDelayMs = 0,
    authorizedBy = 'system'
  }) {
    const res = await this.pool.query(
      'SELECT amount_minor, idempotency_key, snapshot FROM sagas WHERE saga_id = $1',
      [sagaId]
    );
    if (res.rows.length === 0) return null;
    const row = res.rows[0];
    const snap = typeof row.snapshot === 'string' ? JSON.parse(row.snapshot) : row.snapshot;
    const effectiveKey = idempotencyKey || (operationType === 'REFUND' ? `${row.idempotency_key}:refund` : row.idempotency_key);
    const ins = await this.pool.query(
      `INSERT INTO payment_operations (
         operation_id, saga_id, operation_type, idempotency_key, amount_decimal,
         provider_payment_id, provider_refund_id, status, attempt_count, max_attempts,
         fencing_token, next_retry_at, authorized_by
       ) VALUES (
         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 0,
         NOW() + ($11::text || ' milliseconds')::interval, $12
       )
       ON CONFLICT (operation_type, idempotency_key) DO UPDATE SET
         status = CASE
           WHEN payment_operations.status IN ('SUCCEEDED', 'FAILED', 'MANUAL_REVIEW') THEN payment_operations.status
           ELSE EXCLUDED.status
         END,
         provider_payment_id = COALESCE(EXCLUDED.provider_payment_id, payment_operations.provider_payment_id),
         provider_refund_id = COALESCE(EXCLUDED.provider_refund_id, payment_operations.provider_refund_id),
         updated_at = NOW()
       RETURNING *`,
      [
        this._opId(), sagaId, operationType, effectiveKey,
        scaledToPgString(parseMoneyScaled(row.amount_minor)),
        providerPaymentId || snap.paymentId || null,
        providerRefundId || null,
        status, attemptCount, maxAttempts, Number(nextRetryDelayMs), authorizedBy
      ]
    );
    return this._mapOp(ins.rows[0]);
  }

  // Re-open an exhausted or failed refund operation explicitly for controlled retry/recovery.
  async authorizeRefundRetry({ sagaId, maxAttempts = 5, authorizedBy = 'operator' }) {
    const sagaRes = await this.pool.query('SELECT idempotency_key, amount_minor, snapshot FROM sagas WHERE saga_id = $1', [sagaId]);
    if (sagaRes.rows.length === 0) return null;
    const sRow = sagaRes.rows[0];
    const snap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : sRow.snapshot;
    const refundKey = `${sRow.idempotency_key}:refund`;
    const upd = await this.pool.query(
      `UPDATE payment_operations
          SET status = 'AUTHORIZED',
              max_attempts = GREATEST(max_attempts, attempt_count + $1),
              lease_owner = NULL,
              lease_expires_at = NULL,
              next_retry_at = NOW(),
              last_error = NULL,
              authorized_by = $2,
              updated_at = NOW()
        WHERE operation_type = 'REFUND' AND idempotency_key = $3
          AND status IN ('FAILED', 'MANUAL_REVIEW', 'EXTERNAL_UNKNOWN', 'AUTHORIZED')
        RETURNING *`,
      [maxAttempts, authorizedBy, refundKey]
    );
    if (upd.rows.length > 0) return this._mapOp(upd.rows[0]);
    return this.ensureOperation({
      sagaId,
      operationType: 'REFUND',
      idempotencyKey: refundKey,
      status: 'AUTHORIZED',
      providerPaymentId: snap.paymentId || null,
      maxAttempts,
      authorizedBy
    });
  }

  // Escalate any expired operations that have exhausted max_attempts to MANUAL_REVIEW,
  // then claim up to batchSize eligible recoverable operations with SKIP LOCKED.
  async claimRecoveryBatch({ workerId, batchSize = 10, leaseMs = 5000 }) {
    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        await client.query(
          `UPDATE payment_operations
              SET status = 'MANUAL_REVIEW',
                  lease_owner = NULL,
                  lease_expires_at = NULL,
                  last_error = COALESCE(last_error, 'MAX_ATTEMPTS_EXCEEDED'),
                  updated_at = NOW()
            WHERE status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')
              AND attempt_count >= max_attempts
              AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())`
        );

        const sel = await client.query(
          `SELECT po.operation_id
             FROM payment_operations po
             JOIN sagas s ON s.saga_id = po.saga_id
            WHERE po.status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')
              AND po.attempt_count < po.max_attempts
              AND po.next_retry_at <= NOW()
              AND (po.lease_expires_at IS NULL OR po.lease_expires_at <= NOW())
              AND (po.operation_type = 'REFUND' OR COALESCE(s.snapshot->'review'->>'status', 'NONE') NOT IN ('PENDING', 'DENIED'))
            ORDER BY po.next_retry_at ASC, po.created_at ASC
            FOR UPDATE OF po SKIP LOCKED
            LIMIT $1`,
          [Math.max(1, Number(batchSize))]
        );

        if (sel.rows.length === 0) {
          await client.query('COMMIT');
          return [];
        }
        const ids = sel.rows.map(r => r.operation_id);
        const claimed = await client.query(
          `UPDATE payment_operations
              SET status = 'CLAIMED',
                  lease_owner = $1,
                  lease_expires_at = NOW() + ($2::text || ' milliseconds')::interval,
                  fencing_token = GREATEST(
                    payment_operations.fencing_token,
                    (SELECT fencing_token FROM sagas WHERE sagas.saga_id = payment_operations.saga_id)
                  ) + 1,
                  attempt_count = attempt_count + 1,
                  updated_at = NOW()
            WHERE operation_id = ANY($3::text[])
            RETURNING *`,
          [workerId, Math.max(50, Number(leaseMs)), ids]
        );
        await client.query('COMMIT');
        return claimed.rows.map(r => this._mapOp(r));
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    }, { telemetry: this.telemetry });
  }

  // Finalize an operation AND update sagas/rail_payments/events atomically,
  // refusing stale fencing tokens or version conflicts cleanly.
  async finalizeWithFence({
    operationId,
    fencingToken,
    leaseOwner,
    sagaId,
    expectedVersion,
    mutateEngine,
    finalOpStatus,
    providerPaymentId = null,
    providerRefundId = null,
    event = null
  }) {
    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      let commitAttempted = false;
      try {
        // Canonical lock order across ALL coordinator transactions:
        // 1) sagas FOR UPDATE, 2) payment_operations FOR UPDATE.
        // Preserving this global order prevents AB-BA deadlocks (40P01) under concurrent storms.
        let targetSagaId = sagaId;
        if (!targetSagaId) {
          const idRes = await client.query('SELECT saga_id FROM payment_operations WHERE operation_id = $1', [operationId]);
          if (idRes.rows.length === 0) {
            await client.query('ROLLBACK');
            throw staleLeaseError('STALE_LEASE: operation not found');
          }
          targetSagaId = idRes.rows[0].saga_id;
        }

        const sagaRes = await client.query('SELECT idempotency_key, snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE', [targetSagaId]);
        if (sagaRes.rows.length === 0) {
          await client.query('ROLLBACK');
          throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'Saga missing during finalization');
        }

        const opRes = await client.query('SELECT * FROM payment_operations WHERE operation_id = $1 FOR UPDATE', [operationId]);
        if (opRes.rows.length === 0) {
          await client.query('ROLLBACK');
          throw staleLeaseError('STALE_LEASE: operation not found');
        }
        const op = opRes.rows[0];
        if (Number(op.fencing_token) !== Number(fencingToken) || op.lease_owner !== leaseOwner) {
          await client.query('ROLLBACK');
          if (this.telemetry) this.telemetry.inc('stale_lease_rejections_total');
          throw staleLeaseError(`STALE_LEASE: expected fence=${fencingToken}/owner=${leaseOwner}, actual fence=${op.fencing_token}/owner=${op.lease_owner}`);
        }

        const sRow = sagaRes.rows[0];
        const currentVersion = Number(sRow.version);
        if (expectedVersion != null && currentVersion !== Number(expectedVersion)) {
          await client.query('ROLLBACK');
          if (this.telemetry) this.telemetry.inc('version_conflicts_total');
          throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
        }
        if (Number(sRow.fencing_token) > Number(fencingToken)) {
          await client.query('ROLLBACK');
          if (this.telemetry) this.telemetry.inc('stale_lease_rejections_total');
          throw staleLeaseError('STALE_LEASE: saga holds newer fencing token');
        }

        const rawSnap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : JSON.parse(JSON.stringify(sRow.snapshot));
        const { SagaEngine } = require('../saga');
        const engine = new SagaEngine({ data: rawSnap, store: this.store, rail: this.rail, expectedVersion: currentVersion });
        await mutateEngine(engine);

        let effectiveFinalOpStatus = finalOpStatus;
        let enqueuePostCommitDenialRefund = false;
        if (op.operation_type !== 'REFUND' && engine.review && engine.review.status === 'DENIED') {
          let provPay = null;
          try {
            const pRes = await client.query(
              'SELECT status, payment_id, provider_payment_id FROM provider_sim.payments WHERE idempotency_key = $1',
              [sRow.idempotency_key]
            );
            provPay = pRes.rows[0] || null;
          } catch {}
          if (!provPay || provPay.status !== 'SUCCEEDED') {
            await client.query('ROLLBACK');
            throw reviewGateError('DENIED', 'REVIEW_DENIED_BLOCKS_FINALIZATION');
          }
          // Provider ALREADY committed charge before DENIED took effect: NEVER strand charge.
          // Record the ledger debit truthfully, move saga to COMPENSATING, and atomically enqueue REFUND.
          if (!engine.paymentId) engine.paymentId = provPay.payment_id;
          engine.external.status = 'SUCCEEDED';
          engine.external.paymentId = provPay.provider_payment_id || provPay.payment_id;
          engine.commitLedger();
          engine.compensationCount = Math.max(1, Number(engine.compensationCount || 0));
          engine._transition('COMPENSATING', 'post-commit human review denial triggers automatic compensation');
          engine._log('REVIEW_DENIED_POST_COMMIT_AUTO_COMPENSATE', { paymentId: engine.paymentId, operationId });
          effectiveFinalOpStatus = 'SUCCEEDED';
          enqueuePostCommitDenialRefund = true;
        }

        const nextVersion = currentVersion + 1;
        const nextSnap = engine.toResult();
        await client.query(
          `UPDATE sagas
              SET snapshot = $1::jsonb,
                  version = $2,
                  state = $3,
                  provider_payment_id = $4,
                  amount_minor = $5,
                  fencing_token = GREATEST(fencing_token, $6),
                  updated_at = NOW()
            WHERE saga_id = $7 AND version = $8`,
          [
            JSON.stringify(nextSnap),
            nextVersion,
            engine.state,
            engine.providerPaymentId || providerPaymentId || null,
            scaledToPgString(parseMoneyScaled(engine.amount)),
            Number(fencingToken),
            targetSagaId,
            currentVersion
          ]
        );

        await client.query(
          `UPDATE payment_operations
              SET status = $1,
                  provider_payment_id = COALESCE($2, provider_payment_id),
                  provider_refund_id = COALESCE($3, provider_refund_id),
                  lease_owner = NULL,
                  lease_expires_at = NULL,
                  last_error = NULL,
                  updated_at = NOW()
            WHERE operation_id = $4 AND fencing_token = $5`,
          [effectiveFinalOpStatus, providerPaymentId || engine.providerPaymentId || null, providerRefundId || null, operationId, Number(fencingToken)]
        );

        if (enqueuePostCommitDenialRefund) {
          await client.query(
            `INSERT INTO payment_operations (
               operation_id, saga_id, operation_type, idempotency_key, amount_decimal,
               provider_payment_id, status, attempt_count, max_attempts, fencing_token,
               next_retry_at, authorized_by
             ) VALUES (
               $1, $2, 'REFUND', $3, $4, $5, 'AUTHORIZED', 0, 5, $6, NOW(), 'policy:post_commit_denial'
             )
             ON CONFLICT (operation_type, idempotency_key) DO NOTHING`,
            [
              this._opId(),
              targetSagaId,
              `${sRow.idempotency_key}:refund`,
              scaledToPgString(parseMoneyScaled(engine.amount)),
              engine.paymentId || provPay?.payment_id || null,
              Number(fencingToken)
            ]
          );
        }

        if (this.rail && engine.paymentId) {
          const rec = this.rail.getPaymentRecordAsync
            ? await this.rail.getPaymentRecordAsync(engine.paymentId)
            : (this.rail.getPaymentRecord ? this.rail.getPaymentRecord(engine.paymentId) : null);
          if (rec) {
            await client.query(
              `INSERT INTO rail_payments (
                 payment_id, provider_payment_id, payment_attempt_id, order_id,
                 amount, status, idempotency_key, refunded, refund_id, created_at
               ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, COALESCE($10::timestamptz, NOW()))
               ON CONFLICT (payment_id) DO UPDATE SET
                 status = EXCLUDED.status, refunded = EXCLUDED.refunded, refund_id = EXCLUDED.refund_id`,
              [
                rec.paymentId, rec.providerPaymentId || rec.paymentId, rec.paymentAttemptId || null,
                rec.orderId || null, scaledToPgString(parseMoneyScaled(rec.amount)), rec.status,
                rec.idempotencyKey || null, Boolean(rec.refunded), rec.refundId || null, rec.createdAt || null
              ]
            );
          }
        }

        if (event) {
          await client.query(
            `INSERT INTO events (event_id, provider_payment_id, event_type, received_at, payload_hash, signature, applied_at)
             VALUES ($1, $2, $3, COALESCE($4::timestamptz, NOW()), $5, $6, NOW())
             ON CONFLICT (event_id) DO NOTHING`,
            [event.eventId, event.providerPaymentId || null, event.eventType || 'payment', event.receivedAt || null, event.payloadHash || null, event.signature || null]
          );
        }

        commitAttempted = true;
        try {
          await client.query('COMMIT');
        } catch (commitErr) {
          const mapped = mapPgError(commitErr);
          mapped.commitAmbiguous = true;
          throw mapped;
        }
        return { snapshot: nextSnap, version: nextVersion };
      } catch (e) {
        if (!commitAttempted) {
          try { await client.query('ROLLBACK'); } catch {}
        }
        throw e;
      }
    }, { telemetry: this.telemetry });
  }

  async scheduleRetryOrEscalate({
    operationId,
    fencingToken,
    leaseOwner,
    nextStatus = 'EXTERNAL_UNKNOWN',
    errorMessage = null,
    backoffMs = 200,
    providerPaymentId = null,
    providerRefundId = null,
    sagaStateUpdate = null
  }) {
    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        // Canonical lock order: sagas FOR UPDATE before payment_operations FOR UPDATE.
        const idRes = await client.query('SELECT saga_id FROM payment_operations WHERE operation_id = $1', [operationId]);
        if (idRes.rows.length === 0) {
          await client.query('ROLLBACK');
          return { staleLease: true };
        }
        const targetSagaId = idRes.rows[0].saga_id;
        const sRes = (sagaStateUpdate && targetSagaId)
          ? await client.query('SELECT snapshot, version FROM sagas WHERE saga_id = $1 FOR UPDATE', [targetSagaId])
          : null;

        const opRes = await client.query('SELECT * FROM payment_operations WHERE operation_id = $1 FOR UPDATE', [operationId]);
        if (opRes.rows.length === 0) {
          await client.query('ROLLBACK');
          return { staleLease: true };
        }
        const op = opRes.rows[0];
        if (Number(op.fencing_token) !== Number(fencingToken) || op.lease_owner !== leaseOwner) {
          await client.query('ROLLBACK');
          if (this.telemetry) this.telemetry.inc('stale_lease_rejections_total');
          return { staleLease: true };
        }
        const exhausted = Number(op.attempt_count) >= Number(op.max_attempts);
        const effectiveStatus = exhausted ? 'MANUAL_REVIEW' : nextStatus;

        await client.query(
          `UPDATE payment_operations
              SET status = $1,
                  provider_payment_id = COALESCE($2, provider_payment_id),
                  provider_refund_id = COALESCE($3, provider_refund_id),
                  lease_owner = NULL,
                  lease_expires_at = NULL,
                  next_retry_at = NOW() + ($4::text || ' milliseconds')::interval,
                  last_error = $5,
                  updated_at = NOW()
            WHERE operation_id = $6 AND fencing_token = $7`,
          [effectiveStatus, providerPaymentId, providerRefundId, exhausted ? 0 : Math.max(0, Number(backoffMs)), errorMessage, operationId, Number(fencingToken)]
        );

        if (sRes && sRes.rows.length > 0) {
          const snap = typeof sRes.rows[0].snapshot === 'string' ? JSON.parse(sRes.rows[0].snapshot) : JSON.parse(JSON.stringify(sRes.rows[0].snapshot));
          if (sagaStateUpdate.state && (sagaStateUpdate.allowFromSucceeded ? snap.state !== 'REFUNDED' : !['SUCCEEDED', 'REFUNDED'].includes(snap.state))) {
            snap.state = sagaStateUpdate.state;
          }
          if (sagaStateUpdate.externalStatus) snap.external.status = sagaStateUpdate.externalStatus;
          if (providerPaymentId && !snap.paymentId) {
            snap.paymentId = providerPaymentId;
            snap.providerPaymentId = providerPaymentId;
            snap.external.paymentId = providerPaymentId;
          }
          if (sagaStateUpdate.compensationCount != null) snap.compensationCount = sagaStateUpdate.compensationCount;
          if (sagaStateUpdate.timelineEntry) {
            snap.timeline = snap.timeline || [];
            snap.timeline.push({ t: new Date().toISOString(), state: snap.state, ...sagaStateUpdate.timelineEntry });
          }
          await client.query(
            `UPDATE sagas
                SET snapshot = $1::jsonb,
                    state = $2,
                    provider_payment_id = COALESCE($3, provider_payment_id),
                    version = version + 1,
                    fencing_token = GREATEST(fencing_token, $4),
                    updated_at = NOW()
              WHERE saga_id = $5`,
            [JSON.stringify(snap), snap.state, providerPaymentId, Number(fencingToken), targetSagaId]
          );
        }

        await client.query('COMMIT');
        return { staleLease: false, status: effectiveStatus, exhausted };
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    }, { telemetry: this.telemetry });
  }

  async cancelOperationsForReviewDenial(sagaId) {
    await this.pool.query(
      `UPDATE payment_operations
          SET status = 'FAILED',
              lease_owner = NULL,
              lease_expires_at = NULL,
              fencing_token = fencing_token + 1,
              last_error = 'REVIEW_DENIED',
              updated_at = NOW()
        WHERE saga_id = $1 AND operation_type <> 'REFUND' AND status NOT IN ('SUCCEEDED', 'FAILED', 'MANUAL_REVIEW')`,
      [sagaId]
    );
  }

  async finalizePostCommitDenial({ operationId, fencingToken, leaseOwner, sagaId }) {
    return this.finalizeWithFence({
      operationId,
      fencingToken,
      leaseOwner,
      sagaId,
      finalOpStatus: 'SUCCEEDED',
      mutateEngine: () => {}
    });
  }

  // Atomic human review resolution enforcing canonical lock ordering (sagas -> payment_operations).
  // Denial is permitted BEFORE irreversible external submission begins; once an active claim or
  // settled provider charge exists, denial is rejected (CONCURRENT_ACCESS) so external debits
  // cannot be silenced — settled charges must be compensated via /api/compensate.
  async resolveReviewTransaction(sagaId, reviewAction, verifier = 'verifier:v1') {
    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        const sRes = await client.query(
          'SELECT saga_id, idempotency_key, state, snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE',
          [sagaId]
        );
        if (sRes.rows.length === 0) {
          await client.query('ROLLBACK');
          return null;
        }
        const sRow = sRes.rows[0];
        const opsRes = await client.query(
          'SELECT * FROM payment_operations WHERE saga_id = $1 FOR UPDATE',
          [sagaId]
        );
        let provPay = null;
        try {
          const pRes = await client.query(
            'SELECT status, payment_id FROM provider_sim.payments WHERE idempotency_key = $1',
            [sRow.idempotency_key]
          );
          provPay = pRes.rows[0] || null;
        } catch {}

        const rawSnap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : JSON.parse(JSON.stringify(sRow.snapshot));
        const { SagaEngine } = require('../saga');
        const engine = new SagaEngine({ data: rawSnap, store: this.store, rail: this.rail, expectedVersion: Number(sRow.version) });

        if (reviewAction === 'deny') {
          const hasActiveSubmitLease = opsRes.rows.some(op =>
            op.operation_type === 'PAYMENT_SUBMIT' &&
            op.status === 'CLAIMED' &&
            op.lease_owner &&
            op.lease_expires_at &&
            new Date(op.lease_expires_at).getTime() > Date.now()
          );
          const hasExternalCharge = Boolean(provPay && provPay.status === 'SUCCEEDED');
          const pastAuthorization = ['PROCESSING', 'EXTERNAL_UNKNOWN', 'RECONCILING', 'SUCCEEDED', 'COMPENSATING', 'REFUNDED'].includes(sRow.state);
          if (hasActiveSubmitLease || hasExternalCharge || pastAuthorization) {
            await client.query('ROLLBACK');
            throw createPersistenceError(
              PERSISTENCE_ERRORS.CONCURRENT_ACCESS,
              'CONCURRENT_ACCESS: REVIEW_CANNOT_DENY_AFTER_SUBMISSION'
            );
          }
        }

        const result = engine._applyResolveReview(reviewAction, verifier);
        if (result.applied) {
          const nextVersion = Number(sRow.version) + 1;
          await client.query(
            `UPDATE sagas
                SET snapshot = $1::jsonb,
                    version = $2,
                    state = $3,
                    updated_at = NOW()
              WHERE saga_id = $4 AND version = $5`,
            [JSON.stringify(engine.toResult()), nextVersion, engine.state, sagaId, Number(sRow.version)]
          );
          if (reviewAction === 'deny') {
            await client.query(
              `UPDATE payment_operations
                  SET status = 'FAILED',
                      lease_owner = NULL,
                      lease_expires_at = NULL,
                      fencing_token = fencing_token + 1,
                      last_error = 'REVIEW_DENIED',
                      updated_at = NOW()
                WHERE saga_id = $1 AND operation_type <> 'REFUND' AND status NOT IN ('SUCCEEDED', 'FAILED', 'MANUAL_REVIEW')`,
              [sagaId]
            );
          }
        }
        await client.query('COMMIT');
        return { ...result, saga: engine.toResult() };
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    }, { telemetry: this.telemetry });
  }

  async recordWebhookEventAtomic({ eventId, providerPaymentId, eventType, receivedAt, payloadHash, signature }) {
    const ins = await this.pool.query(
      `INSERT INTO events (event_id, provider_payment_id, event_type, received_at, payload_hash, signature)
       VALUES ($1, $2, $3, COALESCE($4::timestamptz, NOW()), $5, $6)
       ON CONFLICT (event_id) DO NOTHING
       RETURNING event_id`,
      [eventId, providerPaymentId || null, eventType || 'payment', receivedAt || null, payloadHash || null, signature || null]
    );
    if (ins.rows.length > 0) {
      return { duplicate: false, conflict: false };
    }
    const existing = await this.pool.query('SELECT payload_hash FROM events WHERE event_id = $1', [eventId]);
    const prevHash = existing.rows[0]?.payload_hash || null;
    const conflict = Boolean(prevHash && payloadHash && prevHash !== payloadHash);
    return { duplicate: true, conflict };
  }

  async getOperation(operationId) {
    const res = await this.pool.query('SELECT * FROM payment_operations WHERE operation_id = $1', [operationId]);
    return res.rows[0] ? this._mapOp(res.rows[0]) : null;
  }

  async listOperationsBySaga(sagaId) {
    const res = await this.pool.query('SELECT * FROM payment_operations WHERE saga_id = $1 ORDER BY created_at ASC', [sagaId]);
    return res.rows.map(r => this._mapOp(r));
  }

  async getBacklogCount() {
    const res = await this.pool.query(
      `SELECT COUNT(*) AS n
         FROM payment_operations po
         JOIN sagas s ON s.saga_id = po.saga_id
        WHERE po.status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')
          AND po.attempt_count < po.max_attempts
          AND (po.operation_type = 'REFUND' OR COALESCE(s.snapshot->'review'->>'status', 'NONE') NOT IN ('PENDING', 'DENIED'))`
    );
    return Number(res.rows[0]?.n || 0);
  }

  async executeHttpAttempt(sagaId, leaseOwner) {
    const { SagaEngine } = require('../saga');
    const pre = await this.store.load(sagaId);
    if (!pre) return null;
    if (pre.review && (pre.review.status === 'PENDING' || pre.review.status === 'DENIED')) {
      pre._log(pre.review.status === 'PENDING' ? 'REVIEW_PENDING_BLOCKS_MONEY' : 'REVIEW_DENIED_BLOCKS_MONEY', { requirements: pre.review.requirements || [] });
      return pre.toResult();
    }
    if (['EXTERNAL_UNKNOWN', 'RECONCILING'].includes(pre.state)) {
      return this.executeHttpReconcile(sagaId, leaseOwner);
    }
    if (pre.state === 'SUCCEEDED' && pre.scenario === 'refund_after_ledger' && pre.compensationCount === 0) {
      return this.executeHttpCompensate(sagaId, 'downstream failure after money movement', leaseOwner);
    }
    if (['SUCCEEDED', 'FAILED', 'REFUNDED'].includes(pre.state)) {
      if (this.telemetry) this.telemetry.inc('idempotent_replays_total');
      return pre.toResult();
    }

    const claim = await this.authorizeAndClaim({
      sagaId,
      operationType: 'PAYMENT_SUBMIT',
      idempotencyKey: pre.idempotencyKey,
      leaseOwner,
      leaseMs: 5000,
      authorizedBy: 'api:attempt'
    });
    if (claim.notFound) return null;
    if (claim.alreadySettled) {
      const latest = await this.store.load(sagaId);
      return latest ? latest.toResult() : claim.snapshot;
    }

    const op = claim.operation;
    const snap = claim.snapshot;
    if (snap.state === 'CREATED' && snap.faultPoint === 'before_submit' && !snap.faultSimulated) {
      const fin = await this.finalizeWithFence({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner,
        sagaId,
        expectedVersion: claim.version,
        finalOpStatus: 'AUTHORIZED',
        mutateEngine: async (e) => {
          await e.createPaymentAsync();
          e.faultSimulated = true;
          e._log('FAULT_BEFORE_SUBMIT_SIMULATED', { point: e.faultPoint });
        }
      });
      return fin.snapshot;
    }

    const orderId = snap.orderId || (await this.rail.createOrderAsync(snap.amount)).orderId;
    const failMode = this._failModeFor(snap.scenario, snap.faultPoint);
    if (this.telemetry) this.telemetry.inc('provider_submissions_total');
    const submitRes = await this.rail.submitPaymentAsync(
      orderId,
      snap.amount,
      op.idempotencyKey,
      failMode !== 'none' ? { failMode } : {}
    );
    if (submitRes.duplicate && this.telemetry) this.telemetry.inc('provider_deduplications_total');

    if (process.env.SAGA_DEBUG_PHASES === '1') {
      process.stdout.write(`PHASE:AFTER_PROVIDER_COMMIT:${sagaId}:${op.operationId}\n`);
      if (process.env.SAGA_HOLD_AFTER_PROVIDER_MS) {
        await new Promise(r => setTimeout(r, Number(process.env.SAGA_HOLD_AFTER_PROVIDER_MS)));
      }
    }

    if (snap.faultPoint === 'after_ack_before_local_commit' && !snap.faultSimulated && submitRes.status === 'SUCCEEDED') {
      const sched = await this.scheduleRetryOrEscalate({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner,
        nextStatus: 'EXTERNAL_UNKNOWN',
        providerPaymentId: submitRes.paymentId,
        errorMessage: 'FAULT_AFTER_ACK_BEFORE_COMMIT',
        backoffMs: 250,
        sagaStateUpdate: {
          state: 'PROCESSING',
          externalStatus: 'SUCCEEDED',
          timelineEntry: { event: 'FAULT_AFTER_ACK_BEFORE_COMMIT_SIMULATED', detail: { point: snap.faultPoint } }
        }
      });
      if (sched.staleLease) throw staleLeaseError();
      const reloaded = await this.store.load(sagaId);
      return reloaded.toResult();
    }

    if (submitRes.status === 'UNKNOWN') {
      const sched = await this.scheduleRetryOrEscalate({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner,
        nextStatus: 'EXTERNAL_UNKNOWN',
        providerPaymentId: submitRes.paymentId,
        errorMessage: 'PROVIDER_RESPONSE_UNKNOWN',
        backoffMs: 300,
        sagaStateUpdate: {
          state: 'EXTERNAL_UNKNOWN',
          externalStatus: 'UNKNOWN',
          timelineEntry: { event: 'STATE_TRANSITION', detail: { to: 'EXTERNAL_UNKNOWN', why: 'response lost; external state unknown' } }
        }
      });
      if (sched.staleLease) throw staleLeaseError();
      const reloaded = await this.store.load(sagaId);
      return reloaded.toResult();
    }

    const fin = await this.finalizeWithFence({
      operationId: op.operationId,
      fencingToken: op.fencingToken,
      leaseOwner,
      sagaId,
      expectedVersion: claim.version,
      finalOpStatus: submitRes.status === 'SUCCEEDED' ? 'SUCCEEDED' : 'FAILED',
      providerPaymentId: submitRes.paymentId || null,
      mutateEngine: (e) => {
        if (!e.orderId) {
          e.orderId = orderId;
          e.external.status = 'CREATED';
          e._transition('AUTHORIZED', 'order created on rail');
        }
        e._transition('PROCESSING', 'submit external payment');
        e._recordSubmitOutcome(submitRes);
        if (e.state === 'PROCESSING' && e.external.status === 'SUCCEEDED') {
          e.commitLedger();
        }
      }
    });
    return fin.snapshot;
  }

  async executeHttpReconcile(sagaId, leaseOwner) {
    const engine = await this.store.load(sagaId);
    if (!engine) return null;
    if (!['EXTERNAL_UNKNOWN', 'RECONCILING'].includes(engine.state) && !(engine.state === 'COMPENSATING' && engine.compensationCount > 0)) {
      return engine.toResult();
    }
    const statusRes = (engine.compensationCount > 0 && typeof this.rail.getRefundStatusAsync === 'function')
      ? await this.rail.getPaymentStatusAsync(engine.paymentId, engine.idempotencyKey)
      : await this.rail.getPaymentStatusAsync(engine.paymentId, engine.idempotencyKey);

    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        const sRes = await client.query('SELECT snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE', [sagaId]);
        if (sRes.rows.length === 0) { await client.query('ROLLBACK'); return null; }
        const curVersion = Number(sRes.rows[0].version);
        const curSagaFence = Number(sRes.rows[0].fencing_token || 0);
        const snap = typeof sRes.rows[0].snapshot === 'string' ? JSON.parse(sRes.rows[0].snapshot) : JSON.parse(JSON.stringify(sRes.rows[0].snapshot));
        const { SagaEngine } = require('../saga');
        const e = new SagaEngine({ data: snap, store: this.store, rail: this.rail, expectedVersion: curVersion });
        const prep = e._prepareReconcile();
        if (!prep) {
          await client.query('COMMIT');
          return e.toResult();
        }
        e._applyReconcileResult(statusRes);
        const nextVersion = curVersion + 1;
        const nextSnap = e.toResult();
        const nextFence = await this._closeOpenOpsMonotonicFence(client, sagaId, curSagaFence, e.state);
        await client.query(
          `UPDATE sagas
              SET snapshot = $1::jsonb, version = $2, state = $3,
                  provider_payment_id = COALESCE($4, provider_payment_id),
                  fencing_token = $5, updated_at = NOW()
            WHERE saga_id = $6 AND version = $7`,
          [JSON.stringify(nextSnap), nextVersion, e.state, e.providerPaymentId || null, nextFence, sagaId, curVersion]
        );
        await client.query('COMMIT');
        return nextSnap;
      } catch (err) {
        try { await client.query('ROLLBACK'); } catch {}
        throw err;
      }
    }, { telemetry: this.telemetry });
  }

  async executeHttpCompensate(sagaId, reason, leaseOwner, { retryExisting = false, _reconciled = false } = {}) {
    let pre = await this.store.load(sagaId);
    if (!pre) return null;
    if (!retryExisting && pre.compensationCount > 0) {
      pre._log('COMPENSATE_DUPLICATE_BLOCKED', { reason: 'already compensated', compensationCount: pre.compensationCount });
      await this.store.save(pre, pre._expectedVersion);
      return pre.toResult();
    }
    // Never mark an EXTERNAL_UNKNOWN / RECONCILING / PROCESSING saga FAILED via
    // compensate before reconciling provider truth: a charge may already exist externally.
    if (['EXTERNAL_UNKNOWN', 'RECONCILING', 'PROCESSING'].includes(pre.state)) {
      if (!_reconciled) {
        await this.executeHttpReconcile(sagaId, leaseOwner);
        pre = await this.store.load(sagaId);
        if (!pre) return null;
      }
      if (['EXTERNAL_UNKNOWN', 'RECONCILING', 'PROCESSING'].includes(pre.state)) {
        return pre.toResult();
      }
    }
    const debitEntries = pre.ledger.entries.filter(e => e.kind === 'DEBIT');
    if (debitEntries.length !== 1 || (!['SUCCEEDED', 'COMPENSATING', 'EXTERNAL_UNKNOWN'].includes(pre.external.status) && !['SUCCEEDED', 'COMPENSATING'].includes(pre.state))) {
      const txRes = await withCheckedOutClient(this.pool, async (client) => {
        await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
        try {
          const sRes = await client.query(
            'SELECT saga_id, snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE',
            [sagaId]
          );
          if (sRes.rows.length === 0) {
            await client.query('ROLLBACK');
            return { notFound: true };
          }
          const opsRes = await client.query(
            'SELECT operation_id, operation_type, status, lease_owner, lease_expires_at FROM payment_operations WHERE saga_id = $1 FOR UPDATE',
            [sagaId]
          );
          const activeSubmitLease = opsRes.rows.some(o =>
            o.operation_type === 'PAYMENT_SUBMIT' &&
            o.status === 'CLAIMED' &&
            o.lease_owner &&
            o.lease_expires_at &&
            new Date(o.lease_expires_at).getTime() > Date.now()
          );
          if (activeSubmitLease) {
            await client.query('ROLLBACK');
            throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
          }
          const sRow = sRes.rows[0];
          const curVer = Number(sRow.version);
          const curSagaFence = Number(sRow.fencing_token || 0);
          const rawSnap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : JSON.parse(JSON.stringify(sRow.snapshot));
          const { SagaEngine } = require('../saga');
          const e = new SagaEngine({ data: rawSnap, store: this.store, rail: this.rail, expectedVersion: curVer });
          if (['EXTERNAL_UNKNOWN', 'RECONCILING', 'PROCESSING', 'SUCCEEDED', 'COMPENSATING'].includes(e.state)) {
            await client.query('ROLLBACK');
            return { retryOuter: true };
          }
          if (e.state === 'REFUNDED') {
            await client.query('COMMIT');
            return { snapshot: e.toResult() };
          }
          // Safe pre-settlement cancellation/failure path (no external debit; closes open ops atomically).
          e._runCompensation(reason);
          const nextSnap = e.toResult();
          const nextFence = await this._closeOpenOpsMonotonicFence(client, sagaId, curSagaFence, e.state);
          await client.query(
            `UPDATE sagas
                SET snapshot = $1::jsonb, version = $2, state = $3, fencing_token = $4, updated_at = NOW()
              WHERE saga_id = $5 AND version = $6`,
            [JSON.stringify(nextSnap), curVer + 1, e.state, nextFence, sagaId, curVer]
          );
          await client.query('COMMIT');
          return { snapshot: nextSnap };
        } catch (err) {
          try { await client.query('ROLLBACK'); } catch {}
          throw err;
        }
      }, { telemetry: this.telemetry });
      if (txRes.notFound) return null;
      if (txRes.retryOuter) {
        return this.executeHttpCompensate(sagaId, reason, leaseOwner, { retryExisting, _reconciled: true });
      }
      return txRes.snapshot;
    }

    if (retryExisting) {
      await this.authorizeRefundRetry({ sagaId, authorizedBy: 'api:compensate_retry' });
    }
    const claim = await this.authorizeAndClaim({
      sagaId,
      operationType: 'REFUND',
      idempotencyKey: `${pre.idempotencyKey}:refund`,
      leaseOwner,
      leaseMs: 5000,
      authorizedBy: retryExisting ? 'api:compensate_retry' : 'api:compensate'
    });
    if (claim.notFound) return null;
    if (claim.alreadySettled) {
      const latest = await this.store.load(sagaId);
      return latest ? latest.toResult() : claim.snapshot;
    }

    const op = claim.operation;
    let refundRes = await this.rail.getRefundStatusAsync(pre.paymentId, pre.idempotencyKey);
    if (refundRes.status === 'NOT_REFUNDED' || refundRes.status === 'FAILED') {
      refundRes = await this.rail.refundPaymentAsync(pre.paymentId, pre.amount, pre.idempotencyKey);
    }

    if (refundRes.status === 'REFUNDED' || refundRes.status === 'ALREADY_REFUNDED') {
      const fin = await this.finalizeWithFence({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner,
        sagaId,
        expectedVersion: claim.version,
        finalOpStatus: 'SUCCEEDED',
        providerPaymentId: pre.paymentId,
        providerRefundId: refundRes.refundId || null,
        mutateEngine: (e) => {
          if (e.compensationCount === 0) e.compensationCount = 1;
          if (!e.ledger.entries.some(x => x.kind === 'REFUND')) {
            e._finishCompensation({ status: 'REFUNDED' });
          }
        }
      });
      return fin.snapshot;
    }

    const isUnknown = refundRes.status === 'UNKNOWN';
    await this.scheduleRetryOrEscalate({
      operationId: op.operationId,
      fencingToken: op.fencingToken,
      leaseOwner,
      nextStatus: 'EXTERNAL_UNKNOWN',
      providerPaymentId: pre.paymentId,
      errorMessage: `REFUND_${refundRes.status}`,
      backoffMs: 250,
      sagaStateUpdate: {
        state: isUnknown ? 'EXTERNAL_UNKNOWN' : 'COMPENSATING',
        allowFromSucceeded: true,
        externalStatus: isUnknown ? 'UNKNOWN' : 'SUCCEEDED',
        compensationCount: Math.max(1, pre.compensationCount),
        timelineEntry: { event: isUnknown ? 'STATE_TRANSITION' : 'REFUND_DEFERRED', detail: { status: refundRes.status } }
      }
    });
    const latest = await this.store.load(sagaId);
    return latest.toResult();
  }

  async applyWebhookTransaction({ eventId, payload, payloadHash, signature }) {
    const dupCheck = await this.recordWebhookEventAtomic({
      eventId,
      providerPaymentId: payload.providerPaymentId,
      eventType: payload.type || payload.eventType || 'payment',
      receivedAt: payload.receivedAt || null,
      payloadHash,
      signature
    });
    if (dupCheck.duplicate) {
      if (dupCheck.conflict) {
        return { conflict: true, statusCode: 409, error: 'EVENT_PAYLOAD_CONFLICT', eventId };
      }
      return { duplicate: true, applied: false, reason: 'DUPLICATE_EVENT', eventId };
    }

    const sagaId = await this.store.findSagaByProviderPaymentId(payload.providerPaymentId);
    if (!sagaId) {
      return { applied: false, reason: 'UNKNOWN_PAYMENT', eventId, sagaId: null };
    }

    const engineCheck = await this.store.load(sagaId);
    if (!engineCheck) {
      return { applied: false, reason: 'UNKNOWN_PAYMENT', eventId, sagaId: null };
    }

    const amountMismatch = payload.amount != null && String(payload.amount) !== String(engineCheck.amount) &&
      (() => { try { return parseMoneyScaled(payload.amount) !== parseMoneyScaled(engineCheck.amount); } catch { return true; } })();

    const applying = !amountMismatch &&
      ['EXTERNAL_UNKNOWN', 'RECONCILING', 'COMPENSATING'].includes(engineCheck.state) &&
      ['SUCCEEDED', 'FAILED', 'REFUNDED'].includes(payload.status);

    if (applying && this.rail && typeof this.rail.setPaymentStatusAsync === 'function') {
      await this.rail.setPaymentStatusAsync(payload.providerPaymentId, payload.status);
    }

    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        const sRes = await client.query('SELECT snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE', [sagaId]);
        const curVer = Number(sRes.rows[0].version);
        const curSagaFence = Number(sRes.rows[0].fencing_token || 0);
        const rawSnap = typeof sRes.rows[0].snapshot === 'string' ? JSON.parse(sRes.rows[0].snapshot) : JSON.parse(JSON.stringify(sRes.rows[0].snapshot));
        const { SagaEngine } = require('../saga');
        const e = new SagaEngine({ data: rawSnap, store: this.store, rail: this.rail, expectedVersion: curVer });

        if (amountMismatch) {
          await client.query('COMMIT');
          return { applied: false, reason: 'AMOUNT_MISMATCH', state: e.state, providerPaymentId: e.providerPaymentId, eventId, sagaId };
        }

        const canApply = ['EXTERNAL_UNKNOWN', 'RECONCILING', 'COMPENSATING'].includes(e.state) &&
          ['SUCCEEDED', 'FAILED', 'REFUNDED'].includes(payload.status);
        let outcome;
        if (canApply) {
          e._log('WEBHOOK_PAYMENT_FACT', { eventId, providerPaymentId: payload.providerPaymentId, status: payload.status });
          e._applyReconcileResult({ status: payload.status, paymentId: e.paymentId });
          const nextSnap = e.toResult();
          const nextFence = await this._closeOpenOpsMonotonicFence(client, sagaId, curSagaFence, e.state);
          await client.query(
            `UPDATE sagas
                SET snapshot = $1::jsonb, version = $2, state = $3, fencing_token = $4, updated_at = NOW()
              WHERE saga_id = $5 AND version = $6`,
            [JSON.stringify(nextSnap), curVer + 1, e.state, nextFence, sagaId, curVer]
          );
          await client.query('UPDATE events SET applied_at = NOW() WHERE event_id = $1', [eventId]);
          outcome = e._eventResponse(true, { eventId });
        } else {
          outcome = e._eventResponse(false, { eventId });
        }
        await client.query('COMMIT');
        return { ...outcome, sagaId };
      } catch (err) {
        try { await client.query('ROLLBACK'); } catch {}
        throw err;
      }
    }, { telemetry: this.telemetry });
  }

  // Locks open operations after sagas FOR UPDATE and advances fencing_token
  // monolithically so sagas.fencing_token >= max(op.fencing_token) always holds.
  async _closeOpenOpsMonotonicFence(client, sagaId, curSagaFence, nextState) {
    const opsRes = await client.query(
      'SELECT operation_id, fencing_token, status FROM payment_operations WHERE saga_id = $1 FOR UPDATE',
      [sagaId]
    );
    let maxOpFence = 0;
    for (const r of opsRes.rows) {
      maxOpFence = Math.max(maxOpFence, Number(r.fencing_token || 0));
    }
    const nextFence = Math.max(curSagaFence, maxOpFence) + 1;
    if (['SUCCEEDED', 'FAILED', 'REFUNDED'].includes(nextState)) {
      const opStatus = nextState === 'FAILED' ? 'FAILED' : 'SUCCEEDED';
      await client.query(
        `UPDATE payment_operations
            SET status = $1, lease_owner = NULL, lease_expires_at = NULL,
                fencing_token = $2, updated_at = NOW()
          WHERE saga_id = $3 AND status NOT IN ('SUCCEEDED', 'FAILED', 'MANUAL_REVIEW')`,
        [opStatus, nextFence, sagaId]
      );
    }
    return nextFence;
  }

  _failModeFor(scenario, faultPoint) {
    if (faultPoint === 'after_submit_before_ack' || faultPoint === 'during_reconciliation') return 'timeout_after_submit';
    switch (scenario) {
      case 'crash_after_success': return 'crash_after_success';
      case 'timeout_after_submit': return 'timeout_after_submit';
      case 'crash_during_reconciliation': return 'timeout_after_submit';
      case 'external_failure': return 'external_failure';
      case 'duplicate_retry': return 'timeout_after_submit';
      default: return 'none';
    }
  }

  _mapOp(row) {
    return {
      operationId: row.operation_id,
      sagaId: row.saga_id,
      operationType: row.operation_type,
      idempotencyKey: row.idempotency_key,
      amount: Number(row.amount_decimal),
      providerPaymentId: row.provider_payment_id || null,
      providerRefundId: row.provider_refund_id || null,
      status: row.status,
      attemptCount: Number(row.attempt_count),
      maxAttempts: Number(row.max_attempts),
      fencingToken: Number(row.fencing_token),
      leaseOwner: row.lease_owner || null,
      leaseExpiresAt: row.lease_expires_at ? new Date(row.lease_expires_at).toISOString() : null,
      nextRetryAt: row.next_retry_at ? new Date(row.next_retry_at).toISOString() : null,
      lastError: row.last_error || null,
      authorizedBy: row.authorized_by
    };
  }
}

module.exports = { OperationCoordinator, staleLeaseError, reviewGateError };
