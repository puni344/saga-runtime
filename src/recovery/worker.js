const crypto = require('crypto');

class RecoveryWorker {
  constructor(opts = {}) {
    this.workerId = opts.workerId || `worker_${process.pid}_${crypto.randomBytes(3).toString('hex')}`;
    this.coordinator = opts.coordinator;
    this.store = opts.store || opts.coordinator?.store;
    this.rail = opts.rail || opts.store?.rail;
    this.telemetry = opts.telemetry || null;

    this.intervalMs = Number(opts.intervalMs ?? 500);
    this.batchSize = Number(opts.batchSize ?? 10);
    this.concurrency = Math.max(1, Number(opts.concurrency ?? 3));
    this.leaseMs = Number(opts.leaseMs ?? 5000);
    this.baseBackoffMs = Number(opts.baseBackoffMs ?? 150);
    this.maxBackoffMs = Number(opts.maxBackoffMs ?? 5000);
    this.jitterFraction = Number(opts.jitterFraction ?? 0.2);

    this._timer = null;
    this._running = false;
    this._stopping = false;
    this._inFlight = new Set();
    this._now = typeof opts.nowFn === 'function' ? opts.nowFn : Date.now;
    this._rng = typeof opts.rngFn === 'function' ? opts.rngFn : Math.random;
    // Optional deterministic hook for tests (runs after claim, before provider or before finalize)
    this.onBeforeProviderCall = opts.onBeforeProviderCall || null;
    this.onBeforeFinalize = opts.onBeforeFinalize || null;
  }

  _computeBackoffMs(attemptCount) {
    const exp = Math.min(this.maxBackoffMs, this.baseBackoffMs * Math.pow(2, Math.max(0, attemptCount - 1)));
    const jitter = exp * this.jitterFraction * this._rng();
    return Math.round(exp + jitter);
  }

  start() {
    if (this._running || this._stopping) return;
    this._running = true;
    const scheduleNext = () => {
      if (!this._running || this._stopping) return;
      this._timer = setTimeout(async () => {
        try {
          await this.runOnce();
        } catch (err) {
          if (this.telemetry) {
            this.telemetry.inc('db_errors_total');
            this.telemetry.log('error', 'recovery_tick_failed', { workerId: this.workerId, error: err.message });
          }
        } finally {
          scheduleNext();
        }
      }, this.intervalMs);
      if (this._timer.unref) this._timer.unref();
    };
    scheduleNext();
  }

  async stop(deadlineMs = 3000) {
    this._stopping = true;
    this._running = false;
    if (this._timer) {
      clearTimeout(this._timer);
      this._timer = null;
    }
    if (this._inFlight.size === 0) return { drained: true };
    const timeoutPromise = new Promise(resolve => setTimeout(() => resolve({ drained: false }), deadlineMs));
    const drainPromise = Promise.allSettled([...this._inFlight]).then(() => ({ drained: true }));
    return Promise.race([drainPromise, timeoutPromise]);
  }

  async runOnce() {
    if (this._stopping) return { claimed: 0, processed: 0 };
    if (this.telemetry) {
      try {
        this.telemetry.recoveryBacklog = await this.coordinator.getBacklogCount();
      } catch {}
    }

    const batch = await this.coordinator.claimRecoveryBatch({
      workerId: this.workerId,
      batchSize: this.batchSize,
      leaseMs: this.leaseMs
    });
    if (batch.length === 0) return { claimed: 0, processed: 0 };

    let idx = 0;
    const workers = Array.from({ length: Math.min(this.concurrency, batch.length) }, async () => {
      while (!this._stopping && idx < batch.length) {
        const op = batch[idx++];
        const p = this._processOperation(op);
        this._inFlight.add(p);
        try {
          await p;
        } finally {
          this._inFlight.delete(p);
        }
      }
    });
    await Promise.all(workers);
    return { claimed: batch.length, processed: batch.length };
  }

  async _processOperation(op) {
    const startedAt = this._now();
    if (this.telemetry) this.telemetry.inc('recovery_attempts_total');

    try {
      const saga = await this.store.load(op.sagaId);
      if (!saga) {
        await this.coordinator.scheduleRetryOrEscalate({
          operationId: op.operationId,
          fencingToken: op.fencingToken,
          leaseOwner: this.workerId,
          nextStatus: 'FAILED',
          errorMessage: 'SAGA_NOT_FOUND'
        });
        return { outcome: 'saga_missing' };
      }

      if (op.operationType !== 'REFUND' && saga.review && (saga.review.status === 'PENDING' || saga.review.status === 'DENIED')) {
        // Check if provider already committed a charge BEFORE denying cleanly so charges never strand.
        let externalStatus = null;
        try {
          const st = await this.rail.getPaymentStatusAsync(op.providerPaymentId || saga.paymentId, op.idempotencyKey);
          externalStatus = st?.status || null;
        } catch {}
        if (saga.review.status === 'DENIED' && externalStatus === 'SUCCEEDED' && typeof this.coordinator.finalizePostCommitDenial === 'function') {
          await this.coordinator.finalizePostCommitDenial({
            operationId: op.operationId,
            fencingToken: op.fencingToken,
            leaseOwner: this.workerId,
            sagaId: op.sagaId
          });
          return { outcome: 'post_commit_denial_compensated' };
        }
        await this.coordinator.scheduleRetryOrEscalate({
          operationId: op.operationId,
          fencingToken: op.fencingToken,
          leaseOwner: this.workerId,
          nextStatus: saga.review.status === 'DENIED' ? 'FAILED' : 'MANUAL_REVIEW',
          errorMessage: `REVIEW_${saga.review.status}`
        });
        return { outcome: 'review_blocked' };
      }

      if (typeof this.onBeforeProviderCall === 'function') {
        await this.onBeforeProviderCall(op, saga);
      }

      if (op.operationType === 'REFUND') {
        return await this._recoverRefund(op, saga, startedAt);
      }
      return await this._recoverPayment(op, saga, startedAt);
    } catch (err) {
      if (err.staleLease) {
        if (this.telemetry) this.telemetry.byCategory.recovery.stale_fence++;
        return { outcome: 'stale_lease' };
      }
      await this.coordinator.scheduleRetryOrEscalate({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner: this.workerId,
        nextStatus: 'EXTERNAL_UNKNOWN',
        errorMessage: err.message,
        backoffMs: this._computeBackoffMs(op.attemptCount)
      }).catch(() => {});
      if (this.telemetry) {
        this.telemetry.byCategory.recovery.rescheduled++;
        this.telemetry.log('warn', 'recovery_operation_error', {
          sagaId: op.sagaId, operationId: op.operationId, error: err.message
        });
      }
      return { outcome: 'rescheduled', error: err.message };
    }
  }

  async _recoverPayment(op, saga, startedAt) {
    // Always query authoritative provider status by paymentId or idempotencyKey FIRST.
    let statusRes = await this.rail.getPaymentStatusAsync(op.providerPaymentId || saga.paymentId, op.idempotencyKey);

    // If no charge exists on provider yet and operation was previously authorized
    // (or interrupted before submit committed externally), submit idempotently now.
    if (statusRes.status === 'UNKNOWN' && !statusRes.paymentId && ['CREATED', 'AUTHORIZED', 'PROCESSING'].includes(saga.state)) {
      const orderId = saga.orderId || (await this.rail.createOrderAsync(saga.amount)).orderId;
      if (this.telemetry) this.telemetry.inc('provider_submissions_total');
      statusRes = await this.rail.submitPaymentAsync(orderId, saga.amount, op.idempotencyKey);
      if (statusRes.duplicate && this.telemetry) this.telemetry.inc('provider_deduplications_total');
    }

    if (typeof this.onBeforeFinalize === 'function') {
      await this.onBeforeFinalize(op, saga, statusRes);
    }

    if (statusRes.status === 'SUCCEEDED') {
      await this.coordinator.finalizeWithFence({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner: this.workerId,
        sagaId: op.sagaId,
        expectedVersion: saga._expectedVersion,
        finalOpStatus: 'SUCCEEDED',
        providerPaymentId: statusRes.paymentId,
        mutateEngine: (e) => {
          if (!e.paymentId && statusRes.paymentId) {
            e.paymentId = statusRes.paymentId;
            e.external.paymentId = statusRes.paymentId;
          }
          if (e.compensationCount > 0 && e.ledger.entries.some(x => x.kind === 'DEBIT')) {
            e.external.status = 'SUCCEEDED';
            e._transition('COMPENSATING', 'recovered payment SUCCEEDED while compensation pending');
            return;
          }
          e.external.status = 'SUCCEEDED';
          e._log('RECOVERY_PAYMENT_CONFIRMED', { operationId: op.operationId, paymentId: e.paymentId });
          e.commitLedger();
        }
      });
      if (this.telemetry) {
        this.telemetry.byCategory.recovery.completed++;
        this.telemetry.byCategory.reconciliation.succeeded++;
        this.telemetry.recordRecoveryLatency(Math.max(0, this._now() - startedAt));
      }
      return { outcome: 'succeeded', paymentId: statusRes.paymentId };
    }

    if (statusRes.status === 'REFUNDED') {
      await this.coordinator.finalizeWithFence({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner: this.workerId,
        sagaId: op.sagaId,
        expectedVersion: saga._expectedVersion,
        finalOpStatus: 'SUCCEEDED',
        providerPaymentId: statusRes.paymentId,
        mutateEngine: (e) => {
          if (!e.paymentId && statusRes.paymentId) e.paymentId = statusRes.paymentId;
          e._applyReconcileResult({ status: 'REFUNDED', paymentId: statusRes.paymentId });
        }
      });
      if (this.telemetry) {
        this.telemetry.byCategory.recovery.completed++;
        this.telemetry.byCategory.reconciliation.refunded++;
        this.telemetry.recordRecoveryLatency(Math.max(0, this._now() - startedAt));
      }
      return { outcome: 'refunded' };
    }

    if (statusRes.status === 'FAILED' || statusRes.status === 'REJECTED') {
      await this.coordinator.finalizeWithFence({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner: this.workerId,
        sagaId: op.sagaId,
        expectedVersion: saga._expectedVersion,
        finalOpStatus: 'FAILED',
        providerPaymentId: statusRes.paymentId || null,
        mutateEngine: (e) => {
          if (!e.paymentId && statusRes.paymentId) {
            e.paymentId = statusRes.paymentId;
            e.external.paymentId = statusRes.paymentId;
          }
          e.external.status = statusRes.status;
          e._transition('FAILED', 'recovered external failure');
        }
      });
      if (this.telemetry) {
        this.telemetry.byCategory.recovery.completed++;
        this.telemetry.byCategory.reconciliation.failed++;
        this.telemetry.recordRecoveryLatency(Math.max(0, this._now() - startedAt));
      }
      return { outcome: 'failed' };
    }

    const res = await this.coordinator.scheduleRetryOrEscalate({
      operationId: op.operationId,
      fencingToken: op.fencingToken,
      leaseOwner: this.workerId,
      nextStatus: 'EXTERNAL_UNKNOWN',
      providerPaymentId: statusRes.paymentId || null,
      errorMessage: 'EXTERNAL_STATUS_UNKNOWN',
      backoffMs: this._computeBackoffMs(op.attemptCount)
    });
    if (this.telemetry) {
      if (res.exhausted) this.telemetry.byCategory.recovery.manual_review++;
      else this.telemetry.byCategory.recovery.rescheduled++;
      this.telemetry.byCategory.reconciliation.unknown++;
    }
    return { outcome: res.exhausted ? 'manual_review' : 'unknown_rescheduled' };
  }

  async _recoverRefund(op, saga, startedAt) {
    const paymentId = op.providerPaymentId || saga.paymentId;
    const baseKey = saga.idempotencyKey;
    let refStatus = await this.rail.getRefundStatusAsync(paymentId, baseKey);

    if (refStatus.status === 'NOT_REFUNDED' || refStatus.status === 'FAILED') {
      refStatus = await this.rail.refundPaymentAsync(paymentId, saga.amount, baseKey);
    }

    if (typeof this.onBeforeFinalize === 'function') {
      await this.onBeforeFinalize(op, saga, refStatus);
    }

    if (refStatus.status === 'REFUNDED' || refStatus.status === 'ALREADY_REFUNDED') {
      await this.coordinator.finalizeWithFence({
        operationId: op.operationId,
        fencingToken: op.fencingToken,
        leaseOwner: this.workerId,
        sagaId: op.sagaId,
        expectedVersion: saga._expectedVersion,
        finalOpStatus: 'SUCCEEDED',
        providerPaymentId: paymentId,
        providerRefundId: refStatus.refundId || null,
        mutateEngine: (e) => {
          if (!e.ledger.entries.some(x => x.kind === 'REFUND')) {
            e._finishCompensation({ status: 'REFUNDED' });
          }
        }
      });
      if (this.telemetry) {
        this.telemetry.byCategory.recovery.completed++;
        this.telemetry.byCategory.reconciliation.refunded++;
        this.telemetry.recordRecoveryLatency(Math.max(0, this._now() - startedAt));
      }
      return { outcome: 'refunded', refundId: refStatus.refundId };
    }

    const sched = await this.coordinator.scheduleRetryOrEscalate({
      operationId: op.operationId,
      fencingToken: op.fencingToken,
      leaseOwner: this.workerId,
      nextStatus: 'EXTERNAL_UNKNOWN',
      providerPaymentId: paymentId,
      errorMessage: `REFUND_${refStatus.status}`,
      backoffMs: this._computeBackoffMs(op.attemptCount),
      sagaStateUpdate: {
        state: refStatus.status === 'UNKNOWN' ? 'EXTERNAL_UNKNOWN' : 'COMPENSATING',
        externalStatus: refStatus.status === 'UNKNOWN' ? 'UNKNOWN' : 'SUCCEEDED',
        timelineEntry: { event: 'REFUND_RECOVERY_DEFERRED', detail: { status: refStatus.status } }
      }
    });
    if (this.telemetry) {
      if (sched.exhausted) this.telemetry.byCategory.recovery.manual_review++;
      else this.telemetry.byCategory.recovery.rescheduled++;
    }
    return { outcome: sched.exhausted ? 'manual_review' : 'refund_rescheduled' };
  }
}

module.exports = { RecoveryWorker };
