const crypto = require('crypto');
const { Pool } = require('pg');
const { RAIL_KIND, paymentAttemptId } = require('./payment');
const { parseMoneyScaled, scaledToPgString, scaledToNumber } = require('./money');
const { withCheckedOutClient } = require('./persistence/pg-errors');

// Independently durable simulated payment provider backed by provider_sim.*
// Uses its own connection pool and transaction boundaries outside the caller's
// application saga transaction so provider charges and refunds survive local
// saga transaction rollbacks, version conflicts, and application crashes.
class PostgresProviderRail {
  constructor(opts = {}) {
    this.kind = RAIL_KIND;
    this.isDurableProvider = true;
    this._failMode = opts.failMode || 'none';
    this._refundFailMode = opts.refundFailMode || 'none';
    this._connectionString = opts.connectionString || process.env.DATABASE_URL || null;
    this._ownsPool = !opts.pool;
    this.pool = opts.pool || new Pool({
      connectionString: this._connectionString,
      max: Number(opts.poolMax || 5),
      connectionTimeoutMillis: Number(opts.connectionTimeoutMillis || 5000),
      idleTimeoutMillis: Number(opts.idleTimeoutMillis || 10000),
      statement_timeout: Number(opts.statementTimeoutMs || 5000)
    });
    if (this._ownsPool) {
      // Prevent idle socket termination during PostgreSQL restarts from crashing the process.
      this.pool.on('error', () => {});
    }
    // Local read-through cache for synchronous inspection helpers only;
    // authoritative provider state always lives in provider_sim.payments.
    this._payments = {};
    // Optional failure injection hooks invoked around durable external commits.
    this.onBeforeExternalCommit = opts.onBeforeExternalCommit || null;
    this.onAfterExternalCommit = opts.onAfterExternalCommit || null;
  }

  _orderId() { return 'order_' + crypto.randomBytes(8).toString('hex'); }
  _paymentId() { return 'pay_' + crypto.randomBytes(8).toString('hex'); }

  createOrder(amount) {
    return { orderId: this._orderId(), amount, status: 'CREATED', createdAt: new Date().toISOString() };
  }

  async createOrderAsync(amount) {
    return this.createOrder(amount);
  }

  submitPayment() {
    throw new Error('DURABLE_PROVIDER_REQUIRES_ASYNC: use submitPaymentAsync() with PostgresProviderRail');
  }

  getPaymentStatus() {
    throw new Error('DURABLE_PROVIDER_REQUIRES_ASYNC: use getPaymentStatusAsync() with PostgresProviderRail');
  }

  refundPayment() {
    throw new Error('DURABLE_PROVIDER_REQUIRES_ASYNC: use refundPaymentAsync() with PostgresProviderRail');
  }

  _mapRow(row) {
    if (!row) return null;
    return {
      paymentId: row.payment_id,
      providerPaymentId: row.provider_payment_id,
      paymentAttemptId: row.payment_attempt_id,
      orderId: row.order_id,
      amount: Number(row.amount),
      status: row.status,
      idempotencyKey: row.idempotency_key,
      refunded: Boolean(row.refunded),
      refundId: row.refund_id || null,
      createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : String(row.created_at)
    };
  }

  async getPaymentByIdempotencyKeyAsync(idempotencyKey) {
    if (!idempotencyKey) return null;
    const res = await this.pool.query('SELECT * FROM provider_sim.payments WHERE idempotency_key = $1', [idempotencyKey]);
    const rec = this._mapRow(res.rows[0]);
    if (rec) this._payments[rec.paymentId] = rec;
    return rec;
  }

  async getPaymentRecordAsync(paymentId) {
    if (!paymentId) return null;
    const res = await this.pool.query('SELECT * FROM provider_sim.payments WHERE payment_id = $1', [paymentId]);
    const rec = this._mapRow(res.rows[0]);
    if (rec) this._payments[rec.paymentId] = rec;
    return rec;
  }

  getPaymentRecord(paymentId) {
    return this._payments[paymentId] || null;
  }

  async submitPaymentAsync(orderId, amount, idempotencyKey, opts = {}) {
    const failMode = opts.failMode ?? this._failMode;
    const scaledAmount = parseMoneyScaled(amount);
    const numAmount = scaledToNumber(scaledAmount);
    const pgAmount = scaledToPgString(scaledAmount);
    const pid = this._paymentId();
    const attempt = paymentAttemptId();
    let settledStatus;
    switch (failMode) {
      case 'crash_after_success': settledStatus = 'SUCCEEDED'; break;
      case 'timeout_after_submit': settledStatus = 'SUCCEEDED'; break;
      case 'external_failure': settledStatus = 'FAILED'; break;
      case 'response_lost_after_success': settledStatus = 'SUCCEEDED'; break;
      case 'response_lost_after_failure': settledStatus = 'FAILED'; break;
      default: settledStatus = 'SUCCEEDED';
    }

    if (typeof this.onBeforeExternalCommit === 'function') {
      await this.onBeforeExternalCommit({ phase: 'submit', orderId, amount: numAmount, idempotencyKey });
    }

    let record;
    let isDuplicate = false;
    await withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN');
      try {
        const ins = await client.query(
          `INSERT INTO provider_sim.payments
             (payment_id, provider_payment_id, payment_attempt_id, order_id, idempotency_key, amount, status)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           ON CONFLICT (idempotency_key) DO NOTHING
           RETURNING *`,
          [pid, pid, attempt, orderId, idempotencyKey, pgAmount, settledStatus]
        );
        if (ins.rows.length > 0) {
          record = this._mapRow(ins.rows[0]);
        } else {
          isDuplicate = true;
          const existing = await client.query('SELECT * FROM provider_sim.payments WHERE idempotency_key = $1', [idempotencyKey]);
          record = this._mapRow(existing.rows[0]);
        }
        await client.query('COMMIT');
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    }, { rawErrors: true });

    this._payments[record.paymentId] = record;

    if (typeof this.onAfterExternalCommit === 'function') {
      await this.onAfterExternalCommit({ phase: 'submit', record, duplicate: isDuplicate });
    }

    if (isDuplicate) {
      if (record.amount !== numAmount) {
        return { status: 'REJECTED', reason: 'AMOUNT_MISMATCH', providerPaymentId: record.paymentId, paymentId: record.paymentId };
      }
      return { status: record.status, providerPaymentId: record.paymentId, paymentId: record.paymentId, amount: record.amount, paymentAttemptId: record.paymentAttemptId, duplicate: true };
    }

    if (['crash_after_success', 'timeout_after_submit'].includes(failMode)) {
      return { status: 'UNKNOWN', providerPaymentId: record.paymentId, paymentId: record.paymentId, amount: record.amount, paymentAttemptId: record.paymentAttemptId };
    }
    return { status: record.status, providerPaymentId: record.paymentId, paymentId: record.paymentId, amount: record.amount, paymentAttemptId: record.paymentAttemptId };
  }

  async getPaymentStatusAsync(paymentId, idempotencyKey = null, opts = {}) {
    const failMode = opts.failMode ?? this._failMode;
    const rec = paymentId
      ? await this.getPaymentRecordAsync(paymentId)
      : await this.getPaymentByIdempotencyKeyAsync(idempotencyKey);
    if (!rec) return { status: 'UNKNOWN', paymentId: paymentId || null };
    if (['crash_after_success', 'timeout_after_submit', 'response_lost_after_success', 'response_lost_after_failure'].includes(failMode)) {
      return { status: 'UNKNOWN', paymentId: rec.paymentId };
    }
    return { status: rec.status, paymentId: rec.paymentId, providerPaymentId: rec.providerPaymentId, paymentAttemptId: rec.paymentAttemptId, amount: rec.amount };
  }

  async refundPaymentAsync(paymentId, amount, idempotencyKey) {
    if (this._refundFailMode === 'refund_unknown') return { status: 'UNKNOWN', paymentId };
    if (this._refundFailMode === 'refund_failure') return { status: 'FAILED', paymentId, reason: 'PROVIDER_ERROR' };

    if (typeof this.onBeforeExternalCommit === 'function') {
      await this.onBeforeExternalCommit({ phase: 'refund', paymentId, amount: Number(amount), idempotencyKey });
    }

    return withCheckedOutClient(this.pool, async (client) => {
      await client.query('BEGIN');
      try {
        const payRes = await client.query('SELECT * FROM provider_sim.payments WHERE payment_id = $1 FOR UPDATE', [paymentId]);
        if (payRes.rows.length === 0) {
          await client.query('ROLLBACK');
          return { status: 'NOT_FOUND', paymentId };
        }
        const p = this._mapRow(payRes.rows[0]);
        if (p.refunded) {
          await client.query('COMMIT');
          this._payments[paymentId] = p;
          return { status: 'ALREADY_REFUNDED', paymentId, refundId: p.refundId };
        }
        if (p.status !== 'SUCCEEDED') {
          await client.query('ROLLBACK');
          return { status: 'REJECTED', paymentId, reason: 'PAYMENT_NOT_SUCCEEDED' };
        }
        const refundKey = idempotencyKey ? `${idempotencyKey}:refund` : `ref:${paymentId}`;
        const refundId = 'ref_' + crypto.randomBytes(8).toString('hex');
        const refIns = await client.query(
          `INSERT INTO provider_sim.refunds (refund_id, payment_id, idempotency_key, amount, status)
           VALUES ($1, $2, $3, $4, 'REFUNDED')
           ON CONFLICT (idempotency_key) DO NOTHING
           RETURNING refund_id`,
          [refundId, paymentId, refundKey, scaledToPgString(parseMoneyScaled(amount))]
        );
        let effectiveRefundId = refIns.rows[0]?.refund_id;
        if (!effectiveRefundId) {
          const prevRef = await client.query('SELECT refund_id FROM provider_sim.refunds WHERE idempotency_key = $1', [refundKey]);
          effectiveRefundId = prevRef.rows[0]?.refund_id || refundId;
        }
        const upd = await client.query(
          `UPDATE provider_sim.payments
             SET refunded = TRUE, refund_id = $1, status = 'REFUNDED', updated_at = NOW()
           WHERE payment_id = $2
           RETURNING *`,
          [effectiveRefundId, paymentId]
        );
        const updated = this._mapRow(upd.rows[0]);
        await client.query('COMMIT');
        this._payments[paymentId] = updated;
        if (typeof this.onAfterExternalCommit === 'function') {
          await this.onAfterExternalCommit({ phase: 'refund', record: updated, refundId: effectiveRefundId });
        }
        return { status: 'REFUNDED', paymentId, refundId: effectiveRefundId, amount: Number(amount) };
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    }, { rawErrors: true });
  }

  async getRefundStatusAsync(paymentId, idempotencyKey = null) {
    const refundKey = idempotencyKey ? `${idempotencyKey}:refund` : (paymentId ? `ref:${paymentId}` : null);
    if (refundKey) {
      const refRes = await this.pool.query('SELECT * FROM provider_sim.refunds WHERE idempotency_key = $1', [refundKey]);
      if (refRes.rows.length > 0) {
        const r = refRes.rows[0];
        return { status: r.status, paymentId: r.payment_id, refundId: r.refund_id, amount: Number(r.amount) };
      }
    }
    if (paymentId) {
      const payRes = await this.pool.query('SELECT * FROM provider_sim.payments WHERE payment_id = $1', [paymentId]);
      if (payRes.rows.length > 0) {
        const p = payRes.rows[0];
        if (p.refunded || p.status === 'REFUNDED') {
          return { status: 'REFUNDED', paymentId: p.payment_id, refundId: p.refund_id || null, amount: Number(p.amount) };
        }
        return { status: p.status === 'SUCCEEDED' ? 'NOT_REFUNDED' : p.status, paymentId: p.payment_id, amount: Number(p.amount) };
      }
    }
    return { status: 'UNKNOWN', paymentId: paymentId || null };
  }

  async setPaymentStatusAsync(paymentId, status) {
    const res = await this.pool.query(
      `UPDATE provider_sim.payments SET status = $1, updated_at = NOW() WHERE payment_id = $2 RETURNING *`,
      [status, paymentId]
    );
    if (res.rows.length === 0) return false;
    this._payments[paymentId] = this._mapRow(res.rows[0]);
    return true;
  }

  setPaymentStatus(paymentId, status) {
    if (!this._payments[paymentId]) return false;
    this._payments[paymentId].status = status;
    return true;
  }

  getState() { return { _payments: this._payments, _failMode: this._failMode, _refundFailMode: this._refundFailMode }; }
  loadState(state) { Object.assign(this, state); }

  async close() {
    if (this._ownsPool && this.pool) {
      await this.pool.end();
      this.pool = null;
    }
  }
}

module.exports = { PostgresProviderRail };
