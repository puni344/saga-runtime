const { Pool } = require('pg');
const { PERSISTENCE_ERRORS, createPersistenceError } = require('./contract');
const { mapPgError } = require('./pg-errors');
const { runMigrations, verifySchemaVersion } = require('./migrate');
const { SagaEngine } = require('../saga');
const { parseMoneyScaled, scaledToPgString, moneyEquals } = require('../money');
const { OperationCoordinator } = require('../recovery/operations');

function deepClone(value) {
  return value == null ? value : JSON.parse(JSON.stringify(value));
}

class PostgresStore {
  constructor(opts = {}, rail = null) {
    const cfg = typeof opts === 'string' ? { connectionString: opts } : (opts || {});
    this.isAsync = true;
    this.backend = 'postgres';
    this.rail = cfg.rail || rail || null;
    this.autoMigrate = cfg.autoMigrate !== false;
    this._migrationsDir = cfg.migrationsDir || undefined;
    this._locks = {};
    this._closed = false;
    this._initialized = false;
    this._beforeCommitHook = cfg._beforeCommitHook || null;
    this.telemetry = cfg.telemetry || null;

    if (!cfg.pool && !cfg.connectionString && !process.env.DATABASE_URL && !process.env.PGHOST) {
      throw createPersistenceError(
        PERSISTENCE_ERRORS.STORE_NOT_READY,
        'STORE_NOT_READY: PostgresStore requires DATABASE_URL or explicit connectionString/pool configuration'
      );
    }

    this._ownsPool = !cfg.pool;
    this.pool = cfg.pool || new Pool({
      connectionString: cfg.connectionString || process.env.DATABASE_URL,
      max: Number(cfg.max || process.env.PG_POOL_MAX || 10),
      connectionTimeoutMillis: Number(cfg.connectionTimeoutMillis || 5000),
      idleTimeoutMillis: Number(cfg.idleTimeoutMillis || 10000),
      statement_timeout: Number(cfg.statementTimeoutMs || 5000),
      idle_in_transaction_session_timeout: Number(cfg.idleInTxTimeoutMs || 10000)
    });
    if (this._ownsPool) {
      this.pool.on('error', (err) => {
        if (this.telemetry) {
          this.telemetry.inc('db_errors_total');
          this.telemetry.log('warn', 'pg_pool_idle_error', { error: err.message, code: err.code });
        }
      });
    }
  }

  _requireReady() {
    if (this._closed || !this.pool) {
      throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, 'STORE_NOT_READY: PostgresStore is closed');
    }
    if (!this._initialized) {
      throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, 'STORE_NOT_READY: PostgresStore.init() must complete before use');
    }
  }

  asAsync() { return this; }

  async init() {
    if (this._closed || !this.pool) {
      throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, 'STORE_NOT_READY: PostgresStore is closed');
    }
    try {
      await this.pool.query('SELECT 1');
      if (this.autoMigrate) {
        await runMigrations(this.pool, { migrationsDir: this._migrationsDir });
      }
      await verifySchemaVersion(this.pool, { migrationsDir: this._migrationsDir });
      this.operations = new OperationCoordinator({
        store: this,
        pool: this.pool,
        rail: this.rail,
        telemetry: this.telemetry
      });
      this._initialized = true;
    } catch (e) {
      throw mapPgError(e);
    }
  }

  async withLock(sagaId, fn) {
    if (this._locks[sagaId]) {
      throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
    }
    this._locks[sagaId] = true;
    try {
      return await fn();
    } finally {
      delete this._locks[sagaId];
    }
  }

  async _query(sql, params = []) {
    this._requireReady();
    try {
      return await this.pool.query(sql, params);
    } catch (e) {
      throw mapPgError(e);
    }
  }

  async begin(idempotencyKey, amount, scenario, metadata = {}) {
    this._requireReady();
    if (typeof idempotencyKey !== 'string' || idempotencyKey.trim().length === 0) {
      throw createPersistenceError(PERSISTENCE_ERRORS.IDEMPOTENCY_KEY_REQUIRED, 'IDEMPOTENCY_KEY_REQUIRED: idempotencyKey must be a non-empty string');
    }

    // Fast authoritative index lookup on idempotency_key before allocating a SagaEngine/snapshot.
    // Preserves PostgreSQL read-your-writes consistency without in-memory caching; concurrent first
    // writers fall through to atomic INSERT ... ON CONFLICT DO NOTHING below.
    try {
      const pre = await this.pool.query(
        'SELECT saga_id, payment_intent_id, amount_minor, state FROM sagas WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      if (pre.rows.length > 0) {
        const row = pre.rows[0];
        // Validate positive monetary format even on replay so invalid caller amounts still fail cleanly.
        let mismatch = false;
        try {
          mismatch = !moneyEquals(row.amount_minor, amount);
        } catch {
          mismatch = true;
        }
        return {
          duplicate: true,
          sagaId: row.saga_id,
          paymentIntentId: row.payment_intent_id || row.saga_id,
          state: row.state,
          conflict: mismatch ? 'AMOUNT_MISMATCH' : null
        };
      }
    } catch (e) {
      throw mapPgError(e);
    }

    const engine = new SagaEngine({
      store: this,
      amount,
      scenario,
      rail: this.rail,
      idempotencyKey,
      riskFlag: metadata.riskFlag,
      review: metadata.review,
      context: metadata.context,
      expectedVersion: 1
    });
    const snapshotObj = engine.toResult();

    try {
      const ins = await this.pool.query(
        `INSERT INTO sagas (
           saga_id, idempotency_key, payment_intent_id, amount_minor, state,
           provider_payment_id, snapshot, version, updated_at
         ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 1, NOW())
         ON CONFLICT (idempotency_key) DO NOTHING
         RETURNING saga_id, payment_intent_id, state`,
        [
          engine.sagaId,
          idempotencyKey,
          engine.paymentIntentId || engine.sagaId,
          scaledToPgString(parseMoneyScaled(engine.amount)),
          engine.state,
          engine.providerPaymentId || null,
          JSON.stringify(snapshotObj)
        ]
      );
      if (ins.rows.length > 0) {
        return {
          duplicate: false,
          sagaId: ins.rows[0].saga_id,
          paymentIntentId: ins.rows[0].payment_intent_id,
          state: ins.rows[0].state
        };
      }

      const existing = await this.pool.query(
        'SELECT saga_id, payment_intent_id, amount_minor, snapshot FROM sagas WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      if (existing.rows.length === 0) {
        throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS: idempotency race resolution failed');
      }
      const row = existing.rows[0];
      const data = typeof row.snapshot === 'string' ? JSON.parse(row.snapshot) : row.snapshot;
      return {
        duplicate: true,
        sagaId: row.saga_id,
        paymentIntentId: row.payment_intent_id || data.paymentIntentId || row.saga_id,
        state: data.state,
        conflict: !moneyEquals(row.amount_minor, amount) ? 'AMOUNT_MISMATCH' : null
      };
    } catch (e) {
      throw mapPgError(e);
    }
  }

  async _readSagaRow(sagaId) {
    this._requireReady();
    if (typeof sagaId !== 'string' || !sagaId) return null;
    const res = await this._query('SELECT saga_id, snapshot, version FROM sagas WHERE saga_id = $1', [sagaId]);
    if (res.rows.length === 0) return null;
    const row = res.rows[0];
    let parsed;
    try {
      parsed = typeof row.snapshot === 'string' ? JSON.parse(row.snapshot) : deepClone(row.snapshot);
      if (!parsed || typeof parsed !== 'object' || !parsed.sagaId) {
        throw new Error('missing sagaId in snapshot');
      }
    } catch (e) {
      throw createPersistenceError(
        PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT,
        `PERSISTED_STATE_CORRUPT: saga snapshot for ${sagaId} is invalid (${e.message})`
      );
    }
    return { sagaId: row.saga_id, snapshot: parsed, version: Number(row.version) };
  }

  async load(sagaId) {
    const row = await this._readSagaRow(sagaId);
    if (!row) return null;
    return new SagaEngine({
      data: deepClone(row.snapshot),
      store: this,
      rail: this.rail,
      expectedVersion: row.version
    });
  }

  async getVersionedSnapshot(sagaId) {
    const row = await this._readSagaRow(sagaId);
    if (!row) return null;
    return { sagaId: row.sagaId, snapshot: deepClone(row.snapshot), version: row.version };
  }

  async getSnapshot(sagaId) {
    const vs = await this.getVersionedSnapshot(sagaId);
    return vs ? vs.snapshot : null;
  }

  async getVersion(sagaId) {
    const vs = await this.getVersionedSnapshot(sagaId);
    return vs ? vs.version : null;
  }

  async save(saga, expectedVersionOverride) {
    this._requireReady();
    const sagaId = saga.sagaId;
    const expectedVersion = expectedVersionOverride !== undefined ? expectedVersionOverride : saga._expectedVersion;
    const snapshotObj = saga.toResult();
    const snapshotJson = JSON.stringify(snapshotObj);

    let client;
    try {
      client = await this.pool.connect();
    } catch (e) {
      throw mapPgError(e);
    }

    let nextVersion;
    let committed = false;
    try {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        const cur = await client.query('SELECT version FROM sagas WHERE saga_id = $1 FOR UPDATE', [sagaId]);
        if (cur.rows.length > 0) {
          const currentVersion = Number(cur.rows[0].version);
          if (expectedVersion == null || currentVersion !== Number(expectedVersion)) {
            await client.query('ROLLBACK');
            throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
          }
          nextVersion = currentVersion + 1;
          const upd = await client.query(
            `UPDATE sagas
                SET snapshot = $1::jsonb,
                    version = $2,
                    state = $3,
                    provider_payment_id = $4,
                    amount_minor = $5,
                    updated_at = NOW()
              WHERE saga_id = $6 AND version = $7`,
            [snapshotJson, nextVersion, saga.state, saga.providerPaymentId || null, scaledToPgString(parseMoneyScaled(saga.amount)), sagaId, currentVersion]
          );
          if (upd.rowCount !== 1) {
            await client.query('ROLLBACK');
            throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
          }
        } else {
          if (expectedVersion != null && Number(expectedVersion) !== 0) {
            await client.query('ROLLBACK');
            throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
          }
          nextVersion = 1;
          const ins = await client.query(
            `INSERT INTO sagas (
               saga_id, idempotency_key, payment_intent_id, amount_minor, state,
               provider_payment_id, snapshot, version, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 1, NOW())
             ON CONFLICT (saga_id) DO NOTHING`,
            [sagaId, saga.idempotencyKey || sagaId, saga.paymentIntentId || sagaId, scaledToPgString(parseMoneyScaled(saga.amount)), saga.state, saga.providerPaymentId || null, snapshotJson]
          );
          if (ins.rowCount !== 1) {
            await client.query('ROLLBACK');
            throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'CONCURRENT_ACCESS');
          }
        }

        if (this.rail && saga.paymentId) {
          const payment = this.rail.getPaymentRecord ? this.rail.getPaymentRecord(saga.paymentId) : null;
          if (payment) {
            await client.query(
              `INSERT INTO rail_payments (
                 payment_id, provider_payment_id, payment_attempt_id, order_id,
                 amount, status, idempotency_key, refunded, refund_id, created_at
               ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, COALESCE($10::timestamptz, NOW()))
               ON CONFLICT (payment_id) DO UPDATE SET
                 provider_payment_id = EXCLUDED.provider_payment_id,
                 payment_attempt_id = EXCLUDED.payment_attempt_id,
                 status = EXCLUDED.status,
                 refunded = EXCLUDED.refunded,
                 refund_id = EXCLUDED.refund_id`,
              [
                payment.paymentId,
                payment.providerPaymentId || payment.paymentId,
                payment.paymentAttemptId || null,
                payment.orderId || null,
                scaledToPgString(parseMoneyScaled(payment.amount)),
                payment.status,
                payment.idempotencyKey || null,
                Boolean(payment.refunded),
                payment.refundId || null,
                payment.createdAt || null
              ]
            );
          }
        }

        if (saga._pendingEvent) {
          const ev = saga._pendingEvent;
          await client.query(
            `INSERT INTO events (
               event_id, provider_payment_id, event_type, received_at, payload_hash, signature, applied_at
             ) VALUES ($1, $2, $3, COALESCE($4::timestamptz, NOW()), $5, $6, COALESCE($7::timestamptz, NOW()))
             ON CONFLICT (event_id) DO NOTHING`,
            [ev.eventId, ev.providerPaymentId || null, ev.eventType || 'payment', ev.receivedAt || null, ev.payloadHash || null, ev.signature || null, ev.appliedAt || null]
          );
        }

        if (typeof this._beforeCommitHook === 'function') {
          await this._beforeCommitHook(client, saga);
        }

        try {
          await client.query('COMMIT');
          committed = true;
        } catch (commitErr) {
          const mappedCommitErr = mapPgError(commitErr);
          mappedCommitErr.commitAmbiguous = true;
          throw mappedCommitErr;
        }
      } catch (e) {
        if (!committed) {
          try { await client.query('ROLLBACK'); } catch {}
        }
        throw e;
      }
    } catch (e) {
      throw mapPgError(e);
    } finally {
      client.release();
    }

    saga._expectedVersion = nextVersion;
    if (saga._pendingEvent) delete saga._pendingEvent;
    return { version: nextVersion };
  }

  async delete(sagaId) {
    this._requireReady();
    let client;
    try {
      client = await this.pool.connect();
    } catch (e) {
      throw mapPgError(e);
    }
    try {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      let deleted = false;
      try {
        const cur = await client.query('SELECT snapshot FROM sagas WHERE saga_id = $1 FOR UPDATE', [sagaId]);
        let paymentId = null;
        if (cur.rows.length > 0) {
          try {
            const snap = typeof cur.rows[0].snapshot === 'string' ? JSON.parse(cur.rows[0].snapshot) : cur.rows[0].snapshot;
            paymentId = snap?.paymentId || null;
          } catch {}
        }
        const del = await client.query('DELETE FROM sagas WHERE saga_id = $1', [sagaId]);
        deleted = del.rowCount > 0;
        if (paymentId) {
          await client.query('DELETE FROM rail_payments WHERE payment_id = $1', [paymentId]);
        }
        await client.query('COMMIT');
        return { deleted };
      } catch (e) {
        try { await client.query('ROLLBACK'); } catch {}
        throw e;
      }
    } catch (e) {
      throw mapPgError(e);
    } finally {
      client.release();
    }
  }

  async list() {
    const res = await this._query('SELECT saga_id FROM sagas ORDER BY created_at ASC, saga_id ASC');
    return res.rows.map(r => r.saga_id);
  }

  async hasEvent(eventId) {
    const res = await this._query('SELECT 1 FROM events WHERE event_id = $1', [eventId]);
    return res.rows.length > 0;
  }

  async recordEvent(event) {
    const res = await this._query(
      `INSERT INTO events (
         event_id, provider_payment_id, event_type, received_at, payload_hash, signature, applied_at
       ) VALUES ($1, $2, $3, COALESCE($4::timestamptz, NOW()), $5, $6, $7::timestamptz)
       ON CONFLICT (event_id) DO NOTHING`,
      [
        event.eventId,
        event.providerPaymentId || null,
        event.eventType || 'payment',
        event.receivedAt || null,
        event.payloadHash || null,
        event.signature || null,
        event.appliedAt || null
      ]
    );
    return { inserted: res.rowCount > 0 };
  }

  async listEvents() {
    const res = await this._query(
      'SELECT event_id, provider_payment_id, event_type, received_at, signature, applied_at FROM events ORDER BY received_at ASC'
    );
    return res.rows.map(r => ({
      event_id: r.event_id,
      provider_payment_id: r.provider_payment_id,
      event_type: r.event_type,
      received_at: r.received_at instanceof Date ? r.received_at.toISOString() : r.received_at,
      signature: r.signature,
      applied_at: r.applied_at instanceof Date ? r.applied_at.toISOString() : r.applied_at
    }));
  }

  async findSagaByProviderPaymentId(providerPaymentId) {
    if (!providerPaymentId) return null;
    // Fast path: uses partial B-tree index idx_sagas_provider_payment_id (O(log N) Index Scan).
    const fast = await this._query(
      'SELECT saga_id FROM sagas WHERE provider_payment_id = $1 LIMIT 1',
      [providerPaymentId]
    );
    if (fast.rows.length > 0) return fast.rows[0].saga_id;
    // Legacy fallback for rows written before relational provider_payment_id backfill.
    const fallback = await this._query(
      `SELECT saga_id FROM sagas
        WHERE snapshot->>'paymentId' = $1
           OR snapshot->>'providerPaymentId' = $1
        LIMIT 1`,
      [providerPaymentId]
    );
    return fallback.rows[0]?.saga_id || null;
  }

  async healthCheck() {
    if (this._closed || !this.pool) return { ok: false, engine: 'postgres', error: 'STORE_CLOSED' };
    try {
      await this.pool.query('SELECT 1');
      if (!this._initialized) return { ok: false, engine: 'postgres', error: 'STORE_NOT_INITIALIZED' };
      return { ok: true, engine: 'postgres' };
    } catch (e) {
      return { ok: false, engine: 'postgres', error: e.message };
    }
  }

  async close() {
    if (!this._closed) {
      this._closed = true;
      if (this._ownsPool && this.pool) {
        await this.pool.end();
        this.pool = null;
      }
    }
  }
}

module.exports = { PostgresStore, mapPgError };
