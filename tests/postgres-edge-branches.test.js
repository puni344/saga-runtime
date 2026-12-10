const test = require('node:test');
const assert = require('node:assert/strict');
const { PostgresStore, mapPgError } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { resolveBackendName, createPersistenceFromEnv } = require('../src/persistence/factory');
const { PERSISTENCE_ERRORS } = require('../src/persistence/contract');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const pgUrl = getTestDatabaseUrl();

test('pg-factory & error mapping: rejects invalid backend, missing postgres config, and maps PG error codes', async () => {
  assert.equal(resolveBackendName({}), 'sqlite');
  assert.equal(resolveBackendName({ STORE_BACKEND: 'POSTGRES' }), 'postgres');
  assert.throws(() => resolveBackendName({ STORE_BACKEND: 'mysql' }), /INVALID_STORE_BACKEND/);
  await assert.rejects(() => createPersistenceFromEnv({ STORE_BACKEND: 'postgres' }), /POSTGRES_CONFIG_MISSING/);

  const serializationErr = Object.assign(new Error('could not serialize access'), { code: '40001' });
  const mappedSer = mapPgError(serializationErr);
  assert.equal(mappedSer.code, PERSISTENCE_ERRORS.CONCURRENT_ACCESS);
  assert.equal(mappedSer.retryableWithoutReconcile, false);

  const deadlockErr = Object.assign(new Error('deadlock detected'), { code: '40P01' });
  assert.equal(mapPgError(deadlockErr).code, PERSISTENCE_ERRORS.CONCURRENT_ACCESS);

  const connErr = Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
  assert.equal(mapPgError(connErr).code, PERSISTENCE_ERRORS.STORE_NOT_READY);
});

if (!pgUrl) {
  test('pg-edge-branches require TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('pg-provider edges: duplicate mismatch, refunds (unknown/failure/already/rejected/not_found), and setPaymentStatusAsync', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const store = new PostgresStore({ connectionString: iso.connectionString });
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    try {
      await store.init();
      const ord = await rail.createOrderAsync(500);
      assert.ok(ord.orderId);
      assert.throws(() => rail.submitPayment(), /DURABLE_PROVIDER_REQUIRES_ASYNC/);
      assert.throws(() => rail.getPaymentStatus(), /DURABLE_PROVIDER_REQUIRES_ASYNC/);
      assert.throws(() => rail.refundPayment(), /DURABLE_PROVIDER_REQUIRES_ASYNC/);

      const sub1 = await rail.submitPaymentAsync(ord.orderId, 500, 'edge-k1');
      assert.equal(sub1.status, 'SUCCEEDED');
      const dupSame = await rail.submitPaymentAsync(ord.orderId, 500, 'edge-k1');
      assert.equal(dupSame.duplicate, true);
      assert.equal(dupSame.paymentId, sub1.paymentId);
      const dupMismatch = await rail.submitPaymentAsync(ord.orderId, 999, 'edge-k1');
      assert.equal(dupMismatch.status, 'REJECTED');
      assert.equal(dupMismatch.reason, 'AMOUNT_MISMATCH');

      // Refund failure modes & recovery
      rail._refundFailMode = 'refund_unknown';
      assert.equal((await rail.refundPaymentAsync(sub1.paymentId, 500, 'edge-k1')).status, 'UNKNOWN');
      rail._refundFailMode = 'refund_failure';
      assert.equal((await rail.refundPaymentAsync(sub1.paymentId, 500, 'edge-k1')).status, 'FAILED');
      rail._refundFailMode = 'none';

      assert.equal((await rail.refundPaymentAsync('pay_missing', 500, 'edge-missing')).status, 'NOT_FOUND');
      const okRef = await rail.refundPaymentAsync(sub1.paymentId, 500, 'edge-k1');
      assert.equal(okRef.status, 'REFUNDED');
      const dupRef = await rail.refundPaymentAsync(sub1.paymentId, 500, 'edge-k1');
      assert.equal(dupRef.status, 'ALREADY_REFUNDED');

      // Failed payment rejects refund
      rail._failMode = 'external_failure';
      const failedPay = await rail.submitPaymentAsync(ord.orderId, 300, 'edge-failed');
      rail._failMode = 'none';
      assert.equal((await rail.refundPaymentAsync(failedPay.paymentId, 300, 'edge-failed')).status, 'REJECTED');

      // Status update + state hydration helpers
      assert.equal(await rail.setPaymentStatusAsync('pay_missing', 'SUCCEEDED'), false);
      assert.equal(await rail.setPaymentStatusAsync(failedPay.paymentId, 'SUCCEEDED'), true);
      assert.equal((await rail.getPaymentRecordAsync(failedPay.paymentId)).status, 'SUCCEEDED');
      const snapshotState = rail.getState();
      rail.loadState({ _failMode: 'none' });
      assert.ok(snapshotState._payments[sub1.paymentId]);
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  test('pg-store edges: factory boot, corrupt row rejection, lock contention, delete corrupt row, and uninitialized healthCheck', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const uninit = new PostgresStore({ connectionString: iso.connectionString });
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    try {
      const hcPre = await uninit.healthCheck();
      assert.equal(hcPre.ok, false);
      assert.equal(hcPre.error, 'STORE_NOT_INITIALIZED');

      const booted = await createPersistenceFromEnv({
        STORE_BACKEND: 'postgres',
        DATABASE_URL: iso.connectionString
      });
      try {
        assert.equal(booted.backend, 'postgres');
        assert.equal((await booted.adapter.healthCheck()).ok, true);

        // Lock contention
        let releaseHold;
        const holdPromise = booted.adapter.withLock('lock-saga', () => new Promise(res => { releaseHold = res; }));
        await assert.rejects(
          () => booted.adapter.withLock('lock-saga', async () => {}),
          err => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
        );
        releaseHold('ok');
        await holdPromise;

        // Corrupt JSON/missing sagaId in DB triggers PERSISTED_STATE_CORRUPT, delete cleans it
        await iso.pool.query(
          `INSERT INTO sagas (saga_id, idempotency_key, payment_intent_id, amount_minor, state, snapshot, version)
           VALUES ('corrupt_pg', 'corrupt_pg_k', 'corrupt_pg', 100, 'CREATED', '{"broken":true}'::jsonb, 1)`
        );
        await assert.rejects(
          () => booted.adapter.load('corrupt_pg'),
          err => err.code === PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT
        );
        const del = await booted.adapter.delete('corrupt_pg');
        assert.equal(del.deleted, true);
      } finally {
        await booted.close();
      }
    } finally {
      await uninit.close();
      await rail.close();
      await iso.cleanup();
    }
  });
}
