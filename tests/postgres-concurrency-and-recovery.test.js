const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('path');

const { Store } = require('../src/store');
const { PaymentRailSimulator } = require('../src/rail');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { PERSISTENCE_ERRORS } = require('../src/persistence/contract');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const pgUrl = getTestDatabaseUrl();

if (!pgUrl) {
  test('pg-concurrency-recovery requires TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('pg-recovery: stale writer rejected AFTER external provider settlement remains discoverable and reconcilable', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const railA = new PostgresProviderRail({ connectionString: iso.connectionString });
    const storeA = new PostgresStore({ connectionString: iso.connectionString }, railA);
    const railB = new PostgresProviderRail({ connectionString: iso.connectionString });
    const storeB = new PostgresStore({ connectionString: iso.connectionString }, railB);
    try {
      await storeA.init();
      await storeB.init();

      const { sagaId } = await storeA.begin('stale-after-pay', 1950, 'clean');
      const engineA = await storeA.load(sagaId); // v1
      const engineB = await storeB.load(sagaId); // v1

      // Worker B appends an audit note advancing saga version 1 -> 2 before A finishes saving
      engineB.timeline.push({ type: 'B_NOTE', timestamp: new Date().toISOString() });
      await storeB.save(engineB, 1);

      // Worker A executes attempt(): provider_sim.payments commits payment, then storeA.save() fails CAS v1 != v2
      await assert.rejects(
        () => engineA.attempt(),
        err => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
      );

      // External provider committed the charge, while saga in PostgreSQL stayed CREATED at v2
      const vsBeforeRecovery = await storeB.getVersionedSnapshot(sagaId);
      assert.equal(vsBeforeRecovery.version, 2);
      assert.equal(vsBeforeRecovery.snapshot.state, 'CREATED');
      const provCount = await iso.pool.query('SELECT COUNT(*) AS n FROM provider_sim.payments WHERE idempotency_key = $1', ['stale-after-pay']);
      assert.equal(Number(provCount.rows[0].n), 1);

      // Fresh recovery worker loads v2 and runs attempt(): reuses idempotent provider charge, commits 1 debit
      const recoveryWorker = await storeB.load(sagaId);
      const recovered = await recoveryWorker.attempt();
      assert.equal(recovered.state, 'SUCCEEDED');
      assert.equal(recovered.ledger.debit, 1950);
      assert.equal(recovered.ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);
      const provCountAfter = await iso.pool.query('SELECT COUNT(*) AS n FROM provider_sim.payments WHERE idempotency_key = $1', ['stale-after-pay']);
      assert.equal(Number(provCountAfter.rows[0].n), 1, 'no duplicate provider charge during recovery');
    } finally {
      await storeA.close();
      await storeB.close();
      await railA.close();
      await railB.close();
      await iso.cleanup();
    }
  });

  test('pg-concurrency: decimal monetary precision preserved cleanly without floating-point drift', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();
      const { sagaId } = await store.begin('dec-19-99', 19.99, 'clean');
      const e = await store.load(sagaId);
      const res = await e.attempt();
      assert.equal(res.state, 'SUCCEEDED');
      assert.equal(res.ledger.debit, 19.99);

      const dbRow = await iso.pool.query('SELECT amount_minor::text AS amt FROM sagas WHERE saga_id = $1', [sagaId]);
      assert.equal(dbRow.rows[0].amt, '19.9900');

      const mismatch = await store.begin('dec-19-99', 19.9899, 'clean');
      assert.equal(mismatch.conflict, 'AMOUNT_MISMATCH');
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  test('pg-concurrency: connection interruption after partial operations cleans pool safely', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const store = new PostgresStore({ connectionString: iso.connectionString });
    try {
      await store.init();
      const { sagaId } = await store.begin('pg-conn-int', 400, 'clean');
      assert.ok(sagaId);

      // Simulate pool termination / interruption
      await store.close();
      await assert.rejects(
        () => store.begin('pg-after-close', 400, 'clean'),
        err => err.code === PERSISTENCE_ERRORS.STORE_NOT_READY
      );
      assert.equal((await store.healthCheck()).ok, false);
    } finally {
      await iso.cleanup();
    }
  });

  test('pg-migration: representative SQLite dataset translates cleanly to PostgreSQL with intact state and version', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sqlite-to-pg-'));
    const sqliteStore = new Store(path.join(dir, 'src.db'), new PaymentRailSimulator());
    const iso = await createIsolatedPgDatabase(pgUrl);
    const pgStore = new PostgresStore({ connectionString: iso.connectionString });
    try {
      const b1 = sqliteStore.begin('mig-s1', 1250, 'clean');
      const e1 = sqliteStore.load(b1.sagaId);
      await e1.attempt();
      const b2 = sqliteStore.begin('mig-s2', 2300, 'crash_after_success');
      const e2 = sqliteStore.load(b2.sagaId);
      await e2.attempt();

      await pgStore.init();
      const sqliteSagas = sqliteStore.db.prepare('SELECT saga_id, idempotency_key, snapshot, version, updated_at FROM sagas').all();
      for (const row of sqliteSagas) {
        const snap = JSON.parse(row.snapshot);
        await iso.pool.query(
          `INSERT INTO sagas (saga_id, idempotency_key, payment_intent_id, amount_minor, state, provider_payment_id, snapshot, version, updated_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9::timestamptz)`,
          [row.saga_id, row.idempotency_key, snap.paymentIntentId || row.saga_id, Number(snap.amount), snap.state, snap.paymentId || null, row.snapshot, row.version, row.updated_at]
        );
      }

      const pgS1 = await pgStore.load(b1.sagaId);
      const pgS2 = await pgStore.load(b2.sagaId);
      assert.equal(pgS1.state, 'SUCCEEDED');
      assert.equal(pgS1.ledger.debit, 1250);
      assert.equal(await pgStore.getVersion(b1.sagaId), 2);
      assert.equal(pgS2.state, 'EXTERNAL_UNKNOWN');
    } finally {
      await pgStore.close();
      await iso.cleanup();
      sqliteStore.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
}
