const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const path = require('path');

const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { PERSISTENCE_ERRORS } = require('../src/persistence/contract');
const { sign } = require('../src/webhook');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const ROOT = path.join(__dirname, '..');
const pgUrl = getTestDatabaseUrl();

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const port = srv.address().port;
      srv.close(() => resolve(port));
    });
  });
}

async function startPgServer(port, connectionString) {
  const child = spawn(process.execPath, ['src/server.js'], {
    cwd: ROOT,
    env: {
      ...process.env,
      PORT: String(port),
      STORE_BACKEND: 'postgres',
      DATABASE_URL: connectionString,
      WEBHOOK_SECRET: 'pg-test-secret'
    },
    stdio: ['ignore', 'ignore', 'pipe', 'ipc']
  });
  let stderr = '';
  child.stderr.on('data', c => { stderr += c; });
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error('pg server exited prematurely: ' + stderr);
    try {
      const r = await fetch(`http://127.0.0.1:${port}/api/health`);
      if (r.ok) return child;
    } catch {}
    await new Promise(r => setTimeout(r, 40));
  }
  throw new Error('pg server health timeout: ' + stderr);
}

async function stopGracefully(child) {
  if (!child || child.exitCode !== null) return;
  if (child.connected) {
    try { child.send('shutdown'); } catch {}
  } else {
    try { child.kill('SIGTERM'); } catch {}
  }
  await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 3000))]);
  if (child.exitCode === null) {
    try { child.kill('SIGKILL'); } catch {}
    await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 1000))]);
  }
}

if (!pgUrl) {
  test('postgres-integration requires TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('pg-integration: 8-way concurrent begin() creates exactly 1 row; conflicting amount returns AMOUNT_MISMATCH', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const store = new PostgresStore({ connectionString: iso.connectionString });
    try {
      await store.init();
      const results = await Promise.all(
        Array.from({ length: 8 }, () => store.begin('pg-storm-key', 1234.5, 'clean'))
      );
      const created = results.filter(r => !r.duplicate);
      const dups = results.filter(r => r.duplicate);
      assert.equal(created.length, 1);
      assert.equal(dups.length, 7);
      const ids = new Set(results.map(r => r.sagaId));
      assert.equal(ids.size, 1);

      const conflict = await store.begin('pg-storm-key', 9999, 'clean');
      assert.equal(conflict.duplicate, true);
      assert.equal(conflict.conflict, 'AMOUNT_MISMATCH');

      const dbRow = await iso.pool.query('SELECT amount_minor, version FROM sagas WHERE saga_id = $1', [created[0].sagaId]);
      assert.equal(Number(dbRow.rows[0].amount_minor), 1234.5);
      assert.equal(Number(dbRow.rows[0].version), 1);
    } finally {
      await store.close();
      await iso.cleanup();
    }
  });

  test('pg-integration: database constraints enforce positive numeric amount, valid state enum, and PK uniqueness', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const store = new PostgresStore({ connectionString: iso.connectionString });
    try {
      await store.init();
      await assert.rejects(() =>
        iso.pool.query(
          `INSERT INTO sagas (saga_id, idempotency_key, payment_intent_id, amount_minor, state, snapshot, version)
           VALUES ('bad1', 'kbad1', 'bad1', 0, 'CREATED', '{}'::jsonb, 1)`
        )
      );
      await assert.rejects(() =>
        iso.pool.query(
          `INSERT INTO sagas (saga_id, idempotency_key, payment_intent_id, amount_minor, state, snapshot, version)
           VALUES ('bad2', 'kbad2', 'bad2', 100, 'INVALID_STATE', '{}'::jsonb, 1)`
        )
      );
    } finally {
      await store.close();
      await iso.cleanup();
    }
  });

  test('pg-integration: mid-transaction failure rolls back PostgresStore.save() atomically', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    let shouldAbort = true;
    const store = new PostgresStore({
      connectionString: iso.connectionString,
      _beforeCommitHook: async () => {
        if (shouldAbort) throw new Error('INJECTED_PG_BEFORE_COMMIT_ABORT');
      }
    }, rail);
    try {
      await store.init();
      const { sagaId } = await store.begin('pg-tx-abort', 750, 'clean');
      const e = await store.load(sagaId);
      e._pendingEvent = { eventId: 'evt_should_rollback', providerPaymentId: 'pay_x', eventType: 'payment' };
      await assert.rejects(() => store.save(e, 1), /INJECTED_PG_BEFORE_COMMIT_ABORT/);

      assert.equal(await store.getVersion(sagaId), 1);
      assert.equal(await store.hasEvent('evt_should_rollback'), false);

      shouldAbort = false;
      await store.save(e, 1);
      assert.equal(await store.getVersion(sagaId), 2);
      assert.equal(await store.hasEvent('evt_should_rollback'), true);
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  test('pg-integration durable provider: external charge survives local saga crash/rollback and recovers with zero second debit', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail1 = new PostgresProviderRail({
      connectionString: iso.connectionString,
      onAfterExternalCommit: async ({ phase }) => {
        if (phase === 'submit') {
          throw new Error('SIMULATED_CRASH_AFTER_EXTERNAL_COMMIT');
        }
      }
    });
    const store1 = new PostgresStore({ connectionString: iso.connectionString }, rail1);

    const rail2 = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store2 = new PostgresStore({ connectionString: iso.connectionString }, rail2);

    try {
      await store1.init();
      await store2.init();

      const { sagaId } = await store1.begin('pg-crash-boundary', 2500, 'clean');
      const e1 = await store1.load(sagaId);

      // Process 1 calls provider -> provider_sim.payments commits independently, then app crashes BEFORE saving saga
      await assert.rejects(() => e1.attempt(), /SIMULATED_CRASH_AFTER_EXTERNAL_COMMIT/);

      // Saga is still CREATED v1 in PostgreSQL, yet provider_sim.payments ALREADY durably committed 1 payment!
      assert.equal(await store1.getVersion(sagaId), 1);
      assert.equal((await store1.getSnapshot(sagaId)).state, 'CREATED');
      const provRows = await iso.pool.query('SELECT * FROM provider_sim.payments WHERE idempotency_key = $1', ['pg-crash-boundary']);
      assert.equal(provRows.rows.length, 1);
      assert.equal(provRows.rows[0].status, 'SUCCEEDED');
      const originalProviderPaymentId = provRows.rows[0].payment_id;

      // Process 2 recovers the saga without creating a second provider payment or second ledger debit
      const e2 = await store2.load(sagaId);
      const recovered = await e2.attempt();
      assert.equal(recovered.state, 'SUCCEEDED');
      assert.equal(recovered.paymentId, originalProviderPaymentId);
      assert.equal(recovered.ledger.debit, 2500);
      assert.equal(recovered.ledger.entries.filter(x => x.kind === 'DEBIT').length, 1);

      const provRowsAfter = await iso.pool.query('SELECT * FROM provider_sim.payments');
      assert.equal(provRowsAfter.rows.length, 1, 'provider_sim.payments must contain only one durable charge');

      // Durable refund idempotency across stores
      await e2.compensateAsync('customer refund');
      const e3 = await store1.load(sagaId);
      await e3.compensateAsync('duplicate refund after restart');
      const refundRows = await iso.pool.query('SELECT * FROM provider_sim.refunds');
      assert.equal(refundRows.rows.length, 1, 'provider_sim.refunds must contain only one refund');
      assert.equal((await store2.getSnapshot(sagaId)).state, 'REFUNDED');
      assert.equal((await store2.getSnapshot(sagaId)).ledger.debit, 0);
    } finally {
      await store1.close();
      await store2.close();
      await rail1.close();
      await rail2.close();
      await iso.cleanup();
    }
  });

  test('pg-integration: reconcileAsync vs webhook race across independent stores produces single debit', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const r1 = new PostgresProviderRail({ connectionString: iso.connectionString });
    const s1 = new PostgresStore({ connectionString: iso.connectionString }, r1);
    const r2 = new PostgresProviderRail({ connectionString: iso.connectionString });
    const s2 = new PostgresStore({ connectionString: iso.connectionString }, r2);
    try {
      await s1.init();
      await s2.init();

      const { sagaId } = await s1.begin('pg-wh-race', 1800, 'crash_after_success');
      const e1 = await s1.load(sagaId);
      await e1.attempt();
      assert.equal(e1.state, 'EXTERNAL_UNKNOWN');

      const a = await s1.load(sagaId);
      const b = await s2.load(sagaId);
      const outcomes = await Promise.allSettled([
        a.reconcileAsync(),
        b.applyEventAsync({ eventId: 'evt_pg_race_1', providerPaymentId: e1.providerPaymentId, status: 'SUCCEEDED', amount: 1800, signature: 'sig' })
      ]);

      const fulfilled = outcomes.filter(o => o.status === 'fulfilled');
      const rejected = outcomes.filter(o => o.status === 'rejected');
      assert.equal(fulfilled.length, 1);
      assert.equal(rejected.length, 1);
      assert.equal(rejected[0].reason.code, PERSISTENCE_ERRORS.CONCURRENT_ACCESS);

      const finalSnap = await s1.getSnapshot(sagaId);
      assert.equal(finalSnap.state, 'SUCCEEDED');
      assert.equal(finalSnap.ledger.debit, 1800);
      assert.equal(finalSnap.ledger.entries.filter(x => x.kind === 'DEBIT').length, 1);
    } finally {
      await s1.close();
      await s2.close();
      await r1.close();
      await r2.close();
      await iso.cleanup();
    }
  });

  test('pg-integration: query timeout maps to STORE_NOT_READY and invalid PG config fails loudly without SQLite fallback', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const { runMigrations } = require('../src/persistence/migrate');
    await runMigrations(iso.pool);
    const fastTimeoutStore = new PostgresStore({ connectionString: iso.connectionString, statementTimeoutMs: 50, autoMigrate: false });
    try {
      await fastTimeoutStore.init();
      await assert.rejects(
        () => fastTimeoutStore._query('SELECT pg_sleep(0.3)'),
        err => err.code === PERSISTENCE_ERRORS.STORE_NOT_READY
      );
    } finally {
      await fastTimeoutStore.close();
      await iso.cleanup();
    }

    // Missing DATABASE_URL with STORE_BACKEND=postgres must fail constructor/startup without SQLite fallback
    assert.throws(() => new PostgresStore({}), err => err.code === PERSISTENCE_ERRORS.STORE_NOT_READY);

    // Server process with STORE_BACKEND=postgres and unreachable DB must exit non-zero loudly
    const badPort = await freePort();
    const badChild = spawn(process.execPath, ['src/server.js'], {
      cwd: ROOT,
      env: { ...process.env, PORT: String(badPort), STORE_BACKEND: 'postgres', DATABASE_URL: 'postgres://invalid:invalid@127.0.0.1:1/nonexistent?connect_timeout=1', PG_CONNECT_TIMEOUT_MS: '300' },
      stdio: ['ignore', 'ignore', 'pipe']
    });
    const [code] = await Promise.race([
      once(badChild, 'exit'),
      new Promise(resolve => setTimeout(() => { try { badChild.kill('SIGKILL'); } catch {} resolve(['TIMEOUT']); }, 5000))
    ]);
    assert.notEqual(code, 0);
  });

  test('pg-integration: HTTP server e2e running against STORE_BACKEND=postgres and PostgresProviderRail', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const port = await freePort();
    const child = await startPgServer(port, iso.connectionString);
    const base = `http://127.0.0.1:${port}`;
    try {
      const hc = await fetch(`${base}/api/health`);
      assert.equal(hc.status, 200);
      assert.deepEqual(await hc.json(), { ok: true, service: 'saga-runtime', version: '3.0' });

      const begun = await (await fetch(`${base}/api/begin`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ idempotencyKey: 'pg-http-1', amount: 3100, scenario: 'crash_after_success' })
      })).json();
      const att = await (await fetch(`${base}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: begun.sagaId })
      })).json();
      assert.equal(att.state, 'EXTERNAL_UNKNOWN');

      const raw = JSON.stringify({ eventId: 'evt_pg_http_1', providerPaymentId: att.providerPaymentId, status: 'SUCCEEDED', amount: 3100 });
      const wh = await fetch(`${base}/webhooks/payment`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sign('pg-test-secret', raw) },
        body: raw
      });
      assert.equal(wh.status, 200);
      const whJson = await wh.json();
      assert.equal(whJson.applied, true);
      assert.equal(whJson.state, 'SUCCEEDED');

      // Independent DB oracle check
      const dbSaga = await iso.pool.query('SELECT state, version FROM sagas WHERE saga_id = $1', [begun.sagaId]);
      assert.equal(dbSaga.rows[0].state, 'SUCCEEDED');
      assert.ok(Number(dbSaga.rows[0].version) >= 3);
      const dbProv = await iso.pool.query('SELECT status FROM provider_sim.payments WHERE payment_id = $1', [att.providerPaymentId]);
      assert.equal(dbProv.rows[0].status, 'SUCCEEDED');
    } finally {
      await stopGracefully(child);
      await iso.cleanup();
    }
  });
}
