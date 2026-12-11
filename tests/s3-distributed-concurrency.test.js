const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const path = require('path');

const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { verifySagaPersistedInvariants, verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');
const { sign } = require('../src/webhook');
const { PERSISTENCE_ERRORS } = require('../src/persistence/contract');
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

async function startReplica(port, connectionString, extraEnv = {}) {
  const child = spawn(process.execPath, ['src/server.js'], {
    cwd: ROOT,
    env: {
      ...process.env,
      PORT: String(port),
      STORE_BACKEND: 'postgres',
      DATABASE_URL: connectionString,
      WEBHOOK_SECRET: 's3-dist-secret',
      RECOVERY_WORKER_ENABLED: 'false',
      LOG_FORMAT: 'silent',
      ...extraEnv
    },
    stdio: ['ignore', 'pipe', 'pipe', 'ipc']
  });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', c => { stdout += c; });
  child.stderr.on('data', c => { stderr += c; });
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`replica exited early: ${stderr}`);
    try {
      const r = await fetch(`http://127.0.0.1:${port}/api/ready`);
      if (r.ok) return { child, getStdout: () => stdout, getStderr: () => stderr };
    } catch {}
    await new Promise(r => setTimeout(r, 40));
  }
  throw new Error(`replica readiness timeout: ${stderr}`);
}

async function stopReplica(child) {
  if (!child || child.exitCode !== null) return;
  if (child.connected) {
    try { child.send('shutdown'); } catch {}
  } else {
    try { child.kill('SIGTERM'); } catch {}
  }
  await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 4000))]);
  if (child.exitCode === null) {
    try { child.kill('SIGKILL'); } catch {}
    await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 1000))]);
  }
}

if (!pgUrl) {
  test('s3 distributed concurrency tests require TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('s3 dist: 100 concurrent identical begin+attempt requests across 2 replicas yield 1 saga, 1 charge, 1 debit', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const p1 = await freePort();
    const p2 = await freePort();
    const rep1 = await startReplica(p1, iso.connectionString, { REPLICA_ID: 'dist-a', PG_POOL_MAX: '6', PG_PROVIDER_POOL_MAX: '4' });
    const rep2 = await startReplica(p2, iso.connectionString, { REPLICA_ID: 'dist-b', PG_POOL_MAX: '6', PG_PROVIDER_POOL_MAX: '4' });
    const bases = [`http://127.0.0.1:${p1}`, `http://127.0.0.1:${p2}`];
    try {
      // Synchronization gate so all 100 coroutines fire simultaneously across both replicas
      let releaseGate;
      const gate = new Promise(res => { releaseGate = res; });
      const workers = Array.from({ length: 100 }, (_, i) => (async () => {
        await gate;
        const base = bases[i % 2];
        const b = await fetch(`${base}/api/begin`, {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ idempotencyKey: 'storm-100-key', amount: 2750, scenario: 'clean' })
        });
        const bj = await b.json();
        const a = await fetch(`${base}/api/attempt`, {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ sagaId: bj.sagaId })
        });
        const aj = await a.json().catch(() => ({}));
        return { beginStatus: b.status, attemptStatus: a.status, error: aj.error || null, sagaId: bj.sagaId };
      })());

      releaseGate();
      const settled = await Promise.all(workers);
      assert.equal(settled.length, 100);
      assert.ok(settled.every(x => x.beginStatus === 200));
      const uniqueIds = new Set(settled.map(x => x.sagaId));
      assert.equal(uniqueIds.size, 1);

      // Expected outcomes are 200 (winner/idempotent replay) or 409 (active lease conflict / CAS conflict)
      const ok200 = settled.filter(x => x.attemptStatus === 200).length;
      const conflict409 = settled.filter(x => x.attemptStatus === 409).length;
      const statusCounts = settled.reduce((m, x) => { m[x.attemptStatus] = (m[x.attemptStatus] || 0) + 1; return m; }, {});
      const uniqueErrors = [...new Set(settled.map(x => x.error).filter(Boolean))];
      assert.ok(ok200 >= 1, `at least one attempt succeeded cleanly; statuses=${JSON.stringify(statusCounts)} errors=${JSON.stringify(uniqueErrors)}`);
      assert.equal(ok200 + conflict409, 100, `zero unexpected errors under 100-way storm; statuses=${JSON.stringify(statusCounts)} errors=${JSON.stringify(uniqueErrors)}`);

      const [onlySagaId] = [...uniqueIds];
      const oracle = await verifySagaPersistedInvariants(iso.pool, onlySagaId);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.violations));
      assert.equal(oracle.state, 'SUCCEEDED');
      assert.equal(oracle.providerChargeCount, 1);
      assert.equal(oracle.ledgerDebitCount, 1);
    } finally {
      await stopReplica(rep1.child);
      await stopReplica(rep2.child);
      await iso.cleanup();
    }
  });

  test('s3 dist: conflicting same-key amounts, concurrent reconcile/compensate, and 20-way duplicate webhook storm', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const p1 = await freePort();
    const p2 = await freePort();
    const rep1 = await startReplica(p1, iso.connectionString, { REPLICA_ID: 'storm-a' });
    const rep2 = await startReplica(p2, iso.connectionString, { REPLICA_ID: 'storm-b' });
    const bases = [`http://127.0.0.1:${p1}`, `http://127.0.0.1:${p2}`];
    try {
      // Conflicting same-key requests racing across two replicas
      const [c1, c2] = await Promise.all([
        fetch(`${bases[0]}/api/begin`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ idempotencyKey: 'race-amt-key', amount: 1000, scenario: 'crash_after_success' }) }).then(r => r.json()),
        fetch(`${bases[1]}/api/begin`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ idempotencyKey: 'race-amt-key', amount: 1000, scenario: 'crash_after_success' }) }).then(r => r.json())
      ]);
      assert.equal(c1.sagaId, c2.sagaId);
      const mismatch = await fetch(`${bases[1]}/api/begin`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ idempotencyKey: 'race-amt-key', amount: 5555, scenario: 'crash_after_success' }) }).then(r => r.json());
      assert.equal(mismatch.conflict, 'AMOUNT_MISMATCH');

      // Drive to EXTERNAL_UNKNOWN
      const att = await fetch(`${bases[0]}/api/attempt`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: c1.sagaId }) }).then(r => r.json());
      assert.equal(att.state, 'EXTERNAL_UNKNOWN');

      // 20 concurrent webhook deliveries across both replicas racing reconcile
      const rawBody = JSON.stringify({ eventId: 'evt_20_storm', providerPaymentId: att.providerPaymentId, status: 'SUCCEEDED', amount: 1000 });
      const sig = sign('s3-dist-secret', rawBody);
      let go;
      const barrier = new Promise(res => { go = res; });
      const stormPromises = Array.from({ length: 20 }, (_, i) => (async () => {
        await barrier;
        const base = bases[i % 2];
        return fetch(`${base}/webhooks/payment`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sig },
          body: rawBody
        }).then(async r => ({ status: r.status, body: await r.json() }));
      })());
      go();
      const whRes = await Promise.all(stormPromises);
      assert.ok(whRes.every(r => r.status === 200));
      assert.equal(whRes.filter(r => r.body.applied === true).length, 1);

      // Concurrent compensation calls split across both replicas -> 1 refund total
      const compRes = await Promise.all([
        fetch(`${bases[0]}/api/compensate`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: c1.sagaId, reason: 'r1' }) }).then(r => r.status),
        fetch(`${bases[1]}/api/compensate`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: c1.sagaId, reason: 'r2' }) }).then(r => r.status)
      ]);
      assert.ok(compRes.includes(200));

      const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));
    } finally {
      await stopReplica(rep1.child);
      await stopReplica(rep2.child);
      await iso.cleanup();
    }
  });

  test('s3 dist crash: genuine SIGKILL after external provider commit triggers automatic recovery on surviving replica', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const p1 = await freePort();
    const p2 = await freePort();
    const victim = await startReplica(p1, iso.connectionString, {
      REPLICA_ID: 'victim-rep',
      RECOVERY_WORKER_ENABLED: 'false',
      SAGA_DEBUG_PHASES: '1',
      SAGA_HOLD_AFTER_PROVIDER_MS: '1500'
    });
    const survivor = await startReplica(p2, iso.connectionString, {
      REPLICA_ID: 'survivor-rep',
      RECOVERY_WORKER_ENABLED: 'true',
      RECOVERY_INTERVAL_MS: '80',
      RECOVERY_LEASE_MS: '300'
    });
    try {
      const begun = await fetch(`http://127.0.0.1:${p1}/api/begin`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ idempotencyKey: 'sigkill-pg-crash', amount: 3400, scenario: 'clean' })
      }).then(r => r.json());

      // Trigger /api/attempt on victim and SIGKILL the moment stdout signals PHASE:AFTER_PROVIDER_COMMIT
      const killedPromise = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('timeout waiting for PHASE:AFTER_PROVIDER_COMMIT')), 6000);
        victim.child.stdout.on('data', chunk => {
          if (String(chunk).includes(`PHASE:AFTER_PROVIDER_COMMIT:${begun.sagaId}`)) {
            clearTimeout(timer);
            try { victim.child.kill('SIGKILL'); } catch {}
            resolve();
          }
        });
      });

      const attemptReq = fetch(`http://127.0.0.1:${p1}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: begun.sagaId })
      }).catch(err => ({ networkError: err.message }));

      await killedPromise;
      await once(victim.child, 'exit');
      await attemptReq;

      // Immediately after SIGKILL: provider_sim.payments has 1 charge, while sagas row is STILL CREATED v1
      const preProv = await iso.pool.query('SELECT status FROM provider_sim.payments WHERE idempotency_key = $1', ['sigkill-pg-crash']);
      assert.equal(preProv.rows.length, 1);
      assert.equal(preProv.rows[0].status, 'SUCCEEDED');
      const preSaga = await iso.pool.query('SELECT state, version FROM sagas WHERE saga_id = $1', [begun.sagaId]);
      assert.equal(preSaga.rows[0].state, 'CREATED');

      // Wait for surviving replica's background RecoveryWorker to pick up expired lease and finalize SUCCEEDED
      const deadline = Date.now() + 6000;
      let recoveredState = null;
      while (Date.now() < deadline) {
        const cur = await iso.pool.query('SELECT state FROM sagas WHERE saga_id = $1', [begun.sagaId]);
        if (cur.rows[0].state === 'SUCCEEDED') {
          recoveredState = 'SUCCEEDED';
          break;
        }
        await new Promise(r => setTimeout(r, 60));
      }
      assert.equal(recoveredState, 'SUCCEEDED', 'surviving replica must automatically recover interrupted charge');

      const oracle = await verifySagaPersistedInvariants(iso.pool, begun.sagaId);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.violations));
      assert.equal(oracle.providerChargeCount, 1);
      assert.equal(oracle.ledgerDebitCount, 1);
    } finally {
      await stopReplica(victim.child);
      await stopReplica(survivor.child);
      await iso.cleanup();
    }
  });

  test('s3 dist: pool exhaustion, query timeout, DB connection loss, and graceful replica shutdown', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const { Pool } = require('pg');
    const { runMigrations } = require('../src/persistence/migrate');
    await runMigrations(iso.pool);

    // 1) Pool exhaustion: single-connection store rejects concurrent work once held.
    // Warm and verify init with realistic connect budget, then exhaust the 1-client pool.
    const tinyPoolStore = new PostgresStore({
      connectionString: iso.connectionString,
      max: 1,
      connectionTimeoutMillis: 150,
      statementTimeoutMs: 5000,
      autoMigrate: false
    });
    // 2) Query timeout: tight statement_timeout cancels slow SQL (57014 -> STORE_NOT_READY).
    const timeoutStore = new PostgresStore({
      connectionString: iso.connectionString,
      max: 2,
      connectionTimeoutMillis: 5000,
      statementTimeoutMs: 60,
      autoMigrate: false
    });
    try {
      await tinyPoolStore.init();
      await timeoutStore.init();
      const client = await tinyPoolStore.pool.connect();
      try {
        await assert.rejects(
          () => tinyPoolStore.begin('pool-exhausted', 500, 'clean'),
          err => err.code === PERSISTENCE_ERRORS.STORE_NOT_READY
        );
      } finally {
        client.release();
      }

      await assert.rejects(
        () => timeoutStore._query('SELECT pg_sleep(0.35)'),
        err => err.code === PERSISTENCE_ERRORS.STORE_NOT_READY && err.pgCode === '57014'
      );

      // 3) DB connection loss: backend termination on a checked-out client does not crash
      // the process, and the pool transparently replaces the dead connection on the next call.
      const killerPool = new Pool({ connectionString: iso.connectionString, max: 1 });
      const victimClient = await tinyPoolStore.pool.connect();
      const clientErrors = [];
      const onClientErr = (e) => { clientErrors.push(e); };
      victimClient.on('error', onClientErr);
      try {
        const pidRes = await victimClient.query('SELECT pg_backend_pid() AS pid');
        await killerPool.query('SELECT pg_terminate_backend($1)', [pidRes.rows[0].pid]);
        await assert.rejects(
          () => victimClient.query('SELECT 1'),
          () => true
        );
      } finally {
        victimClient.removeListener('error', onClientErr);
        try { victimClient.release(true); } catch {}
        await killerPool.end();
      }
      const recovered = await tinyPoolStore.begin('after-conn-loss', 100, 'clean');
      assert.equal(recovered.duplicate, false);
    } finally {
      await timeoutStore.close();
      await tinyPoolStore.close();
      await iso.cleanup();
    }

    // Graceful shutdown verification on dedicated replica
    const iso2 = await createIsolatedPgDatabase(pgUrl);
    const p = await freePort();
    const rep = await startReplica(p, iso2.connectionString, { RECOVERY_WORKER_ENABLED: 'true', RECOVERY_INTERVAL_MS: '100' });
    try {
      assert.equal((await fetch(`http://127.0.0.1:${p}/api/ready`)).status, 200);
      rep.child.send('shutdown');
      const [exitCode] = await once(rep.child, 'exit');
      assert.equal(exitCode, 0, 'graceful shutdown must exit cleanly with code 0');
    } finally {
      await stopReplica(rep.child);
      await iso2.cleanup();
    }
  });

  test('s3 dist regression: DDL migrations bypass tight runtime statement_timeout without mutating caller timeout', async () => {
    const isoMig = await createIsolatedPgDatabase(pgUrl);
    const { Pool } = require('pg');
    const { runMigrations } = require('../src/persistence/migrate');
    const tightMigPool = new Pool({
      connectionString: isoMig.connectionString,
      max: 1,
      connectionTimeoutMillis: 5000,
      statement_timeout: 20
    });
    tightMigPool.on('error', () => {});
    try {
      const res = await runMigrations(tightMigPool);
      assert.equal(res.currentVersion, 3);
      await assert.rejects(
        () => tightMigPool.query('SELECT pg_sleep(0.25)'),
        err => err.code === '57014'
      );
    } finally {
      await tightMigPool.end();
      await isoMig.cleanup();
    }
  });
}
