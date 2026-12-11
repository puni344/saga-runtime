const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const net = require('node:net');
const path = require('node:path');
const { once } = require('node:events');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { RecoveryWorker } = require('../src/recovery/worker');
const { verifySagaPersistedInvariants, verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const pgUrl = getTestDatabaseUrl();

async function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      srv.close(() => resolve(p));
    });
    srv.on('error', reject);
  });
}

async function startReplica(port, dbUrl, extraEnv = {}) {
  const child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'server.js')], {
    env: {
      ...process.env,
      PORT: String(port),
      STORE_BACKEND: 'postgres',
      DATABASE_URL: dbUrl,
      WEBHOOK_SECRET: 's4-chaos-secret',
      PG_POOL_MAX: '6',
      PG_PROVIDER_POOL_MAX: '4',
      RECOVERY_WORKER_ENABLED: 'true',
      RECOVERY_INTERVAL_MS: '60',
      RECOVERY_LEASE_MS: '300',
      SHUTDOWN_DEADLINE_MS: '2000',
      ...extraEnv
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let out = '';
  let err = '';
  child.stdout.on('data', d => { out += d.toString(); });
  child.stderr.on('data', d => { err += d.toString(); });

  const deadline = Date.now() + 12000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`Replica exited prematurely (${child.exitCode}): ${err}\n${out}`);
    try {
      const res = await fetch(`http://127.0.0.1:${port}/api/ready`);
      if (res.ok) return { child, port, getStdout: () => out };
    } catch {}
    await new Promise(r => setTimeout(r, 80));
  }
  child.kill('SIGKILL');
  throw new Error(`Replica startup timeout: ${err}`);
}

async function stopReplica(child) {
  if (!child || child.exitCode !== null) return;
  try { child.kill('SIGTERM'); } catch {}
  await Promise.race([
    once(child, 'exit'),
    new Promise(r => setTimeout(() => { try { child.kill('SIGKILL'); } catch {} r(); }, 2500))
  ]);
}

if (!pgUrl) {
  test('s4 chaos & crash matrix skipped without TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('s4 crash-matrix boundaries 1-9 & 11: pre-auth through pre-response interruption converge cleanly with zero duplicates', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();
      const worker = new RecoveryWorker({
        workerId: 'w-b1-11',
        coordinator: store.operations,
        store,
        rail,
        leaseMs: 300,
        baseBackoffMs: 20,
        maxBackoffMs: 40
      });

      // Boundary 1: Before durable authorization (invalid begin -> rollback / nothing persisted; retry clean -> SUCCEEDED)
      await assert.rejects(() => store.begin('cb1-bad', -5, 'clean'));
      assert.equal((await iso.pool.query(`SELECT COUNT(*)::int AS n FROM sagas WHERE idempotency_key = 'cb1-bad'`)).rows[0].n, 0);
      const b1 = await store.begin('cb1-bad', 100, 'clean');
      await store.operations.executeHttpAttempt(b1.sagaId, 'cb1-w');
      assert.equal((await store.load(b1.sagaId)).state, 'SUCCEEDED');

      // Boundary 2: After durable authorization (AUTHORIZED before claim -> worker settles SUCCEEDED)
      const b2 = await store.begin('cb2-auth', 200, 'clean');
      await store.operations.ensureOperation({ sagaId: b2.sagaId, operationType: 'PAYMENT_SUBMIT', idempotencyKey: 'cb2-auth', status: 'AUTHORIZED' });
      await worker.runOnce();
      assert.equal((await store.load(b2.sagaId)).state, 'SUCCEEDED');

      // Boundary 3: After operation claim (CLAIMED lease expires -> worker reclaims & settles SUCCEEDED)
      const b3 = await store.begin('cb3-claim', 300, 'clean');
      await store.operations.authorizeAndClaim({ sagaId: b3.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'dead-cb3', leaseMs: 100 });
      await iso.pool.query(`UPDATE payment_operations SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [b3.sagaId]);
      await worker.runOnce();
      assert.equal((await store.load(b3.sagaId)).state, 'SUCCEEDED');

      // Boundary 4: Before provider submission (faultPoint before_submit -> AUTHORIZED with 0 provider charges -> retry SUCCEEDED)
      const b4 = await store.begin('cb4-presub', 400, 'clean', {});
      const eng4 = await store.load(b4.sagaId);
      eng4.faultPoint = 'before_submit';
      await store.save(eng4, eng4._expectedVersion);
      const mid4 = await store.operations.executeHttpAttempt(b4.sagaId, 'cb4-w1');
      assert.equal(mid4.state, 'AUTHORIZED');
      assert.equal((await iso.pool.query(`SELECT COUNT(*)::int AS n FROM provider_sim.payments WHERE idempotency_key = 'cb4-presub'`)).rows[0].n, 0);
      const fin4 = await store.operations.executeHttpAttempt(b4.sagaId, 'cb4-w2');
      assert.equal(fin4.state, 'SUCCEEDED');

      // Boundary 5: During provider submission before external COMMIT -> provider rollback (0 rows), recovery retries cleanly
      const b5 = await store.begin('cb5-durprov', 500, 'clean');
      let injected5 = false;
      rail.onBeforeExternalCommit = async () => {
        if (!injected5) {
          injected5 = true;
          throw new Error('INJECTED_PROVIDER_TX_ABORT');
        }
      };
      await assert.rejects(() => store.operations.executeHttpAttempt(b5.sagaId, 'cb5-w'), /INJECTED_PROVIDER_TX_ABORT/);
      rail.onBeforeExternalCommit = null;
      assert.equal((await iso.pool.query(`SELECT COUNT(*)::int AS n FROM provider_sim.payments WHERE idempotency_key = 'cb5-durprov'`)).rows[0].n, 0);
      await iso.pool.query(`UPDATE payment_operations SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [b5.sagaId]);
      await worker.runOnce();
      assert.equal((await store.load(b5.sagaId)).state, 'SUCCEEDED');

      // Boundary 7: Before provider response (timeout_after_submit -> EXTERNAL_UNKNOWN -> worker reconciles SUCCEEDED)
      const b7 = await store.begin('cb7-timeout', 700, 'timeout_after_submit');
      const mid7 = await store.operations.executeHttpAttempt(b7.sagaId, 'cb7-w');
      assert.equal(mid7.state, 'EXTERNAL_UNKNOWN');
      await iso.pool.query(`UPDATE payment_operations SET next_retry_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [b7.sagaId]);
      await worker.runOnce();
      assert.equal((await store.load(b7.sagaId)).state, 'SUCCEEDED');

      // Boundary 8: After provider response before local debit commit (after_ack_before_local_commit -> PROCESSING -> recovered)
      const b8 = await store.begin('cb8-afterack', 800, 'clean');
      const eng8 = await store.load(b8.sagaId);
      eng8.faultPoint = 'after_ack_before_local_commit';
      await store.save(eng8, eng8._expectedVersion);
      const mid8 = await store.operations.executeHttpAttempt(b8.sagaId, 'cb8-w');
      assert.equal(mid8.state, 'PROCESSING');
      await iso.pool.query(`UPDATE payment_operations SET next_retry_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [b8.sagaId]);
      await worker.runOnce();
      assert.equal((await store.load(b8.sagaId)).state, 'SUCCEEDED');

      // Boundary 9: Pre-commit local application failure -> local TX rolled back, provider SUCCEEDED preserved, recovery reconciles
      const b9 = await store.begin('cb9-precommit', 900, 'clean');
      const c9 = await store.operations.authorizeAndClaim({ sagaId: b9.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'cb9-w' });
      const sub9 = await rail.submitPaymentAsync('ord_9', 900, 'cb9-precommit');
      await assert.rejects(
        () => store.operations.finalizeWithFence({
          operationId: c9.operation.operationId,
          fencingToken: c9.operation.fencingToken,
          leaseOwner: 'cb9-w',
          sagaId: b9.sagaId,
          expectedVersion: c9.version,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: (e) => {
            e.paymentId = sub9.paymentId;
            e.external.status = 'SUCCEEDED';
            e.commitLedger();
            throw new Error('INJECTED_APP_BEFORE_COMMIT');
          }
        }),
        /INJECTED_APP_BEFORE_COMMIT/
      );
      assert.equal((await store.load(b9.sagaId)).state, 'CREATED');
      await iso.pool.query(`UPDATE payment_operations SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [b9.sagaId]);
      await worker.runOnce();
      assert.equal((await store.load(b9.sagaId)).state, 'SUCCEEDED');

      // Global independent oracle check across all 8 scenarios above
      const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  test('s4 crash-matrix boundary 6, 11 & 12: genuine SIGKILL after provider payment AND refund commit recover via surviving replica', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const p1 = await freePort();
    const p2 = await freePort();
    const victim = await startReplica(p1, iso.connectionString, {
      REPLICA_ID: 's4-victim',
      RECOVERY_WORKER_ENABLED: 'false',
      SAGA_DEBUG_PHASES: '1',
      SAGA_HOLD_AFTER_PROVIDER_MS: '1500'
    });
    const survivor = await startReplica(p2, iso.connectionString, {
      REPLICA_ID: 's4-survivor',
      RECOVERY_WORKER_ENABLED: 'true',
      RECOVERY_INTERVAL_MS: '60',
      RECOVERY_LEASE_MS: '300'
    });
    try {
      // Genuine SIGKILL after external payment commit (Boundary 6)
      const begun = await fetch(`http://127.0.0.1:${p1}/api/begin`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ idempotencyKey: 's4-sigkill-pay', amount: 1111, scenario: 'clean' })
      }).then(r => r.json());

      const killed = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('timeout waiting PHASE:AFTER_PROVIDER_COMMIT')), 6000);
        const interval = setInterval(() => {
          if (victim.getStdout().includes(`PHASE:AFTER_PROVIDER_COMMIT:${begun.sagaId}`)) {
            clearInterval(interval);
            clearTimeout(timer);
            try { victim.child.kill('SIGKILL'); } catch {}
            resolve();
          }
        }, 20);
      });
      const req = fetch(`http://127.0.0.1:${p1}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: begun.sagaId })
      }).catch(() => {});

      await killed;
      await once(victim.child, 'exit');
      await req;

      const deadline = Date.now() + 7000;
      let st = null;
      while (Date.now() < deadline) {
        const r = await iso.pool.query('SELECT state FROM sagas WHERE saga_id = $1', [begun.sagaId]);
        if (r.rows[0].state === 'SUCCEEDED') { st = 'SUCCEEDED'; break; }
        await new Promise(r => setTimeout(r, 60));
      }
      assert.equal(st, 'SUCCEEDED', 'surviving replica must settle interrupted SIGKILL charge');

      // Boundary 11: Retry /api/attempt after application COMMIT (simulates lost HTTP response) returns idempotent SUCCEEDED
      const replay = await fetch(`http://127.0.0.1:${p2}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: begun.sagaId })
      }).then(r => r.json());
      assert.equal(replay.state, 'SUCCEEDED');
      assert.equal(replay.ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);

      // Boundary 12: Genuine interruption AFTER provider refund commit recovers to REFUNDED with 1 REFUND ledger entry
      const refBeg = await fetch(`http://127.0.0.1:${p2}/api/begin`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ idempotencyKey: 's4-sigkill-ref', amount: 2222, scenario: 'clean' })
      }).then(r => r.json());
      await fetch(`http://127.0.0.1:${p2}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: refBeg.sagaId })
      });

      // Spawn a victim-refund process that executes refundPaymentAsync directly via PostgresProviderRail then SIGKILLs before local finalize!
      const refCrashChild = spawn(process.execPath, ['-e', `
        const { PostgresStore } = require('./src/persistence/postgres-store');
        const { PostgresProviderRail } = require('./src/rail-durable');
        (async () => {
          const r = new PostgresProviderRail({ connectionString: process.env.DB });
          const s = new PostgresStore({ connectionString: process.env.DB }, r);
          await s.init();
          const loaded = await s.load(process.env.SID);
          await s.operations.authorizeAndClaim({ sagaId: process.env.SID, operationType: 'REFUND', idempotencyKey: loaded.idempotencyKey + ':refund', leaseOwner: 'victim-ref', leaseMs: 100 });
          await r.refundPaymentAsync(loaded.paymentId, loaded.amount, loaded.idempotencyKey);
          process.kill(process.pid, 'SIGKILL');
        })();
      `], { cwd: path.join(__dirname, '..'), env: { ...process.env, DB: iso.connectionString, SID: refBeg.sagaId } });
      await once(refCrashChild, 'exit');

      // Surviving replica drains expired REFUND lease without double-refunding!
      const refDeadline = Date.now() + 7000;
      let refState = null;
      while (Date.now() < refDeadline) {
        const r = await iso.pool.query('SELECT state FROM sagas WHERE saga_id = $1', [refBeg.sagaId]);
        if (r.rows[0].state === 'REFUNDED') { refState = 'REFUNDED'; break; }
        await new Promise(r => setTimeout(r, 60));
      }
      assert.equal(refState, 'REFUNDED', 'surviving replica must reconcile interrupted provider REFUND commit');

      const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));
    } finally {
      await stopReplica(victim.child);
      await stopReplica(survivor.child);
      await iso.cleanup();
    }
  });

  test('s4 boundary 10 (Section 18 ambiguous COMMIT): BOTH committed-ACK-lost AND rolled-back COMMIT converge safely on payment & refund', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();
      const worker = new RecoveryWorker({
        workerId: 'w-amb18',
        coordinator: store.operations,
        store,
        rail,
        leaseMs: 250,
        baseBackoffMs: 20
      });

      // Case 10a: Server COMMIT SUCCEEDED, client response lost (commitAmbiguous = true)!
      const sCommitOk = await store.begin('amb-10a', 555, 'clean');
      const c10a = await store.operations.authorizeAndClaim({ sagaId: sCommitOk.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'amb-w1', leaseMs: 200 });
      const p10a = await rail.submitPaymentAsync('ord_10a', 555, 'amb-10a');
      const realConnect = store.operations.pool.connect.bind(store.operations.pool);
      store.operations.pool.connect = async () => {
        const client = await realConnect();
        const origQuery = client.query.bind(client);
        client.query = async (sql, params) => {
          const res = await origQuery(sql, params);
          if (typeof sql === 'string' && sql.trim() === 'COMMIT') {
            client.query = origQuery;
            const err = new Error('Connection terminated after COMMIT response lost');
            err.code = '57P01';
            throw err;
          }
          return res;
        };
        return client;
      };
      await assert.rejects(
        () => store.operations.finalizeWithFence({
          operationId: c10a.operation.operationId,
          fencingToken: c10a.operation.fencingToken,
          leaseOwner: 'amb-w1',
          sagaId: sCommitOk.sagaId,
          expectedVersion: c10a.version,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: (e) => { e.paymentId = p10a.paymentId; e.external.status = 'SUCCEEDED'; e.commitLedger(); }
        }),
        err => err.commitAmbiguous === true
      );
      store.operations.pool.connect = realConnect;
      // Authoritative state inspection shows it ACTUALLY committed; retry is an idempotent no-op!
      const loaded10a = await store.load(sCommitOk.sagaId);
      assert.equal(loaded10a.state, 'SUCCEEDED');
      const replay10a = await store.operations.executeHttpAttempt(sCommitOk.sagaId, 'amb-replay');
      assert.equal(replay10a.ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);

      // Case 10b: COMMIT DID NOT commit (aborted/rolled back before commit), commitAmbiguous = true -> recovery finishes it!
      const sCommitFail = await store.begin('amb-10b', 666, 'clean');
      const c10b = await store.operations.authorizeAndClaim({ sagaId: sCommitFail.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'amb-w2', leaseMs: 120 });
      const p10b = await rail.submitPaymentAsync('ord_10b', 666, 'amb-10b');
      store.operations.pool.connect = async () => {
        const client = await realConnect();
        const origQuery = client.query.bind(client);
        client.query = async (sql, params) => {
          if (typeof sql === 'string' && sql.trim() === 'COMMIT') {
            await origQuery('ROLLBACK');
            client.query = origQuery;
            const err = new Error('Connection lost before COMMIT completed');
            err.code = '08006';
            throw err;
          }
          return origQuery(sql, params);
        };
        return client;
      };
      await assert.rejects(
        () => store.operations.finalizeWithFence({
          operationId: c10b.operation.operationId,
          fencingToken: c10b.operation.fencingToken,
          leaseOwner: 'amb-w2',
          sagaId: sCommitFail.sagaId,
          expectedVersion: c10b.version,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: (e) => { e.paymentId = p10b.paymentId; e.external.status = 'SUCCEEDED'; e.commitLedger(); }
        }),
        err => err.commitAmbiguous === true
      );
      store.operations.pool.connect = realConnect;
      assert.equal((await store.load(sCommitFail.sagaId)).state, 'CREATED');
      await iso.pool.query(`UPDATE payment_operations SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [sCommitFail.sagaId]);
      await worker.runOnce();
      assert.equal((await store.load(sCommitFail.sagaId)).state, 'SUCCEEDED');

      // Case 10c: Refund ambiguous COMMIT (ACK lost after COMMIT) leaves exactly 1 REFUND entry
      const c10cRef = await store.operations.authorizeAndClaim({ sagaId: sCommitOk.sagaId, operationType: 'REFUND', idempotencyKey: 'amb-10a:refund', leaseOwner: 'amb-ref-w', leaseMs: 120 });
      const r10c = await rail.refundPaymentAsync(p10a.paymentId, 555, 'amb-10a');
      store.operations.pool.connect = async () => {
        const client = await realConnect();
        const origQuery = client.query.bind(client);
        client.query = async (sql, params) => {
          const res = await origQuery(sql, params);
          if (typeof sql === 'string' && sql.trim() === 'COMMIT') {
            client.query = origQuery;
            const err = new Error('TCP drop after REFUND COMMIT');
            err.code = '57P01';
            throw err;
          }
          return res;
        };
        return client;
      };
      await assert.rejects(
        () => store.operations.finalizeWithFence({
          operationId: c10cRef.operation.operationId,
          fencingToken: c10cRef.operation.fencingToken,
          leaseOwner: 'amb-ref-w',
          sagaId: sCommitOk.sagaId,
          expectedVersion: 2,
          finalOpStatus: 'SUCCEEDED',
          providerPaymentId: p10a.paymentId,
          providerRefundId: r10c.refundId,
          mutateEngine: (e) => { e._finishCompensation({ status: 'REFUNDED' }); }
        }),
        err => err.commitAmbiguous === true
      );
      store.operations.pool.connect = realConnect;
      assert.equal((await store.load(sCommitOk.sagaId)).state, 'REFUNDED');

      const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  test('s4 regression: concurrent clean and crash_after_success requests sharing PostgresProviderRail never bleed _failMode across awaits', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString, poolMax: 8 });
    const store = new PostgresStore({ connectionString: iso.connectionString, max: 8 }, rail);
    try {
      await store.init();
      const jobs = [];
      for (let i = 0; i < 20; i++) {
        const scenario = (i % 2 === 0) ? 'crash_after_success' : 'clean';
        const b = await store.begin(`fm-race-${i}`, 300 + i, scenario);
        jobs.push({ idx: i, scenario, sagaId: b.sagaId });
      }
      const results = await Promise.all(
        jobs.map(j => store.operations.executeHttpAttempt(j.sagaId, `fm-w-${j.idx}`))
      );
      for (let i = 0; i < jobs.length; i++) {
        if (jobs[i].scenario === 'clean') {
          assert.equal(results[i].state, 'SUCCEEDED', `clean job ${i} must never receive EXTERNAL_UNKNOWN due to shared rail._failMode`);
        } else {
          assert.equal(results[i].state, 'EXTERNAL_UNKNOWN');
        }
      }
      assert.equal(rail._failMode, 'none');
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });
}
