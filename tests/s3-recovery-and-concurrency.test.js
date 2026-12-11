const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const path = require('path');

const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { RecoveryWorker } = require('../src/recovery/worker');
const { verifyGlobalDatabaseInvariants, verifySagaPersistedInvariants } = require('../src/recovery/oracle');
const { Telemetry, redactValue } = require('../src/telemetry');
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
      WEBHOOK_SECRET: 's3-wh-secret',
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
    if (child.exitCode !== null) throw new Error(`replica exited early: ${stderr}\n${stdout}`);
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
  await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 3500))]);
  if (child.exitCode === null) {
    try { child.kill('SIGKILL'); } catch {}
    await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 1000))]);
  }
}

test('s3 telemetry: redactValue strips secrets, webhook headers, and postgres credentials cleanly', () => {
  const redacted = redactValue({
    authorization: 'Bearer tok_123',
    'x-webhook-signature': 'deadbeef',
    apiKey: 'secret-key',
    url: 'postgres://user_a:super_secret_pw@db.internal:5432/prod'
  });
  assert.equal(redacted.authorization, '[REDACTED]');
  assert.equal(redacted['x-webhook-signature'], '[REDACTED]');
  assert.equal(redacted.apiKey, '[REDACTED]');
  assert.equal(redacted.url, 'postgres://user_a:[REDACTED]@db.internal:5432/prod');

  const tel = new Telemetry({ replicaId: 'rep-test', silent: true });
  tel.recordHttpStatus(200);
  tel.recordHttpStatus(409);
  tel.recordHttpStatus(503);
  tel.recordRecoveryLatency(42);
  const prom = tel.toPrometheusText();
  assert.match(prom, /saga_http_requests_total\{replica="rep-test"\} 3/);
  assert.match(prom, /saga_http_errors_total\{replica="rep-test"\} 2/);
  assert.match(prom, /saga_recovery_latency_ms_max\{replica="rep-test"\} 42/);
});

if (!pgUrl) {
  test('s3 recovery & concurrency tests require TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('s3 recovery: two workers claim disjoint batches via SKIP LOCKED and never touch never-authorized or PENDING/DENIED sagas', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rA = new PostgresProviderRail({ connectionString: iso.connectionString });
    const sA = new PostgresStore({ connectionString: iso.connectionString }, rA);
    const rB = new PostgresProviderRail({ connectionString: iso.connectionString });
    const sB = new PostgresStore({ connectionString: iso.connectionString }, rB);
    try {
      await sA.init();
      await sB.init();

      // 8 authorized interrupted operations
      const authorizedIds = [];
      for (let i = 0; i < 8; i++) {
        const { sagaId } = await sA.begin(`skip-auth-${i}`, 500 + i, 'clean');
        authorizedIds.push(sagaId);
        await sA.operations.ensureOperation({ sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });
      }

      // 1 never-authorized CREATED saga (no payment_operations row)
      const neverAuth = await sA.begin('never-authorized-created', 999, 'clean');

      // 1 PENDING review saga & 1 DENIED review saga (even if an operation row somehow existed)
      const pendingRev = await sA.begin('review-pending', 888, 'clean', {
        review: { status: 'PENDING', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] }
      });
      await sA.operations.ensureOperation({ sagaId: pendingRev.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });

      const deniedRev = await sA.begin('review-denied', 777, 'clean', {
        review: { status: 'DENIED', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] }
      });
      await sA.operations.ensureOperation({ sagaId: deniedRev.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });

      // Barrier ensures simultaneous SKIP LOCKED batch claims
      const [batchA, batchB] = await Promise.all([
        sA.operations.claimRecoveryBatch({ workerId: 'worker-A', batchSize: 4, leaseMs: 5000 }),
        sB.operations.claimRecoveryBatch({ workerId: 'worker-B', batchSize: 4, leaseMs: 5000 })
      ]);
      const claimedA = new Set(batchA.map(x => x.sagaId));
      const claimedB = new Set(batchB.map(x => x.sagaId));
      assert.equal(claimedA.size, 4);
      assert.equal(claimedB.size, 4);
      for (const id of claimedA) assert.equal(claimedB.has(id), false, 'disjoint SKIP LOCKED claim');
      assert.equal(claimedA.has(neverAuth.sagaId), false);
      assert.equal(claimedA.has(pendingRev.sagaId), false);
      assert.equal(claimedA.has(deniedRev.sagaId), false);

      // Run full workers to settle remaining and assert independent DB oracle
      await sA.operations.scheduleRetryOrEscalate({ operationId: batchA[0].operationId, fencingToken: batchA[0].fencingToken, leaseOwner: 'worker-A', nextStatus: 'AUTHORIZED', backoffMs: 0 });
      const wA = new RecoveryWorker({ workerId: 'worker-A', coordinator: sA.operations, store: sA, rail: rA, leaseMs: 100 });
      const wB = new RecoveryWorker({ workerId: 'worker-B', coordinator: sB.operations, store: sB, rail: rB, leaseMs: 100 });
      // Reset active leases quickly for deterministic tick
      await iso.pool.query('UPDATE payment_operations SET lease_owner = NULL, lease_expires_at = NULL WHERE status = $1', ['CLAIMED']);
      await Promise.all([wA.runOnce(), wB.runOnce()]);

      for (const id of authorizedIds) {
        const snap = await sA.getSnapshot(id);
        assert.equal(snap.state, 'SUCCEEDED');
        assert.equal(snap.ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);
      }
      assert.equal((await sA.getSnapshot(neverAuth.sagaId)).state, 'CREATED');
      assert.equal((await sA.getSnapshot(pendingRev.sagaId)).state, 'CREATED');
      assert.equal((await sA.getSnapshot(deniedRev.sagaId)).state, 'CREATED');

      const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));
    } finally {
      await sA.close();
      await sB.close();
      await rA.close();
      await rB.close();
      await iso.cleanup();
    }
  });

  test('s3 fencing: stale worker waking after lease expiry is rejected without overwriting newer worker outcome', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const r1 = new PostgresProviderRail({ connectionString: iso.connectionString });
    const s1 = new PostgresStore({ connectionString: iso.connectionString }, r1);
    const r2 = new PostgresProviderRail({ connectionString: iso.connectionString });
    const s2 = new PostgresStore({ connectionString: iso.connectionString }, r2);
    try {
      await s1.init();
      await s2.init();

      const { sagaId } = await s1.begin('fence-race-1', 1500, 'clean');
      await s1.operations.ensureOperation({ sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });

      let releaseSlowWorker;
      let slowReachedHook;
      const slowHookPromise = new Promise(res => { slowReachedHook = res; });
      const gatePromise = new Promise(res => { releaseSlowWorker = res; });

      const w1 = new RecoveryWorker({
        workerId: 'slow-worker-1',
        coordinator: s1.operations,
        store: s1,
        rail: r1,
        leaseMs: 120,
        onBeforeFinalize: async () => {
          slowReachedHook();
          await gatePromise;
        }
      });
      const w2 = new RecoveryWorker({
        workerId: 'fast-worker-2',
        coordinator: s2.operations,
        store: s2,
        rail: r2,
        leaseMs: 2000
      });

      const run1Promise = w1.runOnce();
      await slowReachedHook;
      // Wait for lease to expire deterministically in DB
      await iso.pool.query('UPDATE payment_operations SET lease_expires_at = NOW() - INTERVAL \'1 second\' WHERE saga_id = $1', [sagaId]);

      const run2Res = await w2.runOnce();
      assert.equal(run2Res.claimed, 1);
      const afterW2 = await s2.getVersionedSnapshot(sagaId);
      assert.equal(afterW2.snapshot.state, 'SUCCEEDED');
      assert.equal(afterW2.version, 2);

      // Wake stale worker 1 -> must fail stale-lease fencing without changing version or double-debiting
      releaseSlowWorker();
      await run1Promise;

      const finalCheck = await verifySagaPersistedInvariants(iso.pool, sagaId);
      assert.equal(finalCheck.ok, true);
      assert.equal(finalCheck.version, 2);
      assert.equal(finalCheck.providerChargeCount, 1);
      assert.equal(finalCheck.ledgerDebitCount, 1);
      const opRows = await s2.operations.listOperationsBySaga(sagaId);
      assert.equal(opRows[0].fencingToken, 2);
      assert.equal(opRows[0].status, 'SUCCEEDED');
    } finally {
      await s1.close();
      await s2.close();
      await r1.close();
      await r2.close();
      await iso.cleanup();
    }
  });

  test('s3 safety: review denial during flight fences sleeping recovery worker; exhausted ops escalate to MANUAL_REVIEW', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const r = new PostgresProviderRail({ connectionString: iso.connectionString });
    const s = new PostgresStore({ connectionString: iso.connectionString }, r);
    try {
      await s.init();

      // Part A: Sleeping worker interrupted by review denial cannot finalize SUCCEEDED
      const { sagaId: denyId } = await s.begin('deny-mid-flight', 1100, 'clean', {
        review: { status: 'APPROVED', source: 'RISK', flag: 'LOW_RISK', requirements: [] }
      });
      const op = await s.operations.ensureOperation({ sagaId: denyId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });
      const claim = await s.operations.authorizeAndClaim({
        sagaId: denyId, operationType: 'PAYMENT_SUBMIT', idempotencyKey: 'deny-mid-flight', leaseOwner: 'worker-sleep'
      });

      // Operator denies before worker commits
      const loaded = await s.load(denyId);
      loaded.review = { status: 'DENIED', resolvedBy: 'human', resolvedAt: new Date().toISOString() };
      loaded._transition('FAILED', 'human denied');
      await s.save(loaded, loaded._expectedVersion);
      await s.operations.cancelOperationsForReviewDenial(denyId);

      await assert.rejects(
        () => s.operations.finalizeWithFence({
          operationId: claim.operation.operationId,
          fencingToken: claim.operation.fencingToken,
          leaseOwner: 'worker-sleep',
          sagaId: denyId,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: (e) => e.commitLedger()
        }),
        err => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
      );
      assert.equal((await s.getSnapshot(denyId)).state, 'FAILED');

      // Part B: Exhausted max_attempts escalates to MANUAL_REVIEW automatically on next claim sweep
      const { sagaId: exId } = await s.begin('exhaust-op', 600, 'clean');
      const exOp = await s.operations.ensureOperation({
        sagaId: exId, operationType: 'PAYMENT_SUBMIT', status: 'EXTERNAL_UNKNOWN', maxAttempts: 2, attemptCount: 2
      });
      const worker = new RecoveryWorker({ workerId: 'esc-worker', coordinator: s.operations, store: s, rail: r });
      await worker.runOnce();
      const updatedOp = await s.operations.getOperation(exOp.operationId);
      assert.equal(updatedOp.status, 'MANUAL_REVIEW');
      assert.equal((await s.getSnapshot(exId)).state, 'CREATED');
    } finally {
      await s.close();
      await r.close();
      await iso.cleanup();
    }
  });

  test('s3 refund recovery: crash after provider refund commit, retry after confirmed failure, and concurrent compensate calls produce 1 refund', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    let injectRefundCrash = true;
    const r = new PostgresProviderRail({
      connectionString: iso.connectionString,
      onAfterExternalCommit: async ({ phase }) => {
        if (phase === 'refund' && injectRefundCrash) {
          throw new Error('CRASH_AFTER_EXTERNAL_REFUND_COMMIT');
        }
      }
    });
    const s = new PostgresStore({ connectionString: iso.connectionString }, r);
    try {
      await s.init();
      const worker = new RecoveryWorker({ workerId: 'ref-worker', coordinator: s.operations, store: s, rail: r, leaseMs: 100 });

      // Case 1: Crash right after external refund commits -> recovery finds provider_sim.refunds and finalizes REFUNDED once
      const b1 = await s.begin('ref-crash-1', 2100, 'clean');
      await s.operations.executeHttpAttempt(b1.sagaId, 'api-1');
      await assert.rejects(() => s.operations.executeHttpCompensate(b1.sagaId, 'refund', 'api-1'), /CRASH_AFTER_EXTERNAL_REFUND_COMMIT/);

      injectRefundCrash = false;
      await iso.pool.query('UPDATE payment_operations SET lease_owner = NULL, lease_expires_at = NULL WHERE saga_id = $1', [b1.sagaId]);
      await worker.runOnce();
      const snap1 = await s.getSnapshot(b1.sagaId);
      assert.equal(snap1.state, 'REFUNDED');
      assert.equal(snap1.ledger.debit, 0);

      // Case 2: Confirmed refund failure keeps COMPENSATING (never marks complete), retry succeeds when provider clears
      const b2 = await s.begin('ref-retry-2', 1300, 'clean');
      await s.operations.executeHttpAttempt(b2.sagaId, 'api-1');
      r._refundFailMode = 'refund_failure';
      const failedComp = await s.operations.executeHttpCompensate(b2.sagaId, 'refund fail', 'api-1');
      assert.equal(failedComp.state, 'COMPENSATING');
      assert.equal(failedComp.ledger.entries.filter(e => e.kind === 'REFUND').length, 0);

      r._refundFailMode = 'none';
      const retriedComp = await s.operations.executeHttpCompensate(b2.sagaId, 'retry refund', 'api-1', { retryExisting: true });
      assert.equal(retriedComp.state, 'REFUNDED');
      assert.equal(retriedComp.ledger.debit, 0);

      // Duplicate manual compensate cannot create second refund
      const dupComp = await s.operations.executeHttpCompensate(b2.sagaId, 'dup', 'api-1');
      assert.equal(dupComp.state, 'REFUNDED');

      const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));
    } finally {
      await s.close();
      await r.close();
      await iso.cleanup();
    }
  });

  test('s3 webhooks multi-replica: concurrent duplicate delivery, conflicting payload hash 409, and terminal out-of-order rejection', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const portA = await freePort();
    const portB = await freePort();
    const repA = await startReplica(portA, iso.connectionString, { REPLICA_ID: 'replica-a' });
    const repB = await startReplica(portB, iso.connectionString, { REPLICA_ID: 'replica-b' });
    const baseA = `http://127.0.0.1:${portA}`;
    const baseB = `http://127.0.0.1:${portB}`;
    try {
      const begun = await (await fetch(`${baseA}/api/begin`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ idempotencyKey: 'wh-multi-1', amount: 1600, scenario: 'crash_after_success' })
      })).json();
      const att = await (await fetch(`${baseB}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: begun.sagaId })
      })).json();
      assert.equal(att.state, 'EXTERNAL_UNKNOWN');

      // Deliver SAME eventId + payload simultaneously to Replica A & Replica B
      const rawOk = JSON.stringify({ eventId: 'evt_race_same', providerPaymentId: att.providerPaymentId, status: 'SUCCEEDED', amount: 1600 });
      const sigOk = sign('s3-wh-secret', rawOk);
      const [rA, rB] = await Promise.all([
        fetch(`${baseA}/webhooks/payment`, { method: 'POST', headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sigOk }, body: rawOk }),
        fetch(`${baseB}/webhooks/payment`, { method: 'POST', headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sigOk }, body: rawOk })
      ]);
      assert.equal(rA.status, 200);
      assert.equal(rB.status, 200);
      const jA = await rA.json();
      const jB = await rB.json();
      assert.equal([jA.applied, jB.applied].filter(Boolean).length, 1);

      // Same eventId with DIFFERENT conflicting payload -> 409 EVENT_PAYLOAD_CONFLICT
      const rawConflict = JSON.stringify({ eventId: 'evt_race_same', providerPaymentId: att.providerPaymentId, status: 'FAILED', amount: 1600 });
      const rConf = await fetch(`${baseA}/webhooks/payment`, {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sign('s3-wh-secret', rawConflict) }, body: rawConflict
      });
      assert.equal(rConf.status, 409);
      assert.equal((await rConf.json()).error, 'EVENT_PAYLOAD_CONFLICT');

      // Delayed failure after SUCCEEDED does NOT regress state
      const rawLateFail = JSON.stringify({ eventId: 'evt_late_fail', providerPaymentId: att.providerPaymentId, status: 'FAILED', amount: 1600 });
      const rLate = await fetch(`${baseB}/webhooks/payment`, {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sign('s3-wh-secret', rawLateFail) }, body: rawLateFail
      });
      assert.equal(rLate.status, 200);
      assert.equal((await rLate.json()).applied, false);

      // Verify metrics endpoint & replica headers
      assert.equal(rA.headers.get('x-replica-id'), 'replica-a');
      assert.equal(rB.headers.get('x-replica-id'), 'replica-b');
      const mRes = await fetch(`${baseA}/api/metrics`);
      assert.equal(mRes.status, 200);
      assert.equal((await mRes.json()).replicaId, 'replica-a');

      const oracle = await verifySagaPersistedInvariants(iso.pool, begun.sagaId);
      assert.equal(oracle.ok, true, JSON.stringify(oracle.violations));
      assert.equal(oracle.state, 'SUCCEEDED');
    } finally {
      await stopReplica(repA.child);
      await stopReplica(repB.child);
      await iso.cleanup();
    }
  });

  test('s3 direct-coordinator guards: active lease exclusion, SQL-level review exclusion, and direct authorizeAndClaim block', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const r = new PostgresProviderRail({ connectionString: iso.connectionString });
    const s = new PostgresStore({ connectionString: iso.connectionString }, r);
    try {
      await s.init();

      // PG_M07: Active non-expired lease must NOT be reclaimed by claimRecoveryBatch
      const { sagaId: leaseId } = await s.begin('active-lease-lock', 500, 'clean');
      await s.operations.ensureOperation({ sagaId: leaseId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });
      const firstClaim = await s.operations.claimRecoveryBatch({ workerId: 'holder-1', batchSize: 5, leaseMs: 10000 });
      assert.equal(firstClaim.length, 1);
      const secondClaim = await s.operations.claimRecoveryBatch({ workerId: 'stealer-2', batchSize: 5, leaseMs: 10000 });
      assert.equal(secondClaim.length, 0, 'active non-expired lease must not be claimed by another worker');

      // PG_M09 & PG_M10: PENDING and DENIED review sagas excluded in SQL claim AND rejected directly by authorizeAndClaim
      const pRev = await s.begin('sql-pending-guard', 600, 'clean', {
        review: { status: 'PENDING', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] }
      });
      await s.operations.ensureOperation({ sagaId: pRev.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });
      const dRev = await s.begin('sql-denied-guard', 600, 'clean', {
        review: { status: 'DENIED', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] }
      });
      await s.operations.ensureOperation({ sagaId: dRev.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });

      const sqlClaimed = await s.operations.claimRecoveryBatch({ workerId: 'rev-scanner', batchSize: 10, leaseMs: 5000 });
      assert.equal(sqlClaimed.length, 0, 'claimRecoveryBatch SQL must never select PENDING or DENIED review operations');

      await assert.rejects(
        () => s.operations.authorizeAndClaim({ sagaId: pRev.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'bypass-try' }),
        err => err.code === 'REVIEW_GATE_BLOCKED'
      );
      await assert.rejects(
        () => s.operations.authorizeAndClaim({ sagaId: dRev.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'bypass-try' }),
        err => err.code === 'REVIEW_GATE_BLOCKED'
      );

      // PG_M13: Even if a worker claimed before DENIED via store.save (without cancelOperationsForReviewDenial), finalizeWithFence rejects DENIED
      const revMid = await s.begin('sql-denied-mid', 600, 'clean', {
        review: { status: 'APPROVED', source: 'RISK', flag: 'LOW_RISK', requirements: [] }
      });
      const claimedMid = await s.operations.authorizeAndClaim({ sagaId: revMid.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'mid-w' });
      const loadedMid = await s.load(revMid.sagaId);
      loadedMid.review.status = 'DENIED';
      await s.save(loadedMid, loadedMid._expectedVersion);
      await assert.rejects(
        () => s.operations.finalizeWithFence({
          operationId: claimedMid.operation.operationId,
          fencingToken: claimedMid.operation.fencingToken,
          leaseOwner: 'mid-w',
          sagaId: revMid.sagaId,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: (e) => e.commitLedger()
        }),
        err => err.code === 'REVIEW_GATE_BLOCKED'
      );
    } finally {
      await s.close();
      await r.close();
      await iso.cleanup();
    }
  });
}
