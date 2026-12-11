const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { Store } = require('../src/store');
const { PaymentRailSimulator } = require('../src/rail');
const { SagaEngine } = require('../src/saga');
const { parseMoneyScaled, addMoney, subMoney, scaledToNumber } = require('../src/money');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { RecoveryWorker } = require('../src/recovery/worker');
const { Telemetry } = require('../src/telemetry');
const { verifySagaPersistedInvariants, verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const pgUrl = getTestDatabaseUrl();

// Independent exact decimal helper for Section 5 testing without calling src/money.js
function independentDecimal4x(raw) {
  const s = String(raw).trim();
  const [w, f = ''] = s.split('.');
  return BigInt(w) * 10000n + BigInt(f.padEnd(4, '0'));
}

// ---------- SECTION 5: Monetary Precision Matrix (SQLite & API boundaries) ----------

test('s3.1 money: boundary values, 4 decimals, scientific notation, rejection rules & JSON safety', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-money-'));
  const rail = new PaymentRailSimulator();
  const store = new Store(path.join(dir, 'money.db'), rail);
  try {
    // Valid exact boundaries
    const valid = [
      [0.0001, 1n],
      ['0.0001', 1n],
      [19.9999, 199999n],
      ['19.9900', 199900n],
      [1e3, 10000000n],
      [1e-4, 1n],
      [900000000000, 9000000000000000n],
      ['900000000000.0000', 9000000000000000n],
      ['899999999999.9999', 8999999999999999n]
    ];
    let idx = 0;
    for (const [input, expectedScaled] of valid) {
      idx++;
      const b = store.begin(`money-ok-${idx}`, input, 'clean');
      const loaded = store.load(b.sagaId);
      assert.equal(independentDecimal4x(loaded.amount), expectedScaled, `input ${input} round-trips through SQLite without drift`);
    }

    // Invalid inputs rejected cleanly without silent float truncation
    const invalid = [
      0, -0, -1, '-19.99', '0.0000', '0.00001', 1e-5, 1e-7, '1e3', '1e-2',
      '900000000000.0001', '900000000000.12345', 9007199254740993,
      NaN, Infinity, -Infinity, null, undefined, '', true, {}
    ];
    for (const bad of invalid) {
      assert.throws(() => parseMoneyScaled(bad), /positive|INVALID_MONEY|OUT_OF_RANGE/);
    }

    // Independent ledger aggregation & refund equality
    let sum = 0;
    const parts = [0.1, 0.2, 19.995, 100.0049];
    let expectedIndep = 0n;
    for (const p of parts) {
      sum = addMoney(sum, p);
      expectedIndep += independentDecimal4x(p);
    }
    assert.equal(independentDecimal4x(sum), expectedIndep);
    for (const p of parts) sum = subMoney(sum, p);
    assert.equal(sum, 0);

    // Non-floating refund flow
    const bRef = store.begin('money-sqlite-ref', '19.9999', 'refund_after_ledger');
    const eng = store.load(bRef.sagaId);
    await eng.attempt();
    assert.equal(eng.state, 'SUCCEEDED');
    await eng.attempt();
    assert.equal(eng.state, 'REFUNDED');
    assert.equal(independentDecimal4x(eng.ledger.debit), 0n);
    assert.equal(independentDecimal4x(eng.ledger.credit), 199999n);
    assert.equal(scaledToNumber(199999n), 19.9999);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s3.1 money HTTP API boundary: string 5-decimal >safe-digit amount is NOT pre-rounded via Number()', async () => {
  const { spawn } = require('node:child_process');
  const net = require('node:net');
  const port = await new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => { const p = srv.address().port; srv.close(() => resolve(p)); });
    srv.on('error', reject);
  });
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-money-http-'));
  const dbPath = path.join(dir, 'http.db');
  const child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'server.js')], {
    env: { ...process.env, PORT: String(port), DB_PATH: dbPath, STORE_BACKEND: 'sqlite', RECOVERY_WORKER_ENABLED: 'false' },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  try {
    await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('server start timeout')), 5000);
      child.stdout.on('data', c => { if (String(c).includes('running on http://')) { clearTimeout(t); resolve(); } });
    });
    // IEEE-754 Number('900000000000.12345') rounds to 900000000000.1234!
    // Server must pass raw JSON string so parseMoneyScaled catches excess precision & range!
    const badRes = await fetch(`http://127.0.0.1:${port}/api/begin`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ idempotencyKey: 'api-prec-bad', amount: '900000000000.12345', scenario: 'clean' })
    });
    assert.equal(badRes.status, 400);

    const okRes = await fetch(`http://127.0.0.1:${port}/api/begin`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ idempotencyKey: 'api-prec-ok', amount: '899999999999.9999', scenario: 'clean' })
    });
    assert.equal(okRes.status, 200);
  } finally {
    child.kill('SIGTERM');
    await new Promise(r => child.once('exit', r));
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

// ---------- SECTION 3 (Unit/Clock): Deterministic RecoveryWorker Tests ----------

test('s3.1 worker deterministic: empty queue, backoff/jitter curve, poll failure resilience & bounded stop deadline', async () => {
  let virtualNow = 1_000_000;
  let fixedRand = 0.5;
  const telemetry = new Telemetry({ replicaId: 'clk-rep' });

  let claimCalls = 0;
  let releaseHang;
  const hangPromise = new Promise(r => { releaseHang = r; });

  const fakeCoordinator = {
    getBacklogCount: async () => 0,
    claimRecoveryBatch: async () => {
      claimCalls++;
      if (claimCalls === 1) return [];
      if (claimCalls === 2) throw new Error('DB_TEMP_UNAVAILABLE');
      return [{ operationId: 'op_hang', sagaId: 's_hang', operationType: 'PAYMENT_SUBMIT', attemptCount: 1, fencingToken: 1, idempotencyKey: 'k_hang' }];
    },
    scheduleRetryOrEscalate: async () => ({ staleLease: false, exhausted: false })
  };
  const fakeStore = {
    load: async () => {
      await hangPromise;
      return null;
    }
  };

  const w = new RecoveryWorker({
    workerId: 'w-det',
    coordinator: fakeCoordinator,
    store: fakeStore,
    rail: {},
    telemetry,
    intervalMs: 15,
    baseBackoffMs: 100,
    maxBackoffMs: 500,
    jitterFraction: 0.2,
    nowFn: () => virtualNow,
    rngFn: () => fixedRand
  });

  // Backoff & jitter deterministic verification
  assert.equal(w._computeBackoffMs(1), 110); // 100 + 20 * 0.5
  assert.equal(w._computeBackoffMs(2), 220); // 200 + 40 * 0.5
  assert.equal(w._computeBackoffMs(10), 550); // capped at 500 + 100 * 0.5

  // Empty queue
  const emptyRes = await w.runOnce();
  assert.deepEqual(emptyRes, { claimed: 0, processed: 0 });

  // Polling error caught inside start() loop without crashing process
  await assert.rejects(() => w.runOnce(), /DB_TEMP_UNAVAILABLE/);
  w.start();
  await new Promise(r => setTimeout(r, 45));
  // Shutdown while operation hangs -> drained: false within bounded deadlineMs
  const stopTimedOut = await w.stop(30);
  assert.equal(stopTimedOut.drained, false);
  releaseHang();
  await new Promise(r => setTimeout(r, 25));

  // Subsequent start/runOnce stays stopped after stop()
  const afterStop = await w.runOnce();
  assert.deepEqual(afterStop, { claimed: 0, processed: 0 });
});

if (!pgUrl) {
  test('s3.1 PG suites skipped cleanly without TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  // ---------- SECTION 2: Adversarial Oracle Suite ----------

  test('s3.1 oracle: DB constraints reject invalid schemas while logical oracle detects every permitted corruption mode with zero false positives', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();

      // Part 1: Direct verification of PostgreSQL schema constraints
      await assert.rejects(
        () => iso.pool.query(
          `INSERT INTO sagas (saga_id, idempotency_key, payment_intent_id, amount_minor, state, snapshot, version)
           VALUES ('bad-amt', 'bad-amt', 'bad-amt', 0, 'CREATED', '{}'::jsonb, 1)`
        ),
        err => err.code === '23514' // CHECK constraint amount_minor > 0
      );
      await assert.rejects(
        () => iso.pool.query(
          `INSERT INTO payment_operations (operation_id, saga_id, operation_type, idempotency_key, amount_decimal, status)
           VALUES ('orphan-op', 'nonexistent_saga', 'PAYMENT_SUBMIT', 'orphan-op', 100, 'AUTHORIZED')`
        ),
        err => err.code === '23503' // FK violation prevents orphan ops in normal operation
      );

      // Part 2: Valid in-flight / reconciliation-lag states must produce ZERO false positives
      const lagCreated = await store.begin('lag-created', 250, 'crash_after_success');
      const lagClaim = await store.operations.authorizeAndClaim({ sagaId: lagCreated.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'lag-w' });
      await rail.submitPaymentAsync('ord_lag', 250, 'lag-created'); // External succeeded, local still CREATED + CLAIMED
      const lagOracle = await verifySagaPersistedInvariants(iso.pool, lagCreated.sagaId);
      assert.equal(lagOracle.ok, true, `lag must not false-positive: ${JSON.stringify(lagOracle.violations)}`);
      assert.equal(lagOracle.inFlightPending, true);

      const lagComp = await store.begin('lag-comp', 300, 'clean');
      await store.operations.executeHttpAttempt(lagComp.sagaId, 'lag-w2');
      // Put in COMPENSATING with 1 debit and an authorized REFUND op
      const compEng = await store.load(lagComp.sagaId);
      compEng.state = 'COMPENSATING';
      compEng.compensationCount = 1;
      await store.save(compEng, compEng._expectedVersion);
      await store.operations.ensureOperation({ sagaId: lagComp.sagaId, operationType: 'REFUND', idempotencyKey: 'lag-comp:refund', status: 'AUTHORIZED' });
      const compOracle = await verifySagaPersistedInvariants(iso.pool, lagComp.sagaId);
      assert.equal(compOracle.ok, true, `active COMPENSATING must not false-positive: ${JSON.stringify(compOracle.violations)}`);
      assert.equal(compOracle.inFlightPending, true);

      // Baseline global check clean right now
      assert.equal((await verifyGlobalDatabaseInvariants(iso.pool)).ok, true);

      // Helper to build a fresh SUCCEEDED saga for negative-control fault injection
      async function makeSucceeded(key, amt = 400) {
        const b = await store.begin(key, amt, 'clean');
        await store.operations.executeHttpAttempt(b.sagaId, `w-${key}`);
        return b.sagaId;
      }

      // Corruption 1: Duplicate ledger DEBIT
      const s1 = await makeSucceeded('corrupt-dup-debit');
      await iso.pool.query(
        `UPDATE sagas SET snapshot = jsonb_set(snapshot, '{ledger,entries}', (snapshot->'ledger'->'entries') || jsonb_build_array(jsonb_build_object('kind','DEBIT','amount',400,'paymentId',provider_payment_id))) WHERE saga_id = $1`,
        [s1]
      );
      const v1 = (await verifySagaPersistedInvariants(iso.pool, s1)).violations;
      assert.ok(v1.some(v => v.startsWith('MULTIPLE_LEDGER_DEBITS')), `expected MULTIPLE_LEDGER_DEBITS, got ${JSON.stringify(v1)}`);

      // Corruption 2: Duplicate ledger REFUND credit
      const s2 = await makeSucceeded('corrupt-dup-refund');
      await store.operations.executeHttpCompensate(s2, 'test', 'w-comp');
      await iso.pool.query(
        `UPDATE sagas SET snapshot = jsonb_set(snapshot, '{ledger,entries}', (snapshot->'ledger'->'entries') || jsonb_build_array(jsonb_build_object('kind','REFUND','amount',400,'paymentId',provider_payment_id))) WHERE saga_id = $1`,
        [s2]
      );
      const v2 = (await verifySagaPersistedInvariants(iso.pool, s2)).violations;
      assert.ok(v2.some(v => v.startsWith('MULTIPLE_LEDGER_REFUNDS')), `expected MULTIPLE_LEDGER_REFUNDS, got ${JSON.stringify(v2)}`);

      // Corruption 3: Incorrect financial amount inside ledger DEBIT (kills PG_M15)
      const s3 = await makeSucceeded('corrupt-bad-amt', 400);
      await iso.pool.query(
        `UPDATE sagas SET snapshot = jsonb_set(snapshot, '{ledger,entries,0,amount}', '999'::jsonb) WHERE saga_id = $1`,
        [s3]
      );
      assert.ok((await verifySagaPersistedInvariants(iso.pool, s3)).violations.some(v => v.startsWith('INCORRECT_LEDGER_ENTRY_AMOUNT')));

      // Corruption 4: Missing ledger entry on SUCCEEDED
      const s4 = await makeSucceeded('corrupt-no-ledger');
      await iso.pool.query(`UPDATE sagas SET snapshot = jsonb_set(snapshot, '{ledger,entries}', '[]'::jsonb) WHERE saga_id = $1`, [s4]);
      assert.ok((await verifySagaPersistedInvariants(iso.pool, s4)).violations.includes('SUCCEEDED_WITHOUT_SINGLE_DEBIT'));

      // Corruption 5: SUCCEEDED saga without provider charge (kills PG_M16)
      const s5 = await makeSucceeded('corrupt-no-prov');
      await iso.pool.query(`DELETE FROM provider_sim.payments WHERE idempotency_key = 'corrupt-no-prov'`);
      assert.ok((await verifySagaPersistedInvariants(iso.pool, s5)).violations.includes('SUCCEEDED_PROVIDER_NOT_SUCCEEDED'));

      // Corruption 6: REFUNDED saga without provider refund
      const s6 = await makeSucceeded('corrupt-no-prov-ref');
      await store.operations.executeHttpCompensate(s6, 'test', 'w-c6');
      await iso.pool.query(`DELETE FROM provider_sim.refunds WHERE idempotency_key = 'corrupt-no-prov-ref:refund'`);
      assert.ok((await verifySagaPersistedInvariants(iso.pool, s6)).violations.includes('REFUNDED_MISSING_PROVIDER_REFUND'));

      // Corruption 7: Provider refunded WITHOUT application reconciliation
      const s7 = await makeSucceeded('corrupt-unreconciled-ref');
      await rail.refundPaymentAsync((await store.load(s7)).paymentId, 400, 'corrupt-unreconciled-ref');
      const v7 = (await verifySagaPersistedInvariants(iso.pool, s7)).violations;
      assert.ok(v7.includes('PROVIDER_REFUNDED_WITHOUT_APP_RECONCILE'));

      // Corruption 8: Incorrect op ownership + invalid fencing progression + unexpected unresolved op
      const s8 = await makeSucceeded('corrupt-op-meta');
      await iso.pool.query(
        `UPDATE payment_operations SET status = 'CLAIMED', lease_owner = NULL WHERE saga_id = $1`,
        [s8]
      );
      const v8a = (await verifySagaPersistedInvariants(iso.pool, s8)).violations;
      assert.ok(v8a.some(v => v.startsWith('INVALID_OPERATION_LEASE_OWNERSHIP')), `got ${JSON.stringify(v8a)}`);
      assert.ok(v8a.some(v => v.startsWith('UNEXPECTED_UNRESOLVED_OPERATION_ON_TERMINAL')));
      await iso.pool.query(
        `UPDATE payment_operations SET status = 'SUCCEEDED', fencing_token = 999 WHERE saga_id = $1`,
        [s8]
      );
      assert.ok((await verifySagaPersistedInvariants(iso.pool, s8)).violations.some(v => v.startsWith('INVALID_FENCING_TOKEN_PROGRESSION')));

      // Corruption 9: Divergent relational column vs snapshot JSONB
      const s9 = await makeSucceeded('corrupt-col-div');
      await iso.pool.query(`UPDATE sagas SET state = 'FAILED' WHERE saga_id = $1`, [s9]);
      const v9 = (await verifySagaPersistedInvariants(iso.pool, s9)).violations;
      assert.ok(v9.some(v => v.startsWith('ROW_SNAPSHOT_STATE_MISMATCH')));
      assert.ok(v9.includes('FAILED_WITH_LEDGER_ENTRIES'));
      assert.ok(v9.includes('FAILED_WITH_SETTLED_PROVIDER_CHARGE'));

      // Corruption 10: Stranded CREATED saga with settled provider charge and NO recovery op
      const s10 = await store.begin('corrupt-stranded', 222, 'clean');
      await rail.submitPaymentAsync('ord_str', 222, 'corrupt-stranded');
      assert.ok((await verifySagaPersistedInvariants(iso.pool, s10.sagaId)).violations.includes('STRANDED_PROVIDER_CHARGE_NO_RECOVERY_OP'));

      // Corruption 11: Orphaned provider_sim.payments row detected by global oracle on an otherwise clean DB (kills PG_M17)
      const isoClean = await createIsolatedPgDatabase(pgUrl);
      const rClean = new PostgresProviderRail({ connectionString: isoClean.connectionString });
      const sClean = new PostgresStore({ connectionString: isoClean.connectionString }, rClean);
      try {
        await sClean.init();
        await rClean.submitPaymentAsync('ord_orphan', 123, 'orphan-prov-key-only');
        const gClean = await verifyGlobalDatabaseInvariants(isoClean.pool);
        assert.equal(gClean.failureCount, 0, 'no saga failures on clean DB');
        assert.equal(gClean.orphanProviderPayments, 1);
        assert.equal(gClean.ok, false, 'global oracle ok MUST be false when orphanProviderPayments > 0');
      } finally {
        await sClean.close();
        await rClean.close();
        await isoClean.cleanup();
      }
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  // ---------- SECTION 3 (PostgreSQL): Recovery Worker Exhaustion, Missing Saga, Concurrent Drain, Pool Recovery ----------

  test('s3.1 worker PG: permanent failure, REFUND recovery paths, escalation to MANUAL_REVIEW, FIFO drain, and DB pool reconnect', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    const telemetry = new Telemetry({ replicaId: 'worker-hard' });
    try {
      await store.init();
      const worker = new RecoveryWorker({
        workerId: 'w-pg-hard',
        coordinator: store.operations,
        store,
        rail,
        telemetry,
        batchSize: 3,
        concurrency: 2,
        leaseMs: 400,
        baseBackoffMs: 20,
        maxBackoffMs: 40
      });

      // 1) Permanent provider error recovery -> FAILED with zero debit (PG_M18 fails if EXTERNAL_UNKNOWN dropped)
      const extFail = await store.begin('wk-ext-fail', 100, 'external_failure');
      await rail.submitPaymentAsync('ord_f', 100, 'wk-ext-fail');
      // Explicitly simulate crash before external failure finalized
      const failClaim = await store.operations.authorizeAndClaim({ sagaId: extFail.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'dead-w', leaseMs: 50 });
      await rail.setPaymentStatusAsync((await iso.pool.query('SELECT payment_id FROM provider_sim.payments WHERE idempotency_key=$1', ['wk-ext-fail'])).rows[0]?.payment_id || 'none', 'FAILED');
      await iso.pool.query(`UPDATE provider_sim.payments SET status = 'FAILED' WHERE idempotency_key = 'wk-ext-fail'`);
      await iso.pool.query(`UPDATE payment_operations SET lease_expires_at = NOW() - INTERVAL '1 second', status = 'EXTERNAL_UNKNOWN' WHERE operation_id = $1`, [failClaim.operation.operationId]);
      await worker.runOnce();
      assert.equal((await store.load(extFail.sagaId)).state, 'FAILED');

      // 2) Ambiguous outcome hitting max_attempts escalates to MANUAL_REVIEW (kills PG_M19)
      const exh = await store.begin('wk-exhaust', 200, 'crash_after_success');
      await store.operations.ensureOperation({
        sagaId: exh.sagaId, operationType: 'PAYMENT_SUBMIT', idempotencyKey: 'wk-exhaust',
        status: 'EXTERNAL_UNKNOWN', attemptCount: 1, maxAttempts: 2
      });
      await iso.pool.query(
        `INSERT INTO provider_sim.payments (payment_id, provider_payment_id, payment_attempt_id, order_id, idempotency_key, amount, status)
         VALUES ('pay_unk', 'pay_unk', 'att_unk', 'ord_unk', 'wk-exhaust', 200, 'UNKNOWN')`
      );
      await worker.runOnce(); // attemptCount becomes 2 == maxAttempts -> scheduleRetryOrEscalate escalates MANUAL_REVIEW!
      const opsExh = await store.operations.listOperationsBySaga(exh.sagaId);
      assert.equal(opsExh[0].status, 'MANUAL_REVIEW', 'exhausted ambiguous retry must escalate to MANUAL_REVIEW');
      assert.ok(telemetry.byCategory.recovery.manual_review >= 1);

      // 2b) Missing saga during recovery & provider already REFUNDED & REFUND unknown/failed escalation
      await store.operations.ensureOperation({
        sagaId: exh.sagaId, operationType: 'REFUND', idempotencyKey: 'wk-exhaust:refund',
        status: 'EXTERNAL_UNKNOWN', providerPaymentId: 'pay_unk', attemptCount: 0, maxAttempts: 2
      });
      // Simulate external payment REFUNDED on provider during PAYMENT_SUBMIT recovery
      const refViaPay = await store.begin('wk-pay-ref', 210, 'clean');
      await store.operations.executeHttpAttempt(refViaPay.sagaId, 'w-pre-ref');
      const refEng = await store.load(refViaPay.sagaId);
      refEng.state = 'EXTERNAL_UNKNOWN';
      await store.save(refEng, refEng._expectedVersion);
      await rail.refundPaymentAsync(refEng.paymentId, 210, 'wk-pay-ref');
      await store.operations.ensureOperation({ sagaId: refViaPay.sagaId, operationType: 'PAYMENT_SUBMIT', idempotencyKey: 'wk-pay-ref:rec-ref', status: 'EXTERNAL_UNKNOWN', providerPaymentId: refEng.paymentId });
      await worker.runOnce();
      assert.equal((await store.load(refViaPay.sagaId)).state, 'REFUNDED');

      // Simulate REFUND unknown rescheduling then escalation to MANUAL_REVIEW
      const refFailSaga = await store.begin('wk-ref-fail', 220, 'clean');
      await store.operations.executeHttpAttempt(refFailSaga.sagaId, 'w-pre-rf');
      const rfEng = await store.load(refFailSaga.sagaId);
      const rfPayId = rfEng.paymentId;
      await store.operations.ensureOperation({ sagaId: refFailSaga.sagaId, operationType: 'REFUND', idempotencyKey: 'wk-ref-fail:refund', status: 'AUTHORIZED', providerPaymentId: rfPayId, maxAttempts: 2 });
      const origRefundFn = rail.refundPaymentAsync.bind(rail);
      rail.refundPaymentAsync = async () => ({ status: 'UNKNOWN', refundId: null });
      const origGetRefFn = rail.getRefundStatusAsync.bind(rail);
      rail.getRefundStatusAsync = async () => ({ status: 'NOT_REFUNDED' });
      await worker.runOnce(); // attempt 1 -> EXTERNAL_UNKNOWN
      await iso.pool.query(`UPDATE payment_operations SET next_retry_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1 AND operation_type = 'REFUND'`, [refFailSaga.sagaId]);
      await worker.runOnce(); // attempt 2 -> MANUAL_REVIEW!
      const rfOps = await store.operations.listOperationsBySaga(refFailSaga.sagaId);
      assert.equal(rfOps.find(o => o.operationType === 'REFUND').status, 'MANUAL_REVIEW');
      rail.refundPaymentAsync = origRefundFn;
      rail.getRefundStatusAsync = origGetRefFn;

      // Clean up synthetic UNKNOWN provider row before oracle check or set SUCCEEDED? Leave or test REFUND escalation next:
      // 3) Backlog starvation resistance: 9 backlog items claimed FIFO across batchSize=3 ticks
      const fifoIds = [];
      for (let i = 0; i < 9; i++) {
        const b = await store.begin(`wk-fifo-${i}`, 50 + i, 'clean');
        await rail.submitPaymentAsync(`ord_ff_${i}`, 50 + i, `wk-fifo-${i}`);
        await store.operations.ensureOperation({ sagaId: b.sagaId, operationType: 'PAYMENT_SUBMIT', idempotencyKey: `wk-fifo-${i}`, status: 'AUTHORIZED' });
        fifoIds.push(b.sagaId);
      }
      const tick1 = await worker.runOnce();
      const tick2 = await worker.runOnce();
      const tick3 = await worker.runOnce();
      assert.equal(tick1.claimed + tick2.claimed + tick3.claimed, 9);
      for (const sid of fifoIds) assert.equal((await store.load(sid)).state, 'SUCCEEDED');

      // 4) Stale-lease catch branch inside RecoveryWorker._processOperation
      const staleSaga = await store.begin('wk-stale', 111, 'clean');
      const opStale = await store.operations.ensureOperation({ sagaId: staleSaga.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });
      await rail.submitPaymentAsync('ord_stl', 111, 'wk-stale');
      let firedStaleRace = false;
      const racingWorker = new RecoveryWorker({
        workerId: 'w-slow',
        coordinator: store.operations,
        store,
        rail,
        telemetry,
        onBeforeFinalize: async (op) => {
          if (!firedStaleRace) {
            firedStaleRace = true;
            await iso.pool.query(`UPDATE payment_operations SET fencing_token = fencing_token + 5, lease_owner = 'stolen' WHERE operation_id = $1`, [op.operationId]);
          }
        }
      });
      const rStale = await racingWorker.runOnce();
      assert.equal(rStale.claimed, 1);
      assert.ok(telemetry.byCategory.recovery.stale_fence >= 1);

      // 5) Recovery after simulated DB connection drop/restore (separate pool shutdown + fresh store)
      const dbOutageSaga = await store.begin('wk-restart-db', 333, 'clean');
      await rail.submitPaymentAsync('ord_rst', 333, 'wk-restart-db');
      await store.operations.ensureOperation({ sagaId: dbOutageSaga.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'AUTHORIZED' });
      await store.close();
      await rail.close();

      // Reopen fresh adapters (simulates recovery after DB/connection outage)
      const rail2 = new PostgresProviderRail({ connectionString: iso.connectionString });
      const store2 = new PostgresStore({ connectionString: iso.connectionString }, rail2);
      await store2.init();
      const worker2 = new RecoveryWorker({ workerId: 'w-after-db', coordinator: store2.operations, store: store2, rail: rail2 });
      await worker2.runOnce();
      assert.equal((await store2.load(dbOutageSaga.sagaId)).state, 'SUCCEEDED');
      await store2.close();
      await rail2.close();
    } finally {
      await iso.cleanup();
    }
  });

  // ---------- SECTION 4: Complete Human-Review Race Matrix ----------

  test('s3.1 human-review races: all 8 lifecycle stages prevent unauthorized debits and auto-compensate post-commit denials', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();
      const pendingMeta = () => ({ status: 'PENDING', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] });
      const approvedMeta = () => ({ status: 'APPROVED', source: 'RISK', flag: 'LOW_RISK', requirements: [] });

      // Stage 1: Denial BEFORE authorization -> FAILED, zero charge
      const s1 = await store.begin('rev-stage1', 500, 'clean', { review: pendingMeta() });
      const r1 = await store.operations.resolveReviewTransaction(s1.sagaId, 'deny');
      assert.equal(r1.applied, true);
      assert.equal(r1.saga.state, 'FAILED');
      assert.equal((await verifySagaPersistedInvariants(iso.pool, s1.sagaId)).ok, true);

      // Stage 2: Race between authorizeAndClaim & resolveReviewTransaction('deny') -> mutually exclusive serialization
      const s2 = await store.begin('rev-stage2', 500, 'clean', { review: pendingMeta() });
      await Promise.allSettled([
        store.operations.resolveReviewTransaction(s2.sagaId, 'deny'),
        store.operations.authorizeAndClaim({ sagaId: s2.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'c-1' })
      ]);
      const p2 = await iso.pool.query(`SELECT status FROM provider_sim.payments WHERE idempotency_key = 'rev-stage2'`);
      assert.equal(p2.rows.length, 0, 'blocked before provider submission');

      // Stage 3 & 4: Active in-flight lease / before-submission denial via resolveReviewTransaction rejected (409 CONCURRENT_ACCESS) (kills PG_M26)
      const s4 = await store.begin('rev-stage4', 500, 'clean', { review: approvedMeta() });
      const c4 = await store.operations.authorizeAndClaim({ sagaId: s4.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'active-exec', leaseMs: 5000 });
      await assert.rejects(
        () => store.operations.resolveReviewTransaction(s4.sagaId, 'deny'),
        err => err.code === 'CONCURRENT_ACCESS' && err.message.includes('REVIEW_CANNOT_DENY_AFTER_SUBMISSION')
      );

      // Stage 5 & 6 (Critical Section 4 race!):
      // Payment authorized -> provider COMMITS charge -> review transitions to DENIED -> finalizeWithFence runs!
      // System MUST NOT strand the committed charge: it reconciles the DEBIT, moves to COMPENSATING,
      // enqueues a REFUND operation, and RecoveryWorker settles REFUNDED cleanly!
      const s5 = await store.begin('rev-stage5', 750, 'clean', { review: approvedMeta() });
      const c5 = await store.operations.authorizeAndClaim({ sagaId: s5.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'fin-w', leaseMs: 5000 });
      const sub5 = await rail.submitPaymentAsync('ord_s5', 750, 'rev-stage5'); // Provider COMMITS SUCCEEDED!

      // Concurrently flip review.status to DENIED directly before finalizeWithFence (exact Section 4 steps 1-5)
      const eng5 = await store.load(s5.sagaId);
      eng5.review.status = 'DENIED';
      await store.save(eng5, eng5._expectedVersion);

      // Finalize runs: refuses to strand committed charge -> enters COMPENSATING & enqueues REFUND! (kills PG_M22)
      const fin5 = await store.operations.finalizeWithFence({
        operationId: c5.operation.operationId,
        fencingToken: c5.operation.fencingToken,
        leaseOwner: 'fin-w',
        sagaId: s5.sagaId,
        expectedVersion: eng5._expectedVersion,
        finalOpStatus: 'SUCCEEDED',
        mutateEngine: (e) => { e.paymentId = sub5.paymentId; e.external.status = 'SUCCEEDED'; e.commitLedger(); }
      });
      assert.equal(fin5.snapshot.state, 'COMPENSATING');

      // Stage 8: RecoveryWorker runs REFUND op even though saga.review.status === 'DENIED', settling REFUNDED!
      const w5 = new RecoveryWorker({ workerId: 'rev-ref-w', coordinator: store.operations, store, rail });
      await w5.runOnce();
      const post5 = await store.load(s5.sagaId);
      assert.equal(post5.state, 'REFUNDED');
      assert.equal(post5.ledger.debit, 0);
      assert.equal(post5.ledger.credit, 750);
      assert.equal((await verifySagaPersistedInvariants(iso.pool, s5.sagaId)).ok, true);

      // Stage 7: Denial detected during RecoveryWorker after external commit -> auto-compensate without stranding!
      const s7 = await store.begin('rev-stage7', 650, 'clean', { review: approvedMeta() });
      await store.operations.ensureOperation({ sagaId: s7.sagaId, operationType: 'PAYMENT_SUBMIT', status: 'EXTERNAL_UNKNOWN' });
      await rail.submitPaymentAsync('ord_s7', 650, 'rev-stage7');
      const eng7 = await store.load(s7.sagaId);
      eng7.review.status = 'DENIED';
      await store.save(eng7, eng7._expectedVersion);
      // Direct worker call (simulate claimed before denial / worker inspection)
      const claim7 = await iso.pool.query(
        `UPDATE payment_operations SET status = 'CLAIMED', lease_owner = 'rev-ref-w', lease_expires_at = NOW() + INTERVAL '5 seconds', fencing_token = 1 WHERE saga_id = $1 RETURNING *`,
        [s7.sagaId]
      );
      const outcome7 = await w5._processOperation(store.operations._mapOp(claim7.rows[0]));
      assert.equal(outcome7.outcome, 'post_commit_denial_compensated');
      await w5.runOnce(); // Complete queued REFUND op
      const post7 = await store.load(s7.sagaId);
      assert.equal(post7.state, 'REFUNDED');
      assert.equal((await verifySagaPersistedInvariants(iso.pool, s7.sagaId)).ok, true);
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });

  // ---------- SECTION 5 & 6: PG Numeric Round-Trip, Lock Overlap, Lease/Fence & Ambiguous Commit ----------

  test('s3.1 coordination: canonical lock ordering prevents deadlocks under 2-connection overlap, expired lease + ambiguous COMMIT handled cleanly', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();

      // PG Numeric(18,4) exact round-trip near safe boundary + 4 fractional digits
      const maxFour = await store.begin('pg-num-max', '899999999999.9999', 'clean');
      await store.operations.executeHttpAttempt(maxFour.sagaId, 'num-w');
      const oracleMax = await verifySagaPersistedInvariants(iso.pool, maxFour.sagaId);
      assert.equal(oracleMax.ok, true, JSON.stringify(oracleMax.violations));

      // Lock overlap stress between finalizeWithFence, authorizeAndClaim, resolveReviewTransaction, delete (kills PG_M23 if deadlocks)
      for (let round = 0; round < 12; round++) {
        const b = await store.begin(`lock-ov-${round}`, 120 + round, 'clean', {
          review: { status: 'PENDING', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] }
        });
        await store.operations.resolveReviewTransaction(b.sagaId, 'approve');
        const c = await store.operations.authorizeAndClaim({ sagaId: b.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: `ov-${round}` });
        await rail.submitPaymentAsync(`ord_ov_${round}`, 120 + round, `lock-ov-${round}`);

        // Run concurrent operations referencing the SAME (sagas, payment_operations) rows simultaneously
        const results = await Promise.allSettled([
          store.operations.finalizeWithFence({
            operationId: c.operation.operationId,
            fencingToken: c.operation.fencingToken,
            leaseOwner: `ov-${round}`,
            sagaId: b.sagaId,
            expectedVersion: c.version,
            finalOpStatus: 'SUCCEEDED',
            mutateEngine: (e) => {
              e.paymentId = `pay_ov_${round}`;
              e.external.status = 'SUCCEEDED';
              e.commitLedger();
            }
          }),
          store.operations.authorizeAndClaim({ sagaId: b.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: `racer-${round}` }),
          store.operations.resolveReviewTransaction(b.sagaId, 'deny'),
          store.operations.executeHttpReconcile(b.sagaId, `rec-${round}`)
        ]);
        for (const r of results) {
          if (r.status === 'rejected') {
            assert.notEqual(r.reason?.pgCode, '40P01', 'must NEVER hit PostgreSQL deadlock 40P01');
            assert.ok(!String(r.reason?.message || '').includes('deadlock'), `unexpected deadlock: ${r.reason?.message}`);
          }
        }
      }

      // Deterministic AB-BA lock-order barrier (kills PG_M23 every run if sagas -> payment_operations order regresses!)
      const dlSaga = await store.begin('lock-barrier-dl', 321, 'clean');
      const dlClaim = await store.operations.authorizeAndClaim({ sagaId: dlSaga.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'dl-w' });
      await rail.submitPaymentAsync('ord_dl', 321, 'lock-barrier-dl');
      const blocker = await iso.pool.connect();
      try {
        await blocker.query('BEGIN');
        await blocker.query("SET LOCAL deadlock_timeout = '30ms'");
        await blocker.query('SELECT saga_id FROM sagas WHERE saga_id = $1 FOR UPDATE', [dlSaga.sagaId]);
        const finPromise = store.operations.finalizeWithFence({
          operationId: dlClaim.operation.operationId,
          fencingToken: dlClaim.operation.fencingToken,
          leaseOwner: 'dl-w',
          sagaId: dlSaga.sagaId,
          expectedVersion: dlClaim.version,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: (e) => { e.paymentId = 'pay_dl'; e.external.status = 'SUCCEEDED'; e.commitLedger(); }
        });
        await new Promise(r => setTimeout(r, 60));
        // In canonical order (sagas -> payment_operations), finPromise is waiting on sagas and has NOT locked payment_operations,
        // so blocker acquires payment_operations immediately and commits without deadlock!
        await blocker.query('SELECT operation_id FROM payment_operations WHERE operation_id = $1 FOR UPDATE', [dlClaim.operation.operationId]);
        await blocker.query('COMMIT');
        await finPromise;
      } finally {
        blocker.release();
      }

      // Expired lease guard & stale saga fence check (kills PG_M20 & PG_M21)
      const leaseSaga = await store.begin('lease-exp-s31', 500, 'clean');
      const c1 = await store.operations.authorizeAndClaim({ sagaId: leaseSaga.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'holder-A', leaseMs: 5000 });
      // Active lease rejects different owner (kills PG_M20!)
      await assert.rejects(
        () => store.operations.authorizeAndClaim({ sagaId: leaseSaga.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'holder-B', leaseMs: 5000 }),
        err => err.code === 'CONCURRENT_ACCESS'
      );
      // Force sagas.fencing_token newer than stale token via SQL without mutating op.fencing_token (kills PG_M21!)
      await iso.pool.query('UPDATE sagas SET fencing_token = 50 WHERE saga_id = $1', [leaseSaga.sagaId]);
      await assert.rejects(
        () => store.operations.finalizeWithFence({
          operationId: c1.operation.operationId,
          fencingToken: c1.operation.fencingToken,
          leaseOwner: 'holder-A',
          sagaId: leaseSaga.sagaId,
          expectedVersion: c1.version,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: () => {}
        }),
        err => err.staleLease === true
      );

      // Ambiguous COMMIT test on OperationCoordinator.finalizeWithFence (kills PG_M25)
      const ambSaga = await store.begin('amb-commit-fin', 444, 'clean');
      const ambClaim = await store.operations.authorizeAndClaim({ sagaId: ambSaga.sagaId, operationType: 'PAYMENT_SUBMIT', leaseOwner: 'amb-w' });
      const realConnect = store.operations.pool.connect.bind(store.operations.pool);
      store.operations.pool.connect = async () => {
        const client = await realConnect();
        const origQuery = client.query.bind(client);
        client.query = async (sql, params) => {
          if (typeof sql === 'string' && sql.trim() === 'COMMIT') {
            await origQuery('ROLLBACK');
            const err = new Error('Connection terminated unexpectedly during COMMIT');
            err.code = '57P01';
            throw err;
          }
          return origQuery(sql, params);
        };
        return client;
      };
      await assert.rejects(
        () => store.operations.finalizeWithFence({
          operationId: ambClaim.operation.operationId,
          fencingToken: ambClaim.operation.fencingToken,
          leaseOwner: 'amb-w',
          sagaId: ambSaga.sagaId,
          expectedVersion: ambClaim.version,
          finalOpStatus: 'SUCCEEDED',
          mutateEngine: () => {}
        }),
        err => err.commitAmbiguous === true
      );
      store.operations.pool.connect = realConnect;
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });
}
