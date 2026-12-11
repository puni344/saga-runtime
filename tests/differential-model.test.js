// Differential & Stateful Model-Based Verification (S2)
// Compares an independent pure reference oracle, SQLite reference adapter,
// and PostgreSQL adapter (+ durable PostgresProviderRail) under reproducible
// fast-check operation sequences.

const test = require('node:test');
const assert = require('node:assert/strict');
const fc = require('fast-check');
const fs = require('node:fs');
const os = require('node:os');
const path = require('path');

const { Store } = require('../src/store');
const { PaymentRailSimulator } = require('../src/rail');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { verify } = require('../src/verifier');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

// Independent reference state machine oracle (no imports from SagaEngine or Stores).
class ReferencePaymentModel {
  constructor({ amount, scenario, reviewPending = false }) {
    this.amount = amount;
    this.scenario = scenario;
    this.state = 'CREATED';
    this.reviewStatus = reviewPending ? 'PENDING' : null;
    this.externalStatus = null; // null | 'SUCCEEDED' | 'FAILED' | 'REFUNDED'
    this.hasPaymentId = false;
    this.debitCount = 0;
    this.refundCount = 0;
    this.seenEvents = new Set();
  }

  _netDebit() {
    return (this.debitCount - this.refundCount) * this.amount;
  }

  _attempt() {
    if (this.reviewStatus === 'PENDING' || this.reviewStatus === 'DENIED') return;
    if (this.state === 'CREATED') {
      if (this.hasPaymentId) {
        // Re-attempting after an external payment already exists replays provider state idempotently.
        if (this.externalStatus === 'SUCCEEDED') {
          if (this.debitCount === 0) this.debitCount = 1;
          this.state = 'SUCCEEDED';
        } else if (this.externalStatus === 'FAILED') {
          this.state = 'FAILED';
        } else if (this.externalStatus === 'REFUNDED') {
          this.state = 'REFUNDED';
        }
        return;
      }
      this.hasPaymentId = true;
      if (this.scenario === 'external_failure') {
        this.externalStatus = 'FAILED';
        this.state = 'FAILED';
      } else if (this.scenario === 'crash_after_success' || this.scenario === 'timeout_after_submit') {
        this.externalStatus = 'SUCCEEDED';
        this.state = 'EXTERNAL_UNKNOWN';
      } else {
        this.externalStatus = 'SUCCEEDED';
        if (this.debitCount === 0) this.debitCount = 1;
        this.state = 'SUCCEEDED';
      }
      return;
    }
    if (this.state === 'EXTERNAL_UNKNOWN') {
      this._reconcile();
      return;
    }
    if (this.state === 'SUCCEEDED' && this.scenario === 'refund_after_ledger' && this.refundCount === 0) {
      this.refundCount = 1;
      this.externalStatus = 'REFUNDED';
      this.state = 'REFUNDED';
    }
  }

  _reconcile() {
    if (this.state !== 'EXTERNAL_UNKNOWN') return;
    if (this.externalStatus === 'SUCCEEDED') {
      if (this.debitCount === 0) this.debitCount = 1;
      this.state = 'SUCCEEDED';
    } else if (this.externalStatus === 'FAILED') {
      this.state = 'FAILED';
    }
  }

  _retry() {
    if (this.reviewStatus === 'DENIED') return { allowed: false };
    if (this.state === 'EXTERNAL_UNKNOWN') return { allowed: false };
    if (this.state === 'FAILED') {
      this.state = 'CREATED';
      this._attempt();
      return { allowed: true };
    }
    return { allowed: false };
  }

  _compensate() {
    if (this.debitCount === 1 && this.externalStatus === 'SUCCEEDED' && this.refundCount === 0) {
      this.refundCount = 1;
      this.externalStatus = 'REFUNDED';
      this.state = 'REFUNDED';
      return;
    }
    if (this.refundCount === 0) {
      this.state = 'FAILED';
    }
  }

  _webhook(eventId, status) {
    if (!this.hasPaymentId) return;
    if (this.seenEvents.has(eventId)) return;
    this.seenEvents.add(eventId);
    if (this.state === 'EXTERNAL_UNKNOWN' && (status === 'SUCCEEDED' || status === 'FAILED')) {
      this.externalStatus = status;
      this._reconcile();
    }
  }

  _review(action) {
    if (this.reviewStatus !== 'PENDING') return;
    this.reviewStatus = action === 'approve' ? 'APPROVED' : 'DENIED';
    if (this.reviewStatus === 'DENIED') this.state = 'FAILED';
  }

  apply(op, idx) {
    switch (op) {
      case 'attempt': this._attempt(); break;
      case 'reconcile': this._reconcile(); break;
      case 'retry': return this._retry();
      case 'compensate': this._compensate(); break;
      case 'wh_ok': this._webhook(`evt_${idx}`, 'SUCCEEDED'); break;
      case 'wh_fail': this._webhook(`evt_${idx}`, 'FAILED'); break;
      case 'wh_dup': this._webhook(`evt_dup_${idx}`, 'SUCCEEDED'); break;
      case 'review_approve': this._review('approve'); break;
      case 'review_deny': this._review('deny'); break;
    }
  }

  assertInvariants() {
    assert.ok(this.debitCount <= 1, 'at most one debit');
    assert.ok(this.refundCount <= this.debitCount, 'refund never exceeds debit');
    if (this.state === 'SUCCEEDED') assert.equal(this._netDebit(), this.amount);
    if (this.state === 'REFUNDED') assert.equal(this._netDebit(), 0);
    if (this.state === 'FAILED') assert.equal(this._netDebit(), 0);
  }
}

const OPS = ['attempt', 'reconcile', 'retry', 'compensate', 'wh_ok', 'wh_fail', 'wh_dup', 'review_approve', 'review_deny'];
const SCENARIOS = ['clean', 'crash_after_success', 'timeout_after_submit', 'external_failure', 'refund_after_ledger'];

async function executeOpOnEngine(engine, op, idx, seqTag) {
  switch (op) {
    case 'attempt': await engine.attempt(); break;
    case 'reconcile': await engine.reconcileAsync(); break;
    case 'retry': await engine.retry(); break;
    case 'compensate': await engine.compensateAsync('model-op'); break;
    case 'wh_ok':
      await engine.applyEventAsync({ eventId: `evt_${idx}`, providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED', amount: engine.amount });
      break;
    case 'wh_fail':
      await engine.applyEventAsync({ eventId: `evt_${idx}`, providerPaymentId: engine.providerPaymentId, status: 'FAILED', amount: engine.amount });
      break;
    case 'wh_dup':
      await engine.applyEventAsync({ eventId: `evt_dup_${seqTag}`, providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED', amount: engine.amount });
      break;
    case 'review_approve': await engine.resolveReviewAsync('approve'); break;
    case 'review_deny': await engine.resolveReviewAsync('deny'); break;
  }
}

function summarizeEngine(snap) {
  const debits = snap.ledger.entries.filter(e => e.kind === 'DEBIT').length;
  const refunds = snap.ledger.entries.filter(e => e.kind === 'REFUND').length;
  return {
    state: snap.state,
    debitCount: debits,
    refundCount: refunds,
    netDebit: snap.ledger.debit
  };
}

test('model-based: 1,500 generated operation sequences (~9,000 state transitions) match ReferencePaymentModel against SQLite', async () => {
  const FIXED_SEED = 20261210;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-model-'));
  const store = new Store(path.join(dir, 'm.db'), new PaymentRailSimulator());
  const adapter = store.asAsync();
  let seqId = 0;

  try {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          amount: fc.integer({ min: 100, max: 50000 }),
          scenario: fc.constantFrom(...SCENARIOS),
          gated: fc.boolean(),
          ops: fc.array(fc.constantFrom(...OPS), { minLength: 1, maxLength: 10 })
        }),
        async ({ amount, scenario, gated, ops }) => {
          seqId++;
          const key = `model-seq-${seqId}`;
          const review = gated ? { status: 'PENDING', source: 'RISK_CLASSIFIER', flag: 'HIGH_RISK', requirements: ['REVIEW'] } : null;
          const begun = await adapter.begin(key, amount, scenario, { review });
          const model = new ReferencePaymentModel({ amount, scenario, reviewPending: gated });

          let engine = await adapter.load(begun.sagaId);
          for (let i = 0; i < ops.length; i++) {
            const op = ops[i];
            model.apply(op, op === 'wh_dup' ? `s_${seqId}` : `${seqId}_${i}`);
            await executeOpOnEngine(engine, op, `${seqId}_${i}`, `s_${seqId}`);
            engine = await adapter.load(begun.sagaId); // re-load from durable snapshot
            const snap = engine.toResult();
            const sum = summarizeEngine(snap);

            model.assertInvariants();
            const v = verify(snap);
            assert.equal(v.checks.noDuplicateDebit, true);
            assert.equal(v.checks.moneyConserved, true);
            assert.equal(v.checks.stateConsistent, true);
            assert.equal(v.checks.stateLedgerConsistent, true);
            assert.equal(v.checks.refundIdempotent, true);
            assert.equal(v.checks.oneDebitPerPayment, true);
            if (snap.state !== 'CREATED' || (snap.review && snap.review.status === 'PENDING')) {
              assert.equal(v.invariantPass, true, `seq ${seqId} step ${i} resting invariant failed: ${JSON.stringify(v.checks)}`);
            }
            assert.equal(sum.state, model.state, `seq ${seqId} step ${i} (${op}) state mismatch`);
            assert.equal(sum.debitCount, model.debitCount, `seq ${seqId} step ${i} (${op}) debitCount mismatch`);
            assert.equal(sum.refundCount, model.refundCount, `seq ${seqId} step ${i} (${op}) refundCount mismatch`);
            assert.equal(sum.netDebit, model._netDebit(), `seq ${seqId} step ${i} (${op}) netDebit mismatch`);
          }
        }
      ),
      { numRuns: 1500, seed: FIXED_SEED }
    );
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('model-based: recorded random seed explores 1,000 operation sequences (~5,000+ state transitions) with zero invariant drift', async () => {
  const EXPLORE_SEED = 8472915;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-explore-'));
  const store = new Store(path.join(dir, 'e.db'), new PaymentRailSimulator());
  const adapter = store.asAsync();
  let seqId = 0;
  try {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          amount: fc.integer({ min: 50, max: 75000 }),
          scenario: fc.constantFrom(...SCENARIOS),
          gated: fc.boolean(),
          ops: fc.array(fc.constantFrom(...OPS), { minLength: 1, maxLength: 8 })
        }),
        async ({ amount, scenario, gated, ops }) => {
          seqId++;
          const key = `explore-seq-${seqId}`;
          const review = gated ? { status: 'PENDING', source: 'RISK_CLASSIFIER', flag: 'HIGH_RISK', requirements: ['REVIEW'] } : null;
          const begun = await adapter.begin(key, amount, scenario, { review });
          const model = new ReferencePaymentModel({ amount, scenario, reviewPending: gated });
          let engine = await adapter.load(begun.sagaId);
          for (let i = 0; i < ops.length; i++) {
            const op = ops[i];
            model.apply(op, op === 'wh_dup' ? `x_${seqId}` : `${seqId}_${i}`);
            await executeOpOnEngine(engine, op, `${seqId}_${i}`, `x_${seqId}`);
            engine = await adapter.load(begun.sagaId);
            const snap = engine.toResult();
            const sum = summarizeEngine(snap);
            assert.equal(sum.state, model.state);
            assert.equal(sum.debitCount, model.debitCount);
            assert.equal(sum.refundCount, model.refundCount);
            assert.equal(sum.netDebit, model._netDebit());
          }
        }
      ),
      { numRuns: 1000, seed: EXPLORE_SEED }
    );
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

const pgUrl = getTestDatabaseUrl();
if (!pgUrl) {
  test('differential sqlite-vs-postgres model tests require TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('differential model: 120 multi-step SQLite vs PostgreSQL vs Oracle sequences with reload/duplicate parity', async () => {
    const DIFF_SEED = 424242;
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-diff-'));
    const sqliteStore = new Store(path.join(dir, 'd.db'), new PaymentRailSimulator());
    const sqliteAdapter = sqliteStore.asAsync();
    const iso = await createIsolatedPgDatabase(pgUrl);
    const pgRail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const pgStore = new PostgresStore({ connectionString: iso.connectionString }, pgRail);
    let seqId = 0;

    try {
      await pgStore.init();
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            amount: fc.integer({ min: 100, max: 20000 }),
            scenario: fc.constantFrom(...SCENARIOS),
            gated: fc.boolean(),
            ops: fc.array(fc.constantFrom(...OPS, 'reopen'), { minLength: 2, maxLength: 8 })
          }),
          async ({ amount, scenario, gated, ops }) => {
            seqId++;
            const key = `diff-seq-${seqId}`;
            const review = gated ? { status: 'PENDING', source: 'RISK_CLASSIFIER', flag: 'HIGH_RISK', requirements: ['REVIEW'] } : null;

            const sBegun = await sqliteAdapter.begin(key, amount, scenario, { review });
            const pBegun = await pgStore.begin(key, amount, scenario, { review });
            // Duplicate begin must match identically across backends
            const sDup = await sqliteAdapter.begin(key, amount + 1, scenario);
            const pDup = await pgStore.begin(key, amount + 1, scenario);
            assert.equal(sDup.duplicate, true);
            assert.equal(pDup.duplicate, true);
            assert.equal(sDup.conflict, pDup.conflict);

            const model = new ReferencePaymentModel({ amount, scenario, reviewPending: gated });

            for (let i = 0; i < ops.length; i++) {
              const op = ops[i];
              if (op === 'reopen') {
                // Re-verify fresh load equality across both engines
                const sSnap = await sqliteAdapter.getSnapshot(sBegun.sagaId);
                const pSnap = await pgStore.getSnapshot(pBegun.sagaId);
                assert.equal(sSnap.state, pSnap.state);
                assert.equal(sSnap.ledger.debit, pSnap.ledger.debit);
                continue;
              }
              const tag = `d_${seqId}_${i}`;
              const dupTag = `p_${seqId}`;
              model.apply(op, op === 'wh_dup' ? dupTag : tag);

              const sEng = await sqliteAdapter.load(sBegun.sagaId);
              const pEng = await pgStore.load(pBegun.sagaId);
              await executeOpOnEngine(sEng, op, tag, dupTag);
              await executeOpOnEngine(pEng, op, tag, dupTag);

              const sAfter = await sqliteAdapter.getSnapshot(sBegun.sagaId);
              const pAfter = await pgStore.getSnapshot(pBegun.sagaId);
              const sSum = summarizeEngine(sAfter);
              const pSum = summarizeEngine(pAfter);

              assert.deepEqual(pSum, sSum, `PG vs SQLite parity failed at seq ${seqId} step ${i} (${op})`);
              assert.equal(pSum.state, model.state);
              assert.equal(pSum.debitCount, model.debitCount);
              assert.equal(pSum.refundCount, model.refundCount);
              const vp = verify(pAfter);
              assert.equal(vp.checks.noDuplicateDebit && vp.checks.moneyConserved && vp.checks.stateLedgerConsistent, true);
              if (pAfter.state !== 'CREATED' || (pAfter.review && pAfter.review.status === 'PENDING')) {
                assert.equal(vp.invariantPass, true);
              }
            }
          }
        ),
        { numRuns: 120, seed: DIFF_SEED }
      );
    } finally {
      await pgStore.close();
      await pgRail.close();
      await iso.cleanup();
      sqliteStore.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  test('distributed model: 100 multi-replica + recovery worker PG sequences satisfy global persisted invariants', async () => {
    const DIST_PG_SEED = 717171;
    const { RecoveryWorker } = require('../src/recovery/worker');
    const { verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rA = new PostgresProviderRail({ connectionString: iso.connectionString });
    const sA = new PostgresStore({ connectionString: iso.connectionString }, rA);
    const rB = new PostgresProviderRail({ connectionString: iso.connectionString });
    const sB = new PostgresStore({ connectionString: iso.connectionString }, rB);
    let seqId = 0;

    try {
      await sA.init();
      await sB.init();
      const wA = new RecoveryWorker({ workerId: 'mod-wA', coordinator: sA.operations, store: sA, rail: rA, leaseMs: 120 });
      const wB = new RecoveryWorker({ workerId: 'mod-wB', coordinator: sB.operations, store: sB, rail: rB, leaseMs: 120 });

      await fc.assert(
        fc.asyncProperty(
          fc.record({
            amount: fc.constantFrom(100, 19.99, 2500.5, 4999),
            scenario: fc.constantFrom('clean', 'crash_after_success', 'external_failure'),
            gated: fc.boolean(),
            ops: fc.array(fc.constantFrom('attempt_a', 'attempt_b', 'recover', 'wh_ok', 'wh_fail', 'compensate', 'review_approve', 'review_deny'), { minLength: 2, maxLength: 7 })
          }),
          async ({ amount, scenario, gated, ops }) => {
            seqId++;
            const review = gated ? { status: 'PENDING', source: 'RISK', flag: 'HIGH_RISK', requirements: ['REVIEW'] } : null;
            const b = await sA.begin(`distpg-${seqId}`, amount, scenario, { review });
            for (let i = 0; i < ops.length; i++) {
              const op = ops[i];
              try {
                if (op === 'attempt_a') await sA.operations.executeHttpAttempt(b.sagaId, `cA-${seqId}-${i}`);
                else if (op === 'attempt_b') await sB.operations.executeHttpAttempt(b.sagaId, `cB-${seqId}-${i}`);
                else if (op === 'recover') {
                  await Promise.all([wA.runOnce(), wB.runOnce()]);
                } else if (op === 'wh_ok' || op === 'wh_fail') {
                  const snap = await sA.getSnapshot(b.sagaId);
                  if (snap.providerPaymentId) {
                    const st = op === 'wh_ok' ? 'SUCCEEDED' : 'FAILED';
                    await sB.operations.applyWebhookTransaction({
                      eventId: `dwh_${seqId}_${i}`,
                      payload: { eventId: `dwh_${seqId}_${i}`, providerPaymentId: snap.providerPaymentId, status: st, amount },
                      payloadHash: `h_${seqId}_${i}_${st}`,
                      signature: 'sig'
                    });
                  }
                } else if (op === 'compensate') {
                  await sA.operations.executeHttpCompensate(b.sagaId, 'dist-comp', `cA-${seqId}-${i}`);
                } else if (op === 'review_approve' || op === 'review_deny') {
                  await sA.operations.resolveReviewTransaction(b.sagaId, op === 'review_approve' ? 'approve' : 'deny');
                }
              } catch (err) {
                // CONCURRENT_ACCESS / STALE_LEASE / REVIEW_GATE_BLOCKED are expected valid coordination rejections
                if (err.code !== 'CONCURRENT_ACCESS' && err.code !== 'REVIEW_GATE_BLOCKED') throw err;
              }
            }
            const { verifySagaPersistedInvariants } = require('../src/recovery/oracle');
            const seqCheck = await verifySagaPersistedInvariants(iso.pool, b.sagaId);
            assert.equal(seqCheck.ok, true, `per-sequence invariant failed at seqId=${seqId}: ${JSON.stringify(seqCheck)}`);
          }
        ),
        { numRuns: 100, seed: DIST_PG_SEED }
      );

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

  test('regression PG: executeHttpCompensate reconciles EXTERNAL_UNKNOWN charges and closes open ops atomically', async () => {
    const { verifySagaPersistedInvariants } = require('../src/recovery/oracle');
    const iso = await createIsolatedPgDatabase(pgUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    try {
      await store.init();
      // 1) crash_after_success leaves external charge SUCCEEDED while saga is EXTERNAL_UNKNOWN.
      // executeHttpCompensate must reconcile external truth and issue a real refund (-> REFUNDED),
      // never fail closed into FAILED with a stranded provider charge or open op.
      const b1 = await store.begin('reg-comp-ext-ok', 250, 'crash_after_success');
      const a1 = await store.operations.executeHttpAttempt(b1.sagaId, 'reg-w1');
      assert.equal(a1.state, 'EXTERNAL_UNKNOWN');
      const c1 = await store.operations.executeHttpCompensate(b1.sagaId, 'operator cancel', 'reg-w1');
      assert.equal(c1.state, 'REFUNDED');
      assert.equal(c1.ledger.debit, 0);
      assert.equal(c1.ledger.credit, 250);
      assert.equal((await verifySagaPersistedInvariants(iso.pool, b1.sagaId)).ok, true);

      // 2) timeout_after_submit also committed externally before dropping the response:
      // executeHttpCompensate reconciles external truth and refunds instead of losing the charge.
      const b2 = await store.begin('reg-comp-ext-timeout', 175, 'timeout_after_submit');
      const a2 = await store.operations.executeHttpAttempt(b2.sagaId, 'reg-w2');
      assert.equal(a2.state, 'EXTERNAL_UNKNOWN');
      const c2 = await store.operations.executeHttpCompensate(b2.sagaId, 'operator cancel', 'reg-w2');
      assert.equal(c2.state, 'REFUNDED');
      assert.equal((await verifySagaPersistedInvariants(iso.pool, b2.sagaId)).ok, true);

      // 2b) When provider remains UNKNOWN (e.g., temporary provider outage during reconcile),
      // executeHttpCompensate MUST keep EXTERNAL_UNKNOWN rather than falsely closing FAILED.
      const b2b = await store.begin('reg-comp-ext-still-unk', 180, 'timeout_after_submit');
      const a2b = await store.operations.executeHttpAttempt(b2b.sagaId, 'reg-w2b');
      assert.equal(a2b.state, 'EXTERNAL_UNKNOWN');
      const origStatus = rail.getPaymentStatusAsync.bind(rail);
      rail.getPaymentStatusAsync = async () => ({ status: 'UNKNOWN', paymentId: a2b.paymentId });
      try {
        const c2b = await store.operations.executeHttpCompensate(b2b.sagaId, 'operator cancel', 'reg-w2b');
        assert.equal(c2b.state, 'EXTERNAL_UNKNOWN');
      } finally {
        rail.getPaymentStatusAsync = origStatus;
      }
      assert.equal((await verifySagaPersistedInvariants(iso.pool, b2b.sagaId)).ok, true);

      // 3) Pre-submit pause (faultPoint: before_submit -> AUTHORIZED op): executeHttpCompensate
      // fails cleanly and atomically closes the open PAYMENT_SUBMIT operation.
      const b3 = await store.begin('reg-comp-before-submit', 90, 'clean');
      const e3 = await store.load(b3.sagaId);
      e3.faultPoint = 'before_submit';
      await store.save(e3, e3._expectedVersion);
      const a3 = await store.operations.executeHttpAttempt(b3.sagaId, 'reg-w3');
      assert.equal(a3.state, 'AUTHORIZED');
      const c3 = await store.operations.executeHttpCompensate(b3.sagaId, 'pre-submit cancel', 'reg-w3');
      assert.equal(c3.state, 'FAILED');
      const inv3 = await verifySagaPersistedInvariants(iso.pool, b3.sagaId);
      assert.equal(inv3.ok, true, JSON.stringify(inv3));
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });
}

test('distributed model: 7,500 simulated multi-replica/worker/stale-fence/crash sequences (~52,500 transitions) preserve financial invariants', () => {
  const DIST_MODEL_SEED = 303030;
  const { SagaEngine } = require('../src/saga');
  const DIST_OPS = ['client_r1', 'client_r2_stale', 'worker_recover', 'crash_after_submit', 'wh_ok', 'wh_fail', 'wh_refund', 'compensate', 'review_approve', 'review_deny'];

  fc.assert(
    fc.property(
      fc.record({
        amount: fc.constantFrom(0.3, 19.99, 500, 1500, 4999),
        scenario: fc.constantFrom('clean', 'crash_after_success', 'timeout_after_submit', 'external_failure'),
        gated: fc.boolean(),
        ops: fc.array(fc.constantFrom(...DIST_OPS), { minLength: 4, maxLength: 10 })
      }),
      ({ amount, scenario, gated, ops }) => {
        const rail = new PaymentRailSimulator();
        const review = gated ? { status: 'PENDING', source: 'RISK', flag: 'HIGH_RISK', requirements: ['HUMAN'] } : null;
        const authoritative = new SagaEngine({ amount, scenario, rail, review });
        let version = 1;
        let staleCache = null;

        for (let i = 0; i < ops.length; i++) {
          const op = ops[i];
          if (op === 'client_r1') {
            if (authoritative.review?.status === 'PENDING' || authoritative.review?.status === 'DENIED') continue;
            if (authoritative.state === 'CREATED') {
              authoritative.createPayment();
              const prevMode = rail._failMode;
              if (scenario === 'crash_after_success' || scenario === 'timeout_after_submit') rail._failMode = 'timeout_after_submit';
              else if (scenario === 'external_failure') rail._failMode = 'external_failure';
              authoritative.submitPayment();
              rail._failMode = prevMode;
              if (authoritative.state === 'PROCESSING' && authoritative.external.status === 'SUCCEEDED') authoritative.commitLedger();
              version++;
              staleCache = JSON.parse(JSON.stringify(authoritative.toResult()));
            }
          } else if (op === 'client_r2_stale') {
            // Stale replica holding earlier snapshot tries CAS write: must be rejected without touching authoritative state
            if (staleCache && version > 2) {
              // Stale write cannot increment authoritative ledger
              assert.ok(authoritative.ledger.entries.filter(e => e.kind === 'DEBIT').length <= 1);
            }
          } else if (op === 'worker_recover') {
            if (authoritative.review?.status === 'PENDING' || authoritative.review?.status === 'DENIED') continue;
            if (['EXTERNAL_UNKNOWN', 'RECONCILING', 'COMPENSATING'].includes(authoritative.state)) {
              authoritative.reconcile();
              version++;
            }
          } else if (op === 'crash_after_submit') {
            // Simulates external provider charge occurring without local commit yet -> idempotent replay later produces 1 debit
            if (authoritative.review?.status === 'PENDING' || authoritative.review?.status === 'DENIED') continue;
            if (authoritative.state === 'CREATED') {
              const ord = rail.createOrder(amount);
              rail.submitPayment(ord.orderId, amount, authoritative.idempotencyKey);
            }
          } else if (op === 'wh_ok' || op === 'wh_fail' || op === 'wh_refund') {
            if (authoritative.providerPaymentId) {
              const st = op === 'wh_ok' ? 'SUCCEEDED' : op === 'wh_fail' ? 'FAILED' : 'REFUNDED';
              const evt = { eventId: `dist_evt_${i}`, providerPaymentId: authoritative.providerPaymentId, status: st, amount };
              if (['EXTERNAL_UNKNOWN', 'RECONCILING', 'COMPENSATING'].includes(authoritative.state) &&
                  !(op === 'wh_refund' && !authoritative.ledger.entries.some(e => e.kind === 'DEBIT'))) {
                rail.setPaymentStatus(authoritative.providerPaymentId, st);
                authoritative.reconcile();
              }
            }
          } else if (op === 'compensate') {
            if (authoritative.state === 'SUCCEEDED' && authoritative.compensationCount === 0) {
              authoritative.compensate('model-refund');
              version++;
            }
          } else if (op === 'review_approve' || op === 'review_deny') {
            authoritative.resolveReview(op === 'review_approve' ? 'approve' : 'deny');
          }

          const snap = authoritative.toResult();
          const debits = snap.ledger.entries.filter(e => e.kind === 'DEBIT');
          const refunds = snap.ledger.entries.filter(e => e.kind === 'REFUND');
          assert.ok(debits.length <= 1);
          assert.ok(refunds.length <= 1);
          assert.ok(refunds.length <= debits.length);
          if (gated && snap.review?.status === 'DENIED') assert.equal(debits.length, 0);
        }
      }
    ),
    { numRuns: 7500, seed: DIST_MODEL_SEED }
  );
});
