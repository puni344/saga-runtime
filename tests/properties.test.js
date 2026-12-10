const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');
const fc = require('fast-check');

const { Store } = require('../src/store');
const { SagaEngine, scenarios } = require('../src/saga');
const { PaymentRailSimulator } = require('../src/rail');
const { sign } = require('../src/webhook');

// Reproducible global seed for all fast-check property runs in S1.
const PROPERTY_SEED = 20261210;

function readSqliteTruth(dbPath, sagaId) {
  const db = new DatabaseSync(dbPath);
  try {
    const sagaRow = db.prepare('SELECT saga_id, idempotency_key, snapshot, version FROM sagas WHERE saga_id = ?').get(sagaId);
    const allSagas = db.prepare('SELECT count(*) AS c FROM sagas').get().c;
    const allPayments = db.prepare('SELECT * FROM rail_payments').all();
    const allEvents = db.prepare('SELECT * FROM events').all();
    return {
      sagaRow,
      snapshot: sagaRow ? JSON.parse(sagaRow.snapshot) : null,
      allSagas,
      allPayments,
      allEvents
    };
  } finally {
    db.close();
  }
}

// ============================================================
// REGRESSION TESTS FOR DEFECTS DISCOVERED IN S1
// ============================================================

test('regression [D1]: Store.delete() deletes only target saga rail payment, preserving other sagas', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-d1-'));
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator());
  try {
    const s1 = store.begin('d1-a', 1100, 'clean');
    const s2 = store.begin('d1-b', 2200, 'clean');
    const e1 = store.load(s1.sagaId);
    const e2 = store.load(s2.sagaId);
    await e1.attempt();
    await e2.attempt();

    store.delete(s1.sagaId);

    const db = new DatabaseSync(dbPath);
    const remainingSagas = db.prepare('SELECT saga_id FROM sagas').all();
    const remainingPayments = db.prepare('SELECT payment_id, amount FROM rail_payments').all();
    db.close();

    assert.deepEqual(remainingSagas.map(r => r.saga_id), [s2.sagaId]);
    assert.equal(remainingPayments.length, 1);
    assert.equal(remainingPayments[0].payment_id, e2.paymentId);
    assert.equal(remainingPayments[0].amount, 2200);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('regression [D3]: DENIED review gate cannot be bypassed via retry() or attempt()', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-d3-'));
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator());
  try {
    const begun = store.begin('d3-deny', 5000, 'clean', {
      riskFlag: 'HIGH_RISK',
      review: { status: 'PENDING', source: 'RISK_CLASSIFIER', flag: 'HIGH_RISK', requirements: ['RISK_ADJUDICATION:HIGH_RISK'] }
    });
    const engine = store.load(begun.sagaId);
    const denied = engine.resolveReview('deny');
    assert.equal(denied.applied, true);
    assert.equal(engine.state, 'FAILED');

    const retried = await engine.retry();
    assert.equal(retried.allowed, false);
    assert.equal(retried.reason, 'REVIEW_DENIED');
    assert.equal(engine.state, 'FAILED');
    assert.equal(engine.ledger.debit, 0);
    assert.equal(engine.paymentId, null);

    await engine.attempt();
    assert.equal(engine.state, 'FAILED');
    assert.equal(engine.ledger.debit, 0);

    const truth = readSqliteTruth(dbPath, begun.sagaId);
    assert.equal(truth.snapshot.state, 'FAILED');
    assert.equal(truth.snapshot.ledger.entries.length, 0);
    assert.equal(truth.allPayments.length, 0);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('regression [async-guard]: calling sync SagaEngine methods on an async adapter fails loudly instead of dropping writes', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-guard-'));
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator());
  try {
    const baseAdapter = store.asAsync();
    const asyncAdapter = Object.assign(Object.create(baseAdapter), {
      save: async (saga) => baseAdapter.save(saga),
      hasEvent: async (id) => baseAdapter.hasEvent(id)
    });
    const { sagaId } = await asyncAdapter.begin('guard-key', 1000, 'crash_after_success');
    const engine = new SagaEngine({ store: asyncAdapter, rail: store.rail, data: await asyncAdapter.getSnapshot(sagaId) });
    await engine.attempt();
    assert.throws(() => engine.reconcile(), /ASYNC_STORE_REQUIRES_ASYNC_METHOD/);
    assert.throws(
      () => engine.applyEvent({ eventId: 'evt_guard', providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED' }),
      /ASYNC_STORE_REQUIRES_ASYNC_METHOD/
    );
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

// ============================================================
// PROPERTY-BASED VERIFICATION (fast-check, deterministic seed)
// ============================================================

const SCENARIO_LIST = Object.keys(scenarios);

test('property 1 (150 cases): repeated equivalent begin + attempt + retry never duplicate debits or rail payments across DB reopen', async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.integer({ min: 1, max: 500000 }),
      fc.constantFrom(...SCENARIO_LIST),
      fc.integer({ min: 1, max: 5 }),
      async (amount, scenario, repeats) => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fc-p1-'));
        const dbPath = path.join(dir, 's.db');
        let store = new Store(dbPath, new PaymentRailSimulator());
        try {
          const first = store.begin('idem-prop', amount, scenario);
          for (let i = 0; i < repeats; i++) {
            const dup = store.begin('idem-prop', amount, scenario);
            assert.equal(dup.sagaId, first.sagaId);
            assert.equal(dup.duplicate, true);
            const eng = store.load(first.sagaId);
            await eng.attempt();
            await eng.retry();
          }
          store.close();

          // Reopen from disk and check independent DB oracle
          store = new Store(dbPath, new PaymentRailSimulator());
          const reopened = store.load(first.sagaId);
          const truth = readSqliteTruth(dbPath, first.sagaId);

          assert.equal(truth.allSagas, 1);
          assert.ok(truth.allPayments.length <= 1);
          const debits = truth.snapshot.ledger.entries.filter(e => e.kind === 'DEBIT');
          const refunds = truth.snapshot.ledger.entries.filter(e => e.kind === 'REFUND');
          assert.ok(debits.length <= 1, 'at most one DEBIT entry');
          assert.ok(refunds.length <= debits.length, 'refunds cannot exceed debits');
          assert.equal(reopened.state, truth.snapshot.state);
          assert.equal(reopened.ledger.debit, truth.snapshot.ledger.debit);
        } finally {
          store.close();
          fs.rmSync(dir, { recursive: true, force: true });
        }
      }
    ),
    { seed: PROPERTY_SEED, numRuns: 150 }
  );
});

test('property 2 (150 cases): arbitrary operation sequences preserve monetary conservation and valid states', async () => {
  const OP_ARBITRARY = fc.array(
    fc.constantFrom('attempt', 'retry', 'reconcile', 'compensate', 'webhook_ok', 'webhook_fail', 'reopen'),
    { minLength: 1, maxLength: 12 }
  );
  await fc.assert(
    fc.asyncProperty(
      fc.integer({ min: 100, max: 100000 }),
      fc.constantFrom('clean', 'crash_after_success', 'timeout_after_submit', 'external_failure', 'refund_after_ledger'),
      fc.constantFrom('NONE', 'PENDING', 'DENIED'),
      OP_ARBITRARY,
      async (amount, scenario, reviewMode, ops) => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fc-p2-'));
        const dbPath = path.join(dir, 's.db');
        let store = new Store(dbPath, new PaymentRailSimulator());
        try {
          const review = reviewMode === 'NONE' ? null : { status: 'PENDING', source: 'RISK_CLASSIFIER', flag: 'HIGH_RISK', requirements: ['RISK_ADJUDICATION'] };
          const { sagaId } = store.begin('prop-seq', amount, scenario, { review });
          let engine = store.load(sagaId);
          if (reviewMode === 'DENIED') engine.resolveReview('deny');

          let evtSeq = 0;
          for (const op of ops) {
            if (op === 'attempt') {
              await engine.attempt();
            } else if (op === 'retry') {
              await engine.retry();
            } else if (op === 'reconcile') {
              engine.reconcile();
              store.save(engine);
            } else if (op === 'compensate') {
              engine.compensate('prop-comp');
              store.save(engine);
            } else if (op === 'webhook_ok' || op === 'webhook_fail') {
              if (engine.providerPaymentId) {
                evtSeq++;
                engine.applyEvent({
                  eventId: `evt_${evtSeq}`,
                  providerPaymentId: engine.providerPaymentId,
                  status: op === 'webhook_ok' ? 'SUCCEEDED' : 'FAILED',
                  amount
                });
              }
            } else if (op === 'reopen') {
              store.close();
              store = new Store(dbPath, new PaymentRailSimulator());
              engine = store.load(sagaId);
            }
          }

          const truth = readSqliteTruth(dbPath, sagaId);
          const debits = truth.snapshot.ledger.entries.filter(e => e.kind === 'DEBIT');
          const refunds = truth.snapshot.ledger.entries.filter(e => e.kind === 'REFUND');
          assert.ok(debits.length <= 1);
          assert.ok(refunds.length <= 1);
          assert.ok(refunds.length <= debits.length);
          if (reviewMode !== 'NONE') {
            assert.equal(debits.length, 0, 'unapproved review gate must never debit');
            assert.equal(truth.allPayments.length, 0, 'unapproved review gate must never create rail payment');
          }
          const net = debits.reduce((s, e) => s + e.amount, 0) - refunds.reduce((s, e) => s + e.amount, 0);
          if (truth.snapshot.state === 'SUCCEEDED') assert.equal(net, amount);
          if (truth.snapshot.state === 'REFUNDED') assert.equal(net, 0);
          if (truth.snapshot.state === 'FAILED') assert.equal(net, 0);
          assert.ok(truth.sagaRow.version >= 1);
        } finally {
          store.close();
          fs.rmSync(dir, { recursive: true, force: true });
        }
      }
    ),
    { seed: PROPERTY_SEED + 1, numRuns: 150 }
  );
});

test('property 3 (150 cases): conflicting idempotency amounts and bad webhook amounts never mutate persisted state', async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.integer({ min: 100, max: 50000 }),
      fc.integer({ min: 100, max: 50000 }).filter(x => x > 0),
      fc.string({ minLength: 1, maxLength: 16 }),
      async (amt1, delta, sigSuffix) => {
        const amt2 = amt1 + delta;
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fc-p3-'));
        const dbPath = path.join(dir, 's.db');
        const store = new Store(dbPath, new PaymentRailSimulator({ failMode: 'crash_after_success' }));
        try {
          const r1 = store.begin('prop-conflict', amt1, 'crash_after_success');
          const e = store.load(r1.sagaId);
          await e.attempt();
          const before = readSqliteTruth(dbPath, r1.sagaId);

          const clash = store.begin('prop-conflict', amt2, 'clean');
          assert.equal(clash.duplicate, true);
          assert.equal(clash.conflict, 'AMOUNT_MISMATCH');

          const badEvent = e.applyEvent({
            eventId: 'evt_bad_' + sigSuffix.replace(/\s+/g, '_'),
            providerPaymentId: e.providerPaymentId,
            status: 'SUCCEEDED',
            amount: amt2,
            signature: sign('k', sigSuffix)
          });
          assert.equal(badEvent.applied, false);
          assert.equal(badEvent.reason, 'AMOUNT_MISMATCH');

          const after = readSqliteTruth(dbPath, r1.sagaId);
          assert.equal(after.snapshot.amount, amt1);
          assert.equal(after.snapshot.state, before.snapshot.state);
          assert.equal(after.snapshot.ledger.entries.length, 0);
        } finally {
          store.close();
          fs.rmSync(dir, { recursive: true, force: true });
        }
      }
    ),
    { seed: PROPERTY_SEED + 2, numRuns: 150 }
  );
});
