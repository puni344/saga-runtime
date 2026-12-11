// S4 Large-Scale Correctness Campaign (Section 20).
// Explicitly separates:
//  (1) Persisted PostgreSQL 16 + DurableProvider batch execution (2,000 unique intents)
//  (2) Domain simulation campaign (100,000 unique simulated payment intents + 10,000 randomized failure scenarios)
//  (3) fast-check stateful model campaign (25,000 sequences / >= 125,000 operation transitions)
// Reports exact counts without conflating mocked/domain runs with persisted PostgreSQL transactions.

const fs = require('fs');
const path = require('path');
const fc = require('fast-check');
const { SagaEngine, scenarios } = require('../src/saga');
const { PaymentRailSimulator } = require('../src/rail');
const { verify: verifyInvariants } = require('../src/verifier');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { RecoveryWorker } = require('../src/recovery/worker');
const { verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('../tests/helpers/pg-test');

const ROOT = path.join(__dirname, '..');
const SEED_INTENTS = 2026121101;
const SEED_FAILURES = 2026121102;
const SEED_MODEL = 2026121103;

function lcg(seed) {
  let s = seed >>> 0;
  return () => {
    s = (1664525 * s + 1013904223) >>> 0;
    return s / 4294967296;
  };
}

async function runDomainCampaign() {
  const scenarioList = Object.keys(scenarios);
  const faultPoints = [null, 'before_submit', 'after_submit_before_ack', 'after_ack_before_local_commit', 'during_reconciliation'];
  const rng1 = lcg(SEED_INTENTS);

  let uniqueIntents = 0;
  let settledSucceeded = 0;
  let settledRefunded = 0;
  let settledFailed = 0;
  let failures = 0;

  for (let i = 0; i < 100000; i++) {
    const sc = scenarioList[Math.floor(rng1() * scenarioList.length)];
    const fp = faultPoints[Math.floor(rng1() * faultPoints.length)];
    const amount = Number(((1 + Math.floor(rng1() * 500000)) / 100).toFixed(2));
    const rail = new PaymentRailSimulator();
    const eng = new SagaEngine({ amount, scenario: sc, faultPoint: fp, rail, idempotencyKey: `dom-${i}` });
    const res = eng.run();
    // Complete recovery if interrupted mid-reconciliation or unsafe retry block
    for (let r = 0; r < 3 && (eng.state === 'EXTERNAL_UNKNOWN' || eng.state === 'RECONCILING'); r++) {
      eng.reconcile();
    }
    const finalRes = eng.toResult();
    const v = verifyInvariants(eng, eng.retriedUnsafe);
    if (!v.invariantPass) failures++;
    uniqueIntents++;
    if (finalRes.state === 'SUCCEEDED') settledSucceeded++;
    else if (finalRes.state === 'REFUNDED') settledRefunded++;
    else if (finalRes.state === 'FAILED') settledFailed++;
  }

  // 10,000 randomized failure scenarios with arbitrary retries/webhooks/compensations
  const rng2 = lcg(SEED_FAILURES);
  let randomFailureScenarios = 0;
  let randomFailureViolations = 0;
  for (let i = 0; i < 10000; i++) {
    const sc = scenarioList[1 + Math.floor(rng2() * (scenarioList.length - 1))];
    const amount = 100 + Math.floor(rng2() * 9000);
    const rail = new PaymentRailSimulator();
    const eng = new SagaEngine({ amount, scenario: sc, rail, idempotencyKey: `fail-${i}` });
    eng.run();
    for (let step = 0; step < 3; step++) {
      const pick = Math.floor(rng2() * 4);
      if (pick === 0) eng.reconcile();
      else if (pick === 1 && eng.state === 'SUCCEEDED') {
        const debitCount = eng.ledger.entries.filter(e => e.kind === 'DEBIT').length;
        if (debitCount === 1) eng.compensate('campaign-refund');
      }
      else if (pick === 2 && eng.state === 'EXTERNAL_UNKNOWN') {
        if (rng2() > 0.5) rail.setPaymentStatus(eng.paymentId, 'SUCCEEDED');
      }
    }
    const v = verifyInvariants(eng, eng.retriedUnsafe);
    if (!v.invariantPass) randomFailureViolations++;
    randomFailureScenarios++;
  }

  // 25,000 property/model sequences (>= 125,000 operation transitions)
  let sequences = 0;
  let transitions = 0;
  let modelViolations = 0;
  fc.assert(
    fc.property(
      fc.record({
        scenario: fc.constantFrom('clean', 'crash_after_success', 'timeout_after_submit', 'external_failure', 'refund_after_ledger'),
        amount: fc.constantFrom(10.25, 100, 1500, 2499.99),
        ops: fc.array(fc.constantFrom('create', 'submit', 'commit', 'reconcile', 'compensate', 'dup_submit'), { minLength: 5, maxLength: 8 })
      }),
      ({ scenario, amount, ops }) => {
        sequences++;
        const rail = new PaymentRailSimulator();
        const eng = new SagaEngine({ amount, scenario, rail, idempotencyKey: `mod-${sequences}` });
        for (const op of ops) {
          transitions++;
          if (op === 'create' && eng.state === 'CREATED') eng.createPayment();
          else if ((op === 'submit' || op === 'dup_submit') && eng.state === 'AUTHORIZED') eng.submitPayment();
          else if (op === 'commit' && eng.state === 'PROCESSING' && eng.external.status === 'SUCCEEDED') eng.commitLedger();
          else if (op === 'reconcile' && ['EXTERNAL_UNKNOWN', 'RECONCILING', 'COMPENSATING'].includes(eng.state)) eng.reconcile();
          else if (op === 'compensate' && eng.state === 'SUCCEEDED') eng.compensate('fc-refund');
        }
        // Assert core financial invariant directly via independent counters
        const debits = eng.ledger.entries.filter(e => e.kind === 'DEBIT');
        const refunds = eng.ledger.entries.filter(e => e.kind === 'REFUND');
        if (debits.length > 1 || refunds.length > 1 || refunds.length > debits.length) {
          modelViolations++;
          return false;
        }
        return true;
      }
    ),
    { numRuns: 25000, seed: SEED_MODEL }
  );

  return {
    uniqueSimulatedIntents: uniqueIntents,
    settledSucceeded,
    settledRefunded,
    settledFailed,
    intentFailures: failures,
    randomizedFailureScenarios: randomFailureScenarios,
    randomFailureViolations,
    generatedModelSequences: sequences,
    generatedOperationTransitions: transitions,
    modelViolations,
    seeds: { intents: SEED_INTENTS, failures: SEED_FAILURES, model: SEED_MODEL }
  };
}

async function runPostgresBatchCampaign(targetPgCount = 2000) {
  const pgUrl = getTestDatabaseUrl();
  if (!pgUrl) return { skipped: true };

  const iso = await createIsolatedPgDatabase(pgUrl);
  const rail = new PostgresProviderRail({ connectionString: iso.connectionString, poolMax: 12 });
  const store = new PostgresStore({ connectionString: iso.connectionString, max: 12 }, rail);
  try {
    await store.init();
    const worker = new RecoveryWorker({ workerId: 'camp-w', coordinator: store.operations, store, rail, batchSize: 50, concurrency: 8, leaseMs: 1000, baseBackoffMs: 20 });

    const BATCH = 20;
    let pgIntents = 0;
    let pgRefunds = 0;
    let unexpected = 0;

    for (let base = 0; base < targetPgCount; base += BATCH) {
      await Promise.all(Array.from({ length: Math.min(BATCH, targetPgCount - base) }, async (_, j) => {
        const i = base + j;
        const scenario = (i % 5 === 0) ? 'crash_after_success' : (i % 7 === 0 ? 'external_failure' : 'clean');
        const amount = (1000 + (i % 500) * 0.25).toFixed(2);
        const b = await store.begin(`pgcamp-${i}`, amount, scenario);
        await store.operations.executeHttpAttempt(b.sagaId, `camp-${i}`);
        if (i % 9 === 0 && scenario === 'clean') {
          await store.operations.executeHttpCompensate(b.sagaId, 'camp-refund', `camp-r-${i}`);
          pgRefunds++;
        }
        pgIntents++;
      }));
    }

    // Drain all crash_after_success / unresolved ops
    for (let t = 0; t < 20; t++) {
      const r = await worker.runOnce();
      if (r.claimed === 0) break;
    }

    const oracle = await verifyGlobalDatabaseInvariants(iso.pool);
    return {
      skipped: false,
      persistedUniqueIntents: pgIntents,
      persistedRefundAttempts: pgRefunds,
      unexpectedErrors: unexpected,
      oracleOk: oracle.ok,
      oracleFailureCount: oracle.failureCount,
      duplicateProviderCharges: oracle.duplicateProviderChargeKeys,
      duplicateSagaKeys: oracle.duplicateSagaKeys,
      orphanOperations: oracle.orphanOperations,
      orphanProviderPayments: oracle.orphanProviderPayments
    };
  } finally {
    await store.close();
    await rail.close();
    await iso.cleanup();
  }
}

async function main() {
  const t0 = Date.now();
  const domain = await runDomainCampaign();
  const postgres = await runPostgresBatchCampaign(Number(process.env.PG_CAMPAIGN_COUNT || 2000));
  const summary = {
    generatedAt: new Date().toISOString(),
    durationMs: Date.now() - t0,
    domainAndPropertyCampaign: domain,
    postgresPersistedCampaign: postgres
  };
  fs.mkdirSync(path.join(ROOT, 'docs', 'benchmarks'), { recursive: true });
  fs.writeFileSync(path.join(ROOT, 'docs', 'benchmarks', 's4-campaign-summary.json'), JSON.stringify(summary, null, 2));
  console.log(JSON.stringify(summary, null, 2));

  if (domain.intentFailures > 0 || domain.randomFailureViolations > 0 || domain.modelViolations > 0 || (postgres && !postgres.skipped && !postgres.oracleOk)) {
    process.exitCode = 1;
  }
}

main().catch(err => { console.error(err); process.exit(1); });
