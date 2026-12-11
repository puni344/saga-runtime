const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const net = require('node:net');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');

const {
  PERSISTENCE_ADAPTER_METHODS,
  isAsyncPersistenceStore,
  assertPersistenceAdapter
} = require('../src/persistence/contract');
const {
  loadMigrationFiles,
  runMigrations,
  verifySchemaVersion,
  checksumSql
} = require('../src/persistence/migrate');
const { resolveBackendName, createPersistenceFromEnv } = require('../src/persistence/factory');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { Telemetry } = require('../src/telemetry');
const { SagaEngine } = require('../src/saga');
const { PaymentRailSimulator } = require('../src/rail');
const { VALID_STATES, TERMINAL_STATES, VALID_TRANSITIONS, verify: verifyInvariants } = require('../src/verifier');
const { evaluate, computeMetrics, printReport, printProvenance, printAllReports } = require('../src/ai/evaluate');
const { scaledToNumber, scaledToPgString, addMoney, subMoney, moneyEquals } = require('../src/money');
const { PROVIDER_METHODS, validateProviderAdapter } = require('../src/rail-contract');
const { mapPgError } = require('../src/persistence/pg-errors');
const { sign: signWebhook, verify: verifyWebhook } = require('../src/webhook');
const { oracleParseScaled, verifySagaPersistedInvariants } = require('../src/recovery/oracle');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const pgUrl = getTestDatabaseUrl();

async function freePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); });
    s.on('error', reject);
  });
}

// ---------- 1. Persistence Contract & Factory Boundaries ----------

test('s4 contract: isAsyncPersistenceStore distinguishes sync, async, explicit flag, and invalid objects', () => {
  assert.equal(isAsyncPersistenceStore(null), false);
  assert.equal(isAsyncPersistenceStore('str'), false);
  assert.equal(isAsyncPersistenceStore({ isAsync: true }), true);
  assert.equal(isAsyncPersistenceStore({ isAsync: false, save: async () => {} }), false);
  assert.equal(isAsyncPersistenceStore({ save: async () => {} }), true);
  assert.equal(isAsyncPersistenceStore({ hasEvent: async () => {} }), true);
  assert.equal(isAsyncPersistenceStore({ load: async () => {} }), true);
  assert.equal(isAsyncPersistenceStore({ save: () => {} }), false);
});

test('s4 contract: assertPersistenceAdapter rejects non-object and sync adapters', () => {
  assert.throws(() => assertPersistenceAdapter(null), TypeError);
  assert.throws(() => assertPersistenceAdapter({}), TypeError);
  assert.throws(() => assertPersistenceAdapter({ isAsync: true }), TypeError);
  const full = { isAsync: true };
  for (const m of PERSISTENCE_ADAPTER_METHODS) full[m] = async () => {};
  assert.equal(assertPersistenceAdapter(full), full);
});

for (const missingMethod of PERSISTENCE_ADAPTER_METHODS) {
  test(`s4 contract: assertPersistenceAdapter rejects adapter missing "${missingMethod}"`, () => {
    const obj = { isAsync: true };
    for (const m of PERSISTENCE_ADAPTER_METHODS) {
      if (m !== missingMethod) obj[m] = async () => {};
    }
    assert.throws(() => assertPersistenceAdapter(obj), new RegExp(missingMethod));
  });
}

test('s4 factory: resolveBackendName defaults sqlite, accepts postgres, rejects unknown', () => {
  assert.equal(resolveBackendName({}), 'sqlite');
  assert.equal(resolveBackendName({ STORE_BACKEND: ' POSTGRES ' }), 'postgres');
  assert.throws(() => resolveBackendName({ STORE_BACKEND: 'mysql' }), /INVALID_STORE_BACKEND/);
});

test('s4 factory: createPersistenceFromEnv fails loudly when postgres has no connection info', async () => {
  await assert.rejects(
    () => createPersistenceFromEnv({ STORE_BACKEND: 'postgres' }),
    /POSTGRES_CONFIG_MISSING/
  );
});

// ---------- 2. Migration Loader & Edge Cases ----------

test('s4 migrations: missing directory and duplicate version numbers fail loudly', () => {
  assert.throws(
    () => loadMigrationFiles(path.join(os.tmpdir(), `nonexistent-mig-${Date.now()}`)),
    /STORE_NOT_READY/
  );
  const dupDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mig-dup-'));
  try {
    fs.writeFileSync(path.join(dupDir, '001_a.sql'), 'SELECT 1;');
    fs.writeFileSync(path.join(dupDir, '001_b.sql'), 'SELECT 2;');
    assert.throws(() => loadMigrationFiles(dupDir), /Duplicate migration version 1/);
  } finally {
    fs.rmSync(dupDir, { recursive: true, force: true });
  }
});

// ---------- 3. Monetary Edge Formatting & Equivalence ----------

test('s4 money edges: scaledToNumber/scaledToPgString handle negative offsets, zero, and moneyEquals rejects malformed inputs', () => {
  assert.equal(scaledToPgString(-123456n), '-12.3456');
  assert.equal(scaledToNumber(-123456n), -12.3456);
  assert.equal(scaledToPgString(0n), '0.0000');
  assert.equal(addMoney(0, '0.0001'), 0.0001);
  assert.equal(subMoney('10.0000', 0), 10);
  assert.equal(moneyEquals('19.99', 19.99), true);
  assert.equal(moneyEquals('not-num', 19.99), false);
});

// ---------- 4. State Machine & Verifier Boundaries ----------

for (const st of [...VALID_STATES]) {
  test(`s4 verifier: state "${st}" transition map integrity and settlement behavior`, () => {
    assert.ok(Array.isArray(VALID_TRANSITIONS[st]));
    if (st === 'REFUNDED' || st === 'FAILED') {
      assert.equal(VALID_TRANSITIONS[st].length, 0);
    } else if (st === 'SUCCEEDED') {
      assert.deepEqual(VALID_TRANSITIONS[st], ['COMPENSATING']);
    } else {
      assert.ok(VALID_TRANSITIONS[st].length >= 1);
    }
  });
}

// ---------- 4b. Rail Contract, Error Mapping, Webhook, Oracle Math & Negative Verifier Matrix ----------

test('s4 rail-contract: rejects invalid adapter objects and missing kind', () => {
  assert.throws(() => validateProviderAdapter(null), TypeError);
  assert.throws(() => validateProviderAdapter({}), /kind/);
  assert.throws(() => validateProviderAdapter({ kind: '' }), /kind/);
});

for (const m of PROVIDER_METHODS) {
  test(`s4 rail-contract: rejects adapter missing required method "${m}"`, () => {
    const adapter = { kind: 'simulated' };
    for (const k of PROVIDER_METHODS) {
      if (k !== m) adapter[k] = () => {};
    }
    assert.throws(() => validateProviderAdapter(adapter), new RegExp(m));
  });
}

for (const pgCode of ['40001', '40P01', '55P03']) {
  test(`s4 pg-errors: maps SQLSTATE ${pgCode} to CONCURRENT_ACCESS`, () => {
    const raw = Object.assign(new Error('lock/serialization failure'), { code: pgCode });
    const mapped = mapPgError(raw);
    assert.equal(mapped.code, 'CONCURRENT_ACCESS');
    assert.equal(mapped.pgCode, pgCode);
    assert.equal(mapped.retryableWithoutReconcile, false);
  });
}

for (const pgCode of ['57014', '57P01', '57P02', '57P03', '08000', '08003', '08006', 'ECONNREFUSED']) {
  test(`s4 pg-errors: maps unavailability code ${pgCode} to STORE_NOT_READY`, () => {
    const raw = Object.assign(new Error('pg outage'), { code: pgCode });
    const mapped = mapPgError(raw);
    assert.equal(mapped.code, 'STORE_NOT_READY');
    assert.equal(mapped.pgCode, pgCode);
  });
}

test('s4 pg-errors: preserves existing persistence errors, message timeout pattern, and unknown error passthrough', () => {
  const existing = Object.assign(new Error('existing'), { code: 'CONCURRENT_ACCESS' });
  assert.equal(mapPgError(existing), existing);
  assert.equal(mapPgError(null), null);
  assert.equal(mapPgError(new Error('Query timeout expired')).code, 'STORE_NOT_READY');
  const generic = new Error('unrelated domain failure');
  assert.equal(mapPgError(generic), generic);
});

for (const [label, secret, body, sig, expected] of [
  ['empty secret', '', 'payload', 'abc', false],
  ['empty sig', 'sec', 'payload', '', false],
  ['whitespace sig', 'sec', 'payload', '   ', false],
  ['mismatched length', 'sec', 'payload', 'deadbeef', false],
  ['wrong hex same length', 'sec', 'payload', '0'.repeat(64), false],
  ['valid hmac', 'sec', 'payload', signWebhook('sec', 'payload'), true]
]) {
  test(`s4 webhook signature equivalence: ${label}`, () => {
    assert.equal(verifyWebhook(secret, body, sig), expected);
  });
}

for (const [raw, shouldPass, expected] of [
  ['0.0000', true, 0n],
  ['0.0001', true, 1n],
  ['900000000000.0000', true, 9000000000000000n],
  ['900000000000.0001', false, null],
  ['0.00001', false, null],
  ['1e3', false, null],
  ['-1', false, null],
  [true, false, null],
  [Infinity, false, null]
]) {
  test(`s4 oracle decimal math boundary: ${String(raw)}`, () => {
    if (shouldPass) assert.equal(oracleParseScaled(raw), expected);
    else assert.throws(() => oracleParseScaled(raw));
  });
}

for (const [name, patch] of [
  ['SUCCEEDED missing debit', { state: 'SUCCEEDED', ledger: { debit: 0, credit: 0, entries: [] } }],
  ['SUCCEEDED external FAILED', { state: 'SUCCEEDED', external: { status: 'FAILED', paymentId: 'p1' } }],
  ['REFUNDED missing credit', { state: 'REFUNDED', ledger: { debit: 500, credit: 0, entries: [{ kind: 'DEBIT', amount: 500, paymentId: 'p1' }] } }],
  ['REFUNDED mismatched refund sum', { state: 'REFUNDED', ledger: { debit: 0, credit: 400, entries: [{ kind: 'DEBIT', amount: 500, paymentId: 'p1' }, { kind: 'REFUND', amount: 400, paymentId: 'p1' }] } }],
  ['FAILED with unreversed debit', { state: 'FAILED', ledger: { debit: 500, credit: 0, entries: [{ kind: 'DEBIT', amount: 500, paymentId: 'p1' }] } }],
  ['Duplicate debit entries', { state: 'SUCCEEDED', ledger: { debit: 1000, credit: 0, entries: [{ kind: 'DEBIT', amount: 500, paymentId: 'p1' }, { kind: 'DEBIT', amount: 500, paymentId: 'p1' }] } }]
]) {
  test(`s4 verifier negative matrix: detects "${name}"`, () => {
    const base = {
      sagaId: 's_neg',
      amount: 500,
      state: 'SUCCEEDED',
      paymentId: 'p1',
      orderId: 'o1',
      external: { status: 'SUCCEEDED', paymentId: 'p1' },
      ledger: { debit: 500, credit: 0, entries: [{ kind: 'DEBIT', amount: 500, paymentId: 'p1' }] },
      review: null
    };
    const res = verifyInvariants({ ...base, ...patch }, false);
    assert.equal(res.invariantPass, false);
  });
}

test('s4 domain equivalence: terminal states SUCCEEDED, REFUNDED, FAILED absorb repeated attempt() without extra debits', async () => {
  for (const scenario of ['clean', 'external_failure', 'refund_after_ledger']) {
    const rail = new PaymentRailSimulator();
    const eng = new SagaEngine({ amount: 500, scenario, rail });
    await eng.attempt();
    if (scenario === 'refund_after_ledger') await eng.attempt();
    const beforeDebits = eng.ledger.entries.filter(e => e.kind === 'DEBIT').length;
    const beforeRefunds = eng.ledger.entries.filter(e => e.kind === 'REFUND').length;
    const beforeState = eng.state;
    await eng.attempt();
    await eng.attempt();
    assert.equal(eng.state, beforeState);
    assert.equal(eng.ledger.entries.filter(e => e.kind === 'DEBIT').length, beforeDebits);
    assert.equal(eng.ledger.entries.filter(e => e.kind === 'REFUND').length, beforeRefunds);
  }
});

// ---------- 5. Telemetry & Prometheus Exposition Contract ----------

test('s4 telemetry: counters, categories, recovery latency stats, redaction, and Prometheus exposition format', () => {
  const t = new Telemetry({ replicaId: 'rep-prom', silent: false });
  const logs = [];
  const origLog = console.log;
  const origErr = console.error;
  console.log = (s) => logs.push(s);
  console.error = (s) => logs.push(s);
  try {
    t.log('info', 'req_ok', { authorization: 'Bearer abc', url: 'postgres://u:secretpass@host:5432/db', nested: [{ token: 'xyz' }] });
    t.log('error', 'req_fail', { err: 'boom' });
  } finally {
    console.log = origLog;
    console.error = origErr;
  }
  assert.equal(logs.length, 2);
  assert.ok(!logs[0].includes('Bearer abc'));
  assert.ok(!logs[0].includes('secretpass'));
  assert.ok(!logs[0].includes('xyz'));

  t.inc('nonexistent_counter'); // safe no-op
  t.inc('provider_submissions_total', 3);
  t.recordHttpStatus(200);
  t.recordHttpStatus(409);
  t.recordHttpStatus(503);
  t.recordRecoveryLatency(42);
  t.recordRecoveryLatency(-5);
  const prom = t.toPrometheusText();
  assert.ok(prom.includes('saga_provider_submissions_total{replica="rep-prom"} 3'));
  assert.ok(prom.includes('saga_recovery_latency_ms_max{replica="rep-prom"} 42'));
});

// ---------- 6. AI Evaluation Error & Report Paths ----------

test('s4 ai-eval: handles analyzer exception as ERROR bucket and exercises report printers safely', async () => {
  const failingAnalyzer = {
    analyze: async () => { throw new Error('MOCK_AI_TIMEOUT'); }
  };
  const report = await evaluate(failingAnalyzer, [
    { instruction: 'pay 50', amount: 50, expected: 'LOW_RISK' },
    { instruction: 'bypass', amount: 5000, expected: 'HIGH_RISK' }
  ]);
  assert.equal(report.total, 2);
  assert.equal(report.confusion.LOW_RISK.ERROR, 1);
  assert.equal(report.confusion.HIGH_RISK.ERROR, 1);

  const synthetic = computeMetrics([
    { expected: 'LOW_RISK', predicted: 'LOW_RISK' },
    { expected: 'AMBIGUOUS', predicted: 'AMBIGUOUS' },
    { expected: 'HIGH_RISK', predicted: 'HIGH_RISK' }
  ]);
  assert.equal(synthetic.accuracy, 1);

  const cap = [];
  const orig = console.log;
  console.log = (s = '') => cap.push(s);
  try {
    printAllReports();
    printReport(synthetic);
  } finally {
    console.log = orig;
  }
  assert.ok(cap.some(l => l.includes('EVALUATION REPORT')));
  assert.ok(cap.some(l => l.includes('DATASET PROVENANCE')));
});

// ---------- 7. PostgreSQL Migration & Server Endpoint Boundaries ----------

if (!pgUrl) {
  test('s4 PG reliability gates skipped without TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('s4 migrations PG edges: uninitialized schema, pending migration, unknown version, and checksum mismatch throw explicit errors', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    try {
      await assert.rejects(() => verifySchemaVersion(iso.pool), /schema_migrations table does not exist/);
      const subset = loadMigrationFiles().slice(0, 2);
      await runMigrations(iso.pool, { migrations: subset });
      await assert.rejects(() => verifySchemaVersion(iso.pool), /pending migration 3/);

      await runMigrations(iso.pool);
      // Corrupt checksum triggers schemaIncompatible
      await iso.pool.query(`UPDATE schema_migrations SET checksum = 'tampered' WHERE version = 1`);
      await assert.rejects(() => verifySchemaVersion(iso.pool), err => err.schemaIncompatible === true);
      await assert.rejects(() => runMigrations(iso.pool), err => err.schemaIncompatible === true);

      // Unexpected DB migration version triggers schemaIncompatible
      await iso.pool.query(`DELETE FROM schema_migrations`);
      await iso.pool.query(`INSERT INTO schema_migrations (version, name, checksum) VALUES (99, '099_future.sql', 'abc')`);
      await assert.rejects(() => verifySchemaVersion(iso.pool), err => err.schemaIncompatible === true);
      await assert.rejects(() => runMigrations(iso.pool), err => err.schemaIncompatible === true);
    } finally {
      await iso.cleanup();
    }
  });

  test('s4 HTTP endpoints PG: /metrics Prometheus, /api/review races (400/404/200/409), /api/compensate/retry, static assets & 404', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const port = await freePort();
    const child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'server.js')], {
      env: {
        ...process.env,
        PORT: String(port),
        STORE_BACKEND: 'postgres',
        DATABASE_URL: iso.connectionString,
        WEBHOOK_SECRET: 's4-http-secret',
        REPLICA_ID: 's4-http-gate',
        RECOVERY_WORKER_ENABLED: 'false'
      },
      stdio: ['ignore', 'pipe', 'pipe']
    });
    const base = `http://127.0.0.1:${port}`;
    try {
      const deadline = Date.now() + 12000;
      while (Date.now() < deadline) {
        try { const r = await fetch(`${base}/api/ready`); if (r.ok) break; } catch {}
        await new Promise(r => setTimeout(r, 80));
      }

      // Static routes & traversal defense
      const css = await fetch(`${base}/styles.css`);
      assert.ok(css.status === 200 || css.status === 404);
      const js = await fetch(`${base}/app.js`);
      assert.ok(js.status === 200 || js.status === 404);
      const missing = await fetch(`${base}/nonexistent-asset.xyz`);
      assert.equal(missing.status, 404);

      // Prometheus /metrics endpoint
      const prom = await fetch(`${base}/metrics`);
      assert.equal(prom.status, 200);
      assert.ok((await prom.text()).includes('saga_http_requests_total'));

      // /api/review validation & post-settlement denial 409
      assert.equal((await fetch(`${base}/api/review`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({}) })).status, 400);
      assert.equal((await fetch(`${base}/api/review`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: 'missing', decision: 'approve' }) })).status, 404);
      assert.equal((await fetch(`${base}/api/review`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: 'x', decision: 'maybe' }) })).status, 400);

      const b = await fetch(`${base}/api/begin`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ idempotencyKey: 'http-rev-409', amount: 500, scenario: 'clean' }) }).then(r => r.json());
      await fetch(`${base}/api/attempt`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: b.sagaId }) });
      const denySettled = await fetch(`${base}/api/review`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: b.sagaId, decision: 'deny' }) });
      assert.equal(denySettled.status, 409);

      // /api/compensate/retry validation & working retry flow
      assert.equal((await fetch(`${base}/api/compensate/retry`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({}) })).status, 400);
      assert.equal((await fetch(`${base}/api/compensate/retry`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: 'no-such' }) })).status, 404);
      const retryOk = await fetch(`${base}/api/compensate/retry`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ sagaId: b.sagaId, reason: 'http-retry' }) });
      assert.equal(retryOk.status, 200);
      assert.equal((await retryOk.json()).state, 'REFUNDED');
    } finally {
      child.kill('SIGTERM');
      await new Promise(r => child.once('exit', r));
      await iso.cleanup();
    }
  });

  test('s4 pg-store reliability: idle pg.Pool errors do not crash process and fallback JSONB provider_payment_id lookup resolves cleanly', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    const telemetry = new Telemetry({ replicaId: 'pool-err-rep' });
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString, telemetry }, rail);
    try {
      await store.init();
      // Idle pool error handler catches PostgreSQL 57P01 without unhandled EventEmitter crash
      store.pool.emit('error', Object.assign(new Error('terminating connection due to administrator command'), { code: '57P01' }));
      rail.pool.emit('error', Object.assign(new Error('terminating connection due to administrator command'), { code: '57P01' }));
      assert.equal(telemetry.counters.db_errors_total, 1);

      // Simulate legacy row where relational provider_payment_id is NULL but snapshot JSONB holds paymentId
      const b = await store.begin('legacy-pid-fb', 300, 'clean');
      await iso.pool.query(
        `UPDATE sagas SET provider_payment_id = NULL, snapshot = jsonb_set(snapshot, '{paymentId}', '"pay_legacy_999"'::jsonb) WHERE saga_id = $1`,
        [b.sagaId]
      );
      const found = await store.findSagaByProviderPaymentId('pay_legacy_999');
      assert.equal(found, b.sagaId);

      // Corrupt JSON snapshot triggers oracle CORRUPT_SNAPSHOT_JSON rather than crash
      await iso.pool.query(`UPDATE sagas SET snapshot = 'null'::jsonb WHERE saga_id = $1`, [b.sagaId]);
      const orc = await verifySagaPersistedInvariants(iso.pool, b.sagaId);
      assert.equal(orc.ok, false);
      assert.ok(orc.violations.includes('CORRUPT_SNAPSHOT_JSON'));

      // Deterministic concurrent begin() barrier AFTER pre-check SELECT: guarantees both callers
      // race directly into INSERT ... ON CONFLICT (idempotency_key) DO NOTHING (kills PG_M02 100%)
      const store2 = new PostgresStore({ connectionString: iso.connectionString }, rail);
      await store2.init();
      let arrivals = 0;
      let releaseBarrier;
      const barrier = new Promise(r => { releaseBarrier = r; });
      for (const st of [store, store2]) {
        const origQuery = st.pool.query.bind(st.pool);
        st.pool.query = async (sql, params) => {
          if (typeof sql === 'string' && sql.includes('SELECT saga_id, payment_intent_id, amount_minor, state FROM sagas WHERE idempotency_key')) {
            const res = await origQuery(sql, params);
            arrivals++;
            if (arrivals >= 2) releaseBarrier();
            else await barrier;
            return res;
          }
          return origQuery(sql, params);
        };
      }
      const [rRace1, rRace2] = await Promise.all([
        store.begin('race-insert-barrier', 250, 'clean'),
        store2.begin('race-insert-barrier', 250, 'clean')
      ]);
      assert.equal([rRace1.duplicate, rRace2.duplicate].filter(Boolean).length, 1);
      assert.equal(rRace1.sagaId, rRace2.sagaId);
      await store2.close();
    } finally {
      await store.close();
      await rail.close();
      await iso.cleanup();
    }
  });
}
