const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');

const { Store } = require('../src/store');
const { SagaEngine } = require('../src/saga');
const { PaymentRailSimulator } = require('../src/rail');
const { sign } = require('../src/webhook');
const { LLMRiskAnalyzer } = require('../src/ai/risk-analyzer');
const { validateAndEvaluatePolicy } = require('../src/ai/policy');

const ROOT = path.join(__dirname, '..');

function makeTmpDir(label) {
  return fs.mkdtempSync(path.join(os.tmpdir(), `saga-char-${label}-`));
}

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

async function startServer(port, dataDir, extraEnv = {}) {
  const child = spawn(process.execPath, ['src/server.js'], {
    cwd: ROOT,
    env: { ...process.env, PORT: String(port), DATA_DIR: dataDir, WEBHOOK_SECRET: 'char-secret', ...extraEnv },
    stdio: ['ignore', 'ignore', 'pipe']
  });
  let stderr = '';
  child.stderr.on('data', chunk => { stderr += chunk; });
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error('server exited prematurely: ' + stderr);
    try {
      const res = await fetch(`http://127.0.0.1:${port}/api/health`);
      if (res.ok) return child;
    } catch {}
    await new Promise(r => setTimeout(r, 40));
  }
  throw new Error('server health timeout: ' + stderr);
}

async function stopChild(child) {
  if (child && child.exitCode === null) {
    try { child.kill('SIGKILL'); } catch {}
    await Promise.race([once(child, 'exit'), new Promise(r => setTimeout(r, 3000))]);
  }
}

function readDbRows(dbPath) {
  const db = new DatabaseSync(dbPath);
  try {
    return {
      sagas: db.prepare('SELECT saga_id, idempotency_key, snapshot, version, updated_at FROM sagas ORDER BY rowid').all(),
      payments: db.prepare('SELECT * FROM rail_payments ORDER BY rowid').all(),
      events: db.prepare('SELECT * FROM events ORDER BY rowid').all()
    };
  } finally {
    db.close();
  }
}

// ============================================================
// 1. STORAGE CHARACTERIZATION (direct SQLite DB oracle)
// ============================================================

test('char-storage: begin() concurrent duplicate idempotency race recovers winner from DB', () => {
  const dir = makeTmpDir('begin-race');
  const dbPath = path.join(dir, 's.db');
  const storeA = new Store(dbPath, new PaymentRailSimulator());
  const storeB = new Store(dbPath, new PaymentRailSimulator());
  try {
    // storeA inserts key; storeB was hydrated before storeA inserted so storeB.sagas misses it
    const win = storeA.begin('race-idem-1', 1500, 'clean');
    assert.equal(win.duplicate, false);

    // storeB attempts begin() with same key -> hits UNIQUE constraint and hydrates winner
    const loseSame = storeB.begin('race-idem-1', 1500, 'clean');
    assert.equal(loseSame.duplicate, true);
    assert.equal(loseSame.sagaId, win.sagaId);
    assert.equal(loseSame.conflict, null);

    // Conflicting amount on storeB still reports AMOUNT_MISMATCH without modifying DB
    const loseDiff = storeB.begin('race-idem-1', 9999, 'clean');
    assert.equal(loseDiff.duplicate, true);
    assert.equal(loseDiff.sagaId, win.sagaId);
    assert.equal(loseDiff.conflict, 'AMOUNT_MISMATCH');

    const rows = readDbRows(dbPath);
    assert.equal(rows.sagas.length, 1);
    assert.equal(rows.sagas[0].version, 1);
    assert.equal(JSON.parse(rows.sagas[0].snapshot).amount, 1500);
  } finally {
    storeA.close();
    storeB.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('char-storage: direct SagaEngine save() without begin() inserts at v1 and rejects duplicate idempotency key', async () => {
  const dir = makeTmpDir('direct-save');
  const dbPath = path.join(dir, 's.db');
  const storeA = new Store(dbPath, new PaymentRailSimulator());
  const storeB = new Store(dbPath, new PaymentRailSimulator());
  try {
    const e1 = new SagaEngine({ store: storeA, rail: storeA.rail, amount: 800, scenario: 'clean', idempotencyKey: 'shared-direct-key' });
    await e1.attempt();
    assert.equal(e1.state, 'SUCCEEDED');

    const e2 = new SagaEngine({ store: storeB, rail: storeB.rail, amount: 800, scenario: 'clean', idempotencyKey: 'shared-direct-key' });
    assert.throws(() => storeB.save(e2), err => err.code === 'CONCURRENT_ACCESS');

    const rows = readDbRows(dbPath);
    assert.equal(rows.sagas.length, 1);
    assert.equal(rows.sagas[0].saga_id, e1.sagaId);
    assert.equal(rows.sagas[0].version, 1);
    assert.equal(rows.payments.length, 1);
  } finally {
    storeA.close();
    storeB.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('char-storage: events table records, deduplicates via INSERT OR IGNORE, and survives reopen', () => {
  const dir = makeTmpDir('events');
  const dbPath = path.join(dir, 's.db');
  const s1 = new Store(dbPath, new PaymentRailSimulator());
  try {
    assert.equal(s1.hasEvent('evt_1'), false);
    s1.recordEvent({ eventId: 'evt_1', providerPaymentId: 'pay_1', eventType: 'payment', receivedAt: '2026-01-01T00:00:00.000Z', signature: 'sig1' });
    // Duplicate insert with different signature is ignored
    s1.recordEvent({ eventId: 'evt_1', providerPaymentId: 'pay_1', eventType: 'payment', receivedAt: '2026-01-02T00:00:00.000Z', signature: 'sig2' });
    assert.equal(s1.hasEvent('evt_1'), true);
    s1.close();

    const s2 = new Store(dbPath, new PaymentRailSimulator());
    const events = s2.listEvents();
    assert.equal(events.length, 1);
    assert.equal(events[0].event_id, 'evt_1');
    assert.equal(events[0].signature, 'sig1');
    s2.close();
  } finally {
    Store.closeAll();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('char-storage: closed store fails loudly without mutating DB', () => {
  const dir = makeTmpDir('closed');
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator());
  const begun = store.begin('k-closed', 500, 'clean');
  const engine = store.load(begun.sagaId);
  store.close();
  assert.throws(() => store.save(engine), /PERSISTED_STATE_CORRUPT: store is not open/);
  assert.throws(() => store.delete(begun.sagaId), /PERSISTED_STATE_CORRUPT: store is not open/);
  const rows = readDbRows(dbPath);
  assert.equal(rows.sagas.length, 1);
  assert.equal(rows.sagas[0].version, 1);
  fs.rmSync(dir, { recursive: true, force: true });
});

test('char-storage: corrupt legacy JSON migration throws PERSISTED_STATE_CORRUPT and releases file handle', () => {
  const dir = makeTmpDir('bad-legacy');
  const legacyJson = path.join(dir, 'sagas.json');
  const dbPath = path.join(dir, 'sagas.db');
  fs.writeFileSync(legacyJson, '{ invalid json');
  assert.throws(() => new Store(dbPath, new PaymentRailSimulator()), /PERSISTED_STATE_CORRUPT/);
  // Must not leak an open DB handle on Windows
  fs.rmSync(dir, { recursive: true, force: true });
});

test('char-storage: tolerant column migration adds missing columns on older SQLite schemas', () => {
  const dir = makeTmpDir('col-migrate');
  const dbPath = path.join(dir, 's.db');
  const raw = new DatabaseSync(dbPath);
  raw.exec('CREATE TABLE sagas (saga_id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE, snapshot TEXT NOT NULL, version INTEGER NOT NULL, updated_at TEXT NOT NULL)');
  raw.exec('CREATE TABLE rail_payments (payment_id TEXT PRIMARY KEY, order_id TEXT, amount REAL NOT NULL, status TEXT NOT NULL, idempotency_key TEXT, refunded INTEGER NOT NULL DEFAULT 0, refund_id TEXT, created_at TEXT NOT NULL)');
  raw.exec('CREATE TABLE events (event_id TEXT PRIMARY KEY, provider_payment_id TEXT, event_type TEXT NOT NULL, received_at TEXT NOT NULL, payload_hash TEXT, applied_at TEXT)');
  raw.close();

  const store = new Store(dbPath, new PaymentRailSimulator());
  store.close();

  const verifyDb = new DatabaseSync(dbPath);
  const railCols = verifyDb.prepare('PRAGMA table_info(rail_payments)').all().map(c => c.name);
  const eventCols = verifyDb.prepare('PRAGMA table_info(events)').all().map(c => c.name);
  verifyDb.close();
  assert.ok(railCols.includes('provider_payment_id'));
  assert.ok(railCols.includes('payment_attempt_id'));
  assert.ok(eventCols.includes('signature'));
  fs.rmSync(dir, { recursive: true, force: true });
});

// ============================================================
// 2. PAYMENT DOMAIN CHARACTERIZATION
// ============================================================

test('char-domain: applyEvent guards (missing eventId, payment mismatch, duplicate, amount mismatch, stale)', async () => {
  const dir = makeTmpDir('apply-evt');
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator({ failMode: 'crash_after_success' }));
  try {
    const { sagaId } = await store.begin('evt-guards', 1200, 'crash_after_success');
    const engine = store.load(sagaId);
    await engine.attempt();
    assert.equal(engine.state, 'EXTERNAL_UNKNOWN');

    assert.throws(() => engine.applyEvent({ providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED' }), /EVENT_ID_REQUIRED/);

    const mismatch = engine.applyEvent({ eventId: 'e1', providerPaymentId: 'pay_wrong', status: 'SUCCEEDED', amount: 1200 });
    assert.equal(mismatch.applied, false);
    assert.equal(mismatch.reason, 'PAYMENT_MISMATCH');

    const badAmt = engine.applyEvent({ eventId: 'e2', providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED', amount: 999 });
    assert.equal(badAmt.applied, false);
    assert.equal(badAmt.reason, 'AMOUNT_MISMATCH');
    assert.equal(engine.state, 'EXTERNAL_UNKNOWN');
    assert.equal(engine.ledger.entries.length, 0);

    // Replay of recorded badAmt eventId returns DUPLICATE_EVENT
    const dup = engine.applyEvent({ eventId: 'e2', providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED', amount: 1200 });
    assert.equal(dup.applied, false);
    assert.equal(dup.reason, 'DUPLICATE_EVENT');

    // Valid event reconciles to SUCCEEDED with 1 debit
    const ok = engine.applyEvent({ eventId: 'e3', providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED', amount: 1200 });
    assert.equal(ok.applied, true);
    assert.equal(ok.reason, 'RECONCILED');
    assert.equal(engine.state, 'SUCCEEDED');

    // Stale FAILED event after SUCCEEDED does not regress terminal state
    const stale = engine.applyEvent({ eventId: 'e4', providerPaymentId: engine.providerPaymentId, status: 'FAILED', amount: 1200 });
    assert.equal(stale.applied, false);
    assert.equal(stale.reason, 'STALE_EVENT');
    assert.equal(engine.state, 'SUCCEEDED');
    assert.equal(engine.ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('char-domain: faultPoint before_submit and after_ack_before_local_commit resume deterministically', async () => {
  const dir = makeTmpDir('fault-points');
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator());
  try {
    const b1 = await store.begin('fp-before', 700, 'clean');
    const e1 = store.load(b1.sagaId);
    e1.faultPoint = 'before_submit';
    await e1.attempt();
    assert.equal(e1.state, 'AUTHORIZED');
    assert.equal(e1.paymentId, null);
    assert.equal(e1.ledger.debit, 0);
    await e1.attempt();
    assert.equal(e1.state, 'SUCCEEDED');
    assert.equal(e1.ledger.debit, 700);

    const b2 = await store.begin('fp-after-ack', 900, 'clean');
    const e2 = store.load(b2.sagaId);
    e2.faultPoint = 'after_ack_before_local_commit';
    await e2.attempt();
    assert.equal(e2.state, 'PROCESSING');
    assert.equal(e2.external.status, 'SUCCEEDED');
    assert.equal(e2.ledger.debit, 0);
    await e2.attempt();
    assert.equal(e2.state, 'SUCCEEDED');
    assert.equal(e2.ledger.debit, 900);
    assert.equal(e2.ledger.entries.filter(x => x.kind === 'DEBIT').length, 1);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('char-domain: compensate handles refund_unknown and refund_failure without fabricating REFUND ledger entries', async () => {
  const dir = makeTmpDir('comp-fail');
  const dbPath = path.join(dir, 's.db');
  const rail = new PaymentRailSimulator({ refundFailMode: 'refund_failure' });
  const store = new Store(dbPath, rail);
  try {
    const b1 = await store.begin('ref-fail', 500, 'clean');
    const e1 = store.load(b1.sagaId);
    await e1.attempt();
    assert.equal(e1.state, 'SUCCEEDED');
    e1.compensate('order cancelled');
    assert.equal(e1.state, 'COMPENSATING');
    assert.equal(e1.ledger.entries.filter(x => x.kind === 'REFUND').length, 0);
    assert.equal(e1.ledger.credit, 0);

    rail._refundFailMode = 'refund_unknown';
    const b2 = await store.begin('ref-unk', 600, 'clean');
    const e2 = store.load(b2.sagaId);
    await e2.attempt();
    e2.compensate('order cancelled');
    assert.equal(e2.state, 'EXTERNAL_UNKNOWN');
    assert.equal(e2.external.status, 'UNKNOWN');
    assert.equal(e2.ledger.entries.filter(x => x.kind === 'REFUND').length, 0);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('char-domain: resolveReview rejects when no PENDING review exists', () => {
  const engine = new SagaEngine({ amount: 500, scenario: 'clean', rail: new PaymentRailSimulator() });
  assert.deepEqual(engine.resolveReview('approve'), { applied: false, reason: 'NO_PENDING_REVIEW', state: 'CREATED' });
});

// ============================================================
// 3. HTTP API & WEBHOOK CHARACTERIZATION (port 0, clean lifecycle)
// ============================================================

test('char-http: health, scenarios, static traversal protection, 404/400 validation, and webhook error boundaries', async () => {
  const dir = makeTmpDir('http');
  const port = await freePort();
  const child = await startServer(port, dir);
  const base = `http://127.0.0.1:${port}`;
  try {
    const health = await fetch(`${base}/api/health`);
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { ok: true, service: 'saga-runtime', version: '3.0' });

    const scenarios = await fetch(`${base}/api/scenarios`);
    assert.equal(scenarios.status, 200);
    assert.equal((await scenarios.json()).length, 7);

    const html = await fetch(`${base}/`);
    assert.equal(html.status, 200);
    assert.match(html.headers.get('content-type') || '', /text\/html/);

    const traversal = await fetch(`${base}/../package.json`);
    assert.equal(traversal.status, 404);

    for (const ep of ['/api/attempt', '/api/reconcile', '/api/retry', '/api/compensate', '/api/review']) {
      const r = await fetch(`${base}${ep}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: 'saga_missing', decision: 'approve' })
      });
      assert.equal(r.status, 404, `${ep} should 404 on unknown sagaId`);
    }

    const badAmount = await fetch(`${base}/api/begin`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ idempotencyKey: 'bad-amt', amount: -5, scenario: 'clean' })
    });
    assert.equal(badAmount.status, 400);

    const badAnalyze = await fetch(`${base}/api/analyze`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ amount: 500 })
    });
    assert.equal(badAnalyze.status, 400);

    // Invalid signature rejected with 401
    const badSig = await fetch(`${base}/webhooks/payment`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-webhook-signature': '   ' },
      body: JSON.stringify({ eventId: 'e1', providerPaymentId: 'p1', status: 'SUCCEEDED' })
    });
    assert.equal(badSig.status, 401);

    // Valid signature for unknown payment records event without creating any saga
    const raw = JSON.stringify({ eventId: 'evt_orphan', providerPaymentId: 'pay_unknown', status: 'SUCCEEDED' });
    const orphan = await fetch(`${base}/webhooks/payment`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sign('char-secret', raw) },
      body: raw
    });
    assert.equal(orphan.status, 200);
    assert.equal((await orphan.json()).reason, 'UNKNOWN_PAYMENT');

    const rows = readDbRows(path.join(dir, 'sagas.db'));
    assert.equal(rows.sagas.length, 0);
    assert.equal(rows.events.length, 1);
  } finally {
    await stopChild(child);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

// ============================================================
// 4. AI POLICY & LLMRiskAnalyzer CHARACTERIZATION (mocked fetch)
// ============================================================

test('char-ai: LLMRiskAnalyzer retries 429/5xx, fails fast on 400, handles timeouts, and validates schema', async () => {
  const originalFetch = global.fetch;
  try {
    // 1. Retry on 429 then succeed with markdown-wrapped JSON
    let calls = 0;
    global.fetch = async () => {
      calls++;
      if (calls === 1) return { ok: false, status: 429 };
      return {
        ok: true,
        status: 200,
        json: async () => ({
          choices: [{
            message: {
              content: '```json\n{"risk_level":"LOW_RISK","intent_clear":true,"amount_consistent":true,"requires_confirmation":false,"reason_codes":["CLEAR_AMOUNT"],"rationale":"ok","structured_intent":{"expected_amount":500,"currency":"INR","confidence":0.95}}\n```'
            }
          }]
        })
      };
    };
    const analyzer = new LLMRiskAnalyzer({ apiKey: 'test-key', retryDelayMs: 1, maxRetries: 2 });
    const res = await analyzer.analyze({ instruction: 'Pay 500 for books', amount: 500 });
    assert.equal(calls, 2);
    assert.equal(res.risk_level, 'LOW_RISK');

    // 2. Fail fast on 401 without retrying
    let authCalls = 0;
    global.fetch = async () => {
      authCalls++;
      return { ok: false, status: 401 };
    };
    await assert.rejects(() => analyzer.analyze({ instruction: 'Pay 500', amount: 500 }), /API returned 401/);
    assert.equal(authCalls, 1);

    // 3. Timeout behavior (AbortError): currently risk-analyzer.js:98 constructs
    //    `new Error('timeout')` without preserving `name = 'AbortError'`, so
    //    line 67 breaks after 1 attempt instead of retrying. Characterized here
    //    before fixing the retry check.
    let abortCalls = 0;
    global.fetch = async () => {
      abortCalls++;
      const err = new Error('aborted');
      err.name = 'AbortError';
      throw err;
    };
    await assert.rejects(() => analyzer.analyze({ instruction: 'Pay 500', amount: 500 }), /timeout/);
    assert.equal(abortCalls, 1);

    // 4. Gemini provider adapter + invalid schema rejection
    global.fetch = async () => ({
      ok: true,
      status: 200,
      json: async () => ({
        candidates: [{
          content: {
            parts: [{
              text: JSON.stringify({
                risk_level: 'LOW_RISK',
                intent_clear: true,
                amount_consistent: true,
                requires_confirmation: false,
                reason_codes: ['INVALID_CODE_NOT_IN_ENUM']
              })
            }]
          }
        }]
      })
    });
    const gemini = new LLMRiskAnalyzer({ provider: 'gemini', apiKey: 'test-key', retryDelayMs: 1, maxRetries: 0 });
    await assert.rejects(() => gemini.analyze({ instruction: 'Pay 500', amount: 500 }), /UNKNOWN_REASON_CODE/);
  } finally {
    global.fetch = originalFetch;
  }
});

test('char-ai: validateAndEvaluatePolicy fails safe when AI output is malformed or unavailable', () => {
  const blocked = validateAndEvaluatePolicy({ risk_level: 'INVALID' }, { instruction: 'Pay', amount: -10 });
  assert.equal(blocked.decision, 'BLOCK');
  assert.deepEqual(blocked.ruleViolations, ['AMOUNT_NOT_POSITIVE']);

  const unavailable = validateAndEvaluatePolicy(null, { instruction: 'Pay 500', amount: 500 });
  assert.equal(unavailable.decision, 'ALLOW');
  assert.equal(unavailable.riskFlag, 'ANALYZER_UNAVAILABLE');
});
