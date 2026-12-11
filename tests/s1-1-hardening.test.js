// S1.1 Hardening tests:
// - Pre-execution async-guard rejection (no started write, no side effect, no unhandled rejection)
// - Delayed async adapter completion (attempt, retry, *Async, safety scorecard await persistence)
// - Explicit versioned snapshot / CAS consistency & deep-clone isolation
// - HTTP status mapping (409 CONCURRENT_ACCESS, 400 validation/JSON, 404 unknown route) & SQLite adapter edge branches

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('path');

const { Store, AsyncSqliteAdapter } = require('../src/persistence/sqlite-store');
const { PERSISTENCE_ERRORS, assertPersistenceAdapter } = require('../src/persistence/contract');
const { PaymentRailSimulator } = require('../src/rail');
const { buildScorecard } = require('../src/safety-scorecard');

const ROOT = path.join(__dirname, '..');

function delay(ms = 12) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function makeDelayedAdapter(store, counts) {
  const base = store.asAsync();
  return assertPersistenceAdapter({
    isAsync: true,
    async init() { counts.init++; await delay(5); return base.init(); },
    async begin(k, amt, sc, opt) { counts.begin++; await delay(10); return base.begin(k, amt, sc, opt); },
    async load(id) { counts.load++; await delay(10); return base.load(id); },
    async getVersionedSnapshot(id) { counts.getVersionedSnapshot++; await delay(10); return base.getVersionedSnapshot(id); },
    async getSnapshot(id) { await delay(5); return base.getSnapshot(id); },
    async getVersion(id) { await delay(5); return base.getVersion(id); },
    async save(saga, exp) { counts.save++; await delay(15); return base.save(saga, exp); },
    async delete(id) { counts.delete++; await delay(5); return base.delete(id); },
    async list() { return base.list(); },
    async hasEvent(id) { counts.hasEvent++; await delay(10); return base.hasEvent(id); },
    async recordEvent(evt) { counts.recordEvent++; await delay(10); return base.recordEvent(evt); },
    async listEvents() { return base.listEvents(); },
    async findSagaByProviderPaymentId(pid) { return base.findSagaByProviderPaymentId(pid); },
    async withLock(id, fn) { return base.withLock(id, fn); },
    async healthCheck() { return base.healthCheck(); },
    async close() { return base.close(); }
  });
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

async function startServer(port, dataDir) {
  const child = spawn(process.execPath, ['src/server.js'], {
    cwd: ROOT,
    env: { ...process.env, PORT: String(port), DATA_DIR: dataDir, WEBHOOK_SECRET: 's11-secret' },
    stdio: ['ignore', 'ignore', 'pipe', 'ipc']
  });
  let stderr = '';
  child.stderr.on('data', c => { stderr += c; });
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error('server exited prematurely: ' + stderr);
    try {
      const r = await fetch(`http://127.0.0.1:${port}/api/health`);
      if (r.ok) return child;
    } catch {}
    await delay(30);
  }
  throw new Error('server timeout: ' + stderr);
}

async function stopGracefully(child) {
  if (!child || child.exitCode !== null) return;
  if (child.connected) {
    try { child.send('shutdown'); } catch {}
  } else {
    try { child.kill('SIGTERM'); } catch {}
  }
  await Promise.race([once(child, 'exit'), delay(3000)]);
  if (child.exitCode === null) {
    try { child.kill('SIGKILL'); } catch {}
    await Promise.race([once(child, 'exit'), delay(1000)]);
  }
}

test('s1.1 async-guard: sync methods reject BEFORE any async save/hasEvent starts, zero mutations, zero unhandled rejections', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-guard-'));
  const rail = new PaymentRailSimulator();
  const baseStore = new Store(path.join(dir, 's.db'), rail);
  const counts = { init: 0, begin: 0, load: 0, getVersionedSnapshot: 0, save: 0, delete: 0, hasEvent: 0, recordEvent: 0 };
  const unhandled = [];
  const onUnhandled = (reason) => unhandled.push(reason);
  process.on('unhandledRejection', onUnhandled);
  try {
    const adapter = makeDelayedAdapter(baseStore, counts);
    const { SagaEngine } = require('../src/saga');

    // Sync guard on review flow
    const gated = await adapter.begin('guard-review', 1200, 'clean', {
      review: { status: 'PENDING', source: 'RISK_CLASSIFIER', flag: 'HIGH_RISK', requirements: ['RISK_ADJUDICATION:HIGH_RISK'] }
    });
    const gatedEngine = new SagaEngine({ sagaId: gated.sagaId, idempotencyKey: 'guard-review', amount: 1200, scenario: 'clean', store: adapter, rail, snapshot: await adapter.getSnapshot(gated.sagaId), expectedVersion: 1 });
    assert.throws(() => gatedEngine.resolveReview('approve'), (err) => err.code === PERSISTENCE_ERRORS.ASYNC_STORE_REQUIRES_ASYNC_METHOD);

    // Sync guard on reconcile, applyEvent, compensate on an EXTERNAL_UNKNOWN saga
    const begun = await adapter.begin('guard-sync', 1500, 'crash_after_success');
    const engine = await adapter.load(begun.sagaId);
    await engine.attempt();
    assert.equal(engine.state, 'EXTERNAL_UNKNOWN');
    const versionBefore = await adapter.getVersion(begun.sagaId);
    const savesBefore = counts.save;

    assert.throws(() => engine.reconcile(), (err) => err.code === PERSISTENCE_ERRORS.ASYNC_STORE_REQUIRES_ASYNC_METHOD);
    assert.throws(() => engine.applyEvent({ eventId: 'evt_sync_reject', providerPaymentId: engine.providerPaymentId, status: 'SUCCEEDED', amount: 1500 }), (err) => err.code === PERSISTENCE_ERRORS.ASYNC_STORE_REQUIRES_ASYNC_METHOD);
    assert.throws(() => engine.compensate('manual'), (err) => err.code === PERSISTENCE_ERRORS.ASYNC_STORE_REQUIRES_ASYNC_METHOD);

    // Wait longer than adapter delay to prove no background Promise started or committed
    await delay(40);
    assert.equal(counts.save, savesBefore, 'save() must never be invoked by blocked sync methods');
    assert.equal(counts.hasEvent, 0, 'hasEvent() must never be invoked by blocked sync applyEvent()');
    assert.equal(counts.recordEvent, 0, 'recordEvent() must never be invoked by blocked sync applyEvent()');
    assert.equal(await adapter.getVersion(begun.sagaId), versionBefore, 'DB version must remain untouched');
    assert.equal((await adapter.getSnapshot(begun.sagaId)).state, 'EXTERNAL_UNKNOWN', 'DB state must remain untouched');
    assert.equal(unhandled.length, 0, 'no unhandled promise rejections allowed');

    // Async path still works cleanly after sync rejections
    await engine.reconcileAsync();
    assert.equal(engine.state, 'SUCCEEDED');
    assert.equal((await adapter.getSnapshot(begun.sagaId)).state, 'SUCCEEDED');
    assert.equal(engine.ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);
  } finally {
    process.off('unhandledRejection', onUnhandled);
    baseStore.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s1.1 delayed-async: attempt, retry, resolveReviewAsync, reconcileAsync, compensateAsync, and buildScorecard wait for durable writes', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-delay-'));
  const rail = new PaymentRailSimulator();
  const baseStore = new Store(path.join(dir, 's.db'), rail);
  const counts = { init: 0, begin: 0, load: 0, getVersionedSnapshot: 0, save: 0, delete: 0, hasEvent: 0, recordEvent: 0 };
  try {
    const adapter = makeDelayedAdapter(baseStore, counts);
    const begun = await adapter.begin('delay-1', 2000, 'timeout_after_submit');
    const engine = await adapter.load(begun.sagaId);

    const res1 = await engine.attempt();
    assert.equal(res1.state, 'EXTERNAL_UNKNOWN');
    assert.equal((await adapter.getSnapshot(begun.sagaId)).state, 'EXTERNAL_UNKNOWN');

    // Retry while unresolved is rejected synchronously/cleanly after load, no duplicate money
    const deniedRetry = await engine.retry();
    assert.equal(deniedRetry.allowed, false);

    await engine.reconcileAsync();
    assert.equal((await adapter.getSnapshot(begun.sagaId)).state, 'SUCCEEDED');
    assert.equal((await adapter.getSnapshot(begun.sagaId)).ledger.entries.filter(e => e.kind === 'DEBIT').length, 1);

    await engine.compensateAsync('refund customer');
    const snapAfterRefund = await adapter.getSnapshot(begun.sagaId);
    assert.equal(snapAfterRefund.state, 'REFUNDED');
    assert.equal(snapAfterRefund.ledger.entries.filter(e => e.kind === 'REFUND').length, 1);

    // buildScorecard must resolve only after its gated flow completes
    const scorecard = await buildScorecard();
    assert.equal(scorecard.sections['gated money flow (observed run)'].holdsReviewBlocksMoney, true);
    assert.equal(scorecard.sections['gated money flow (observed run)'].holdsExactOneShot, true);
  } finally {
    baseStore.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s1.1 versioned-snapshot: stale snapshot keeps original expectedVersion despite separate fresh read; shared mutations isolated; CAS rejects stale writer', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-cas-'));
  const dbPath = path.join(dir, 'cas.db');
  const railA = new PaymentRailSimulator();
  const railB = new PaymentRailSimulator();
  const storeA = new Store(dbPath, railA);
  let storeB = null;
  try {
    const a = storeA.asAsync();

    const begun = await a.begin('cas-1', 900, 'clean');
    const staleEngine = await a.load(begun.sagaId); // hydrated at version 1
    assert.equal(staleEngine._expectedVersion, 1);

    // Open second Store instance after begin so its startup hydration sees v1
    storeB = new Store(dbPath, railB);
    const b = storeB.asAsync();

    // Mutating returned snapshot from getVersionedSnapshot must not alter stored copy
    const vs1 = await a.getVersionedSnapshot(begun.sagaId);
    assert.equal(vs1.version, 1);
    vs1.snapshot.state = 'FORGED_IN_CALLER';
    const vs1Again = await a.getVersionedSnapshot(begun.sagaId);
    assert.equal(vs1Again.snapshot.state, 'CREATED');

    // Process B advances DB from v1 -> v2
    const freshEngineB = await b.load(begun.sagaId);
    await freshEngineB.attempt();
    assert.equal((await b.getVersionedSnapshot(begun.sagaId)).version, 2);

    // Even if caller reads fresh version separately on A, staleEngine still remembers v1 decision base
    const separateFreshRead = await a.getVersionedSnapshot(begun.sagaId);
    assert.equal(separateFreshRead.version, 2);
    assert.equal(staleEngine._expectedVersion, 1);

    // Stale write must be rejected with CONCURRENT_ACCESS and DB stays SUCCEEDED at v2
    await assert.rejects(
      () => a.save(staleEngine, staleEngine._expectedVersion),
      (err) => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
    );
    const dbCheck = await b.getVersionedSnapshot(begun.sagaId);
    assert.equal(dbCheck.version, 2);
    assert.equal(dbCheck.snapshot.state, 'SUCCEEDED');

    // Repeated explicit save with same expectedVersion=2 fails on second write
    freshEngineB.timeline.push({ type: 'TEST_NOTE', timestamp: new Date().toISOString() });
    await b.save(freshEngineB, 2);
    assert.equal(await b.getVersion(begun.sagaId), 3);
    await assert.rejects(
      () => b.save(freshEngineB, 2),
      (err) => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
    );
  } finally {
    storeA.close();
    if (storeB) storeB.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s1.1 sqlite-branches: error paths, delete invalid JSON, close lifecycle, AsyncSqliteAdapter parity', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-sqlite-'));
  const rail = new PaymentRailSimulator();
  const store = new Store(path.join(dir, 'b.db'), rail);
  try {
    const adapter = new AsyncSqliteAdapter(store);
    assert.equal(adapter.isAsync, true);
    assert.equal(await adapter.getVersionedSnapshot('missing'), null);
    assert.equal(await adapter.getSnapshot('missing'), null);
    assert.equal(await adapter.getVersion('missing'), null);

    // Empty / missing idempotency key fails cleanly
    assert.throws(() => store.begin('', 100), (e) => e.code === PERSISTENCE_ERRORS.IDEMPOTENCY_KEY_REQUIRED);
    // Amount mismatch on duplicate key reports conflict cleanly without mutation
    const ok = store.begin('dup-key', 500, 'clean');
    assert.equal(store.begin('dup-key', 500, 'clean').duplicate, true);
    const conflictRes = store.begin('dup-key', 501, 'clean');
    assert.equal(conflictRes.duplicate, true);
    assert.equal(conflictRes.conflict, 'AMOUNT_MISMATCH');

    // Corrupt snapshot JSON in row -> getVersionedSnapshot & fresh Store load throw PERSISTED_STATE_CORRUPT; delete still removes row
    store.db.prepare('INSERT INTO sagas (saga_id, idempotency_key, snapshot, version, updated_at) VALUES (?, ?, ?, ?, ?)').run(
      'saga_corrupt', 'corrupt-key', '{not-json', 1, new Date().toISOString()
    );
    assert.throws(() => store.getVersionedSnapshot('saga_corrupt'), (e) => e.code === PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT);
    assert.throws(() => new Store(path.join(dir, 'b.db'), new PaymentRailSimulator()), (e) => e.code === PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT);
    assert.deepEqual(store.delete('saga_corrupt'), { deleted: true });
    assert.deepEqual(store.delete('saga_corrupt'), { deleted: false });
    assert.equal(store.load(ok.sagaId).sagaId, ok.sagaId);

    // Closed store healthCheck and rejection
    await adapter.close();
    const hc = await adapter.healthCheck();
    assert.equal(hc.ok, false);
    assert.throws(() => store.listEvents(), (e) => e.code === PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT || e.code === PERSISTENCE_ERRORS.STORE_NOT_READY);
    assert.throws(() => store.begin('after-close', 100), (e) => e.code === PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT || e.code === PERSISTENCE_ERRORS.STORE_NOT_READY);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s1.1 http-status-mapping: 400 validation/JSON, 404 unknown route, and 409 on stale concurrent CAS write', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-http-'));
  const port = await freePort();
  const child = await startServer(port, dir);
  const base = `http://127.0.0.1:${port}`;
  try {
    // Unknown API route -> 404
    const missingApi = await fetch(`${base}/api/does-not-exist`, { method: 'POST', body: '{}' });
    assert.equal(missingApi.status, 404);

    // Malformed JSON -> 400 INVALID_JSON
    const badJson = await fetch(`${base}/api/begin`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{bad' });
    assert.equal(badJson.status, 400);
    assert.equal((await badJson.json()).error, 'INVALID_JSON');

    // Missing sagaId -> 400
    for (const ep of ['/api/attempt', '/api/reconcile', '/api/retry', '/api/compensate', '/api/review']) {
      const r = await fetch(`${base}${ep}`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' });
      assert.equal(r.status, 400, `${ep} missing sagaId should return 400`);
    }

    // Amount mismatch on /api/begin duplicate key -> 400 AMOUNT_MISMATCH
    const b1 = await (await fetch(`${base}/api/begin`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ idempotencyKey: 'http-conflict-amt', amount: 1000, scenario: 'clean' })
    })).json();
    const mismatch = await fetch(`${base}/api/begin`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ idempotencyKey: 'http-conflict-amt', amount: 2000, scenario: 'clean' })
    });
    assert.equal(mismatch.status, 200);
    assert.equal((await mismatch.json()).conflict, 'AMOUNT_MISMATCH');

    // Concurrent external write from second Store causes server's hydrated stale load (or concurrent race) -> 409
    const port2 = await freePort();
    const child2 = await startServer(port2, dir);
    const base2 = `http://127.0.0.1:${port2}`;
    try {
      const r1 = await fetch(`${base}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: b1.sagaId })
      });
      assert.equal(r1.status, 200);
      // child2 still holds stale hydrated state from startup -> 409 CONCURRENT_ACCESS
      const r2 = await fetch(`${base2}/api/attempt`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sagaId: b1.sagaId })
      });
      assert.equal(r2.status, 409);
      assert.match((await r2.json()).error, /CONCURRENT_ACCESS/);
    } finally {
      await stopGracefully(child2);
    }
  } finally {
    await stopGracefully(child);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s1.1 refund-idempotency: failed refund leaves external SUCCEEDED yet second compensate() is blocked by compensationCount', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-ref-'));
  let refundCalls = 0;
  const rail = new PaymentRailSimulator();
  const origRefund = rail.refundPayment.bind(rail);
  rail.refundPayment = (paymentId, amount, key) => {
    refundCalls++;
    if (refundCalls === 1) return { status: 'DECLINED', refundId: null };
    return origRefund(paymentId, amount, key);
  };
  const store = new Store(path.join(dir, 'r.db'), rail);
  try {
    const adapter = store.asAsync();
    const begun = await adapter.begin('ref-fail-once', 800, 'clean');
    const engine = await adapter.load(begun.sagaId);
    await engine.attempt();
    assert.equal(engine.state, 'SUCCEEDED');

    await engine.compensateAsync('first attempt fails externally');
    assert.equal(refundCalls, 1);
    assert.equal(engine.compensationCount, 1);
    assert.equal(engine.external.status, 'SUCCEEDED');
    assert.equal(engine.state, 'COMPENSATING');

    await engine.compensateAsync('duplicate retry must not double-issue refund');
    assert.equal(refundCalls, 1, 'second compensate must not invoke rail.refundPayment again');
    assert.equal(engine.ledger.entries.filter(e => e.kind === 'REFUND').length, 0);
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('s1.1 tx-rollback: mid-save failure rolls back snapshot update and leaves SQLite transaction clean', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 's11-rb-'));
  const rail = new PaymentRailSimulator();
  const store = new Store(path.join(dir, 'rb.db'), rail);
  try {
    const adapter = store.asAsync();
    const begun = await adapter.begin('rb-1', 600, 'clean');
    const engine = await adapter.load(begun.sagaId);
    await engine.attempt();
    const vBefore = await adapter.getVersion(begun.sagaId);
    assert.equal(vBefore, 2);

    // Force an error mid-transaction AFTER updateSaga.run() succeeds by setting an invalid _pendingEvent (NULL event_id violates PK/NOT NULL or getPaymentRecord throws)
    const origGet = rail.getPaymentRecord.bind(rail);
    rail.getPaymentRecord = () => { throw new Error('INJECTED_MID_TX_RAIL_FAILURE'); };
    engine.timeline.push({ type: 'SHOULD_ROLL_BACK', timestamp: new Date().toISOString() });
    await assert.rejects(() => adapter.save(engine, vBefore), /INJECTED_MID_TX_RAIL_FAILURE/);

    // Restore rail and confirm DB rolled back completely AND SQLite connection can immediately commit a subsequent write
    rail.getPaymentRecord = origGet;
    const snap = await adapter.getVersionedSnapshot(begun.sagaId);
    assert.equal(snap.version, 2, 'version must not advance after mid-tx failure');
    assert.ok(!snap.snapshot.timeline.some(t => t.type === 'SHOULD_ROLL_BACK'), 'timeline write must roll back cleanly');

    const fresh = await adapter.load(begun.sagaId);
    fresh.timeline.push({ type: 'AFTER_ROLLBACK', timestamp: new Date().toISOString() });
    await adapter.save(fresh, 2);
    assert.equal(await adapter.getVersion(begun.sagaId), 3, 'subsequent write on same DB connection must succeed cleanly');
  } finally {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
