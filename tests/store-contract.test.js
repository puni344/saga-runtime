// Reusable Persistence Adapter Contract Suite.
// Designed to execute identically against SqliteStore.asAsync() in S1
// and PostgresStore in S2.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');

const { Store } = require('../src/store');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PaymentRailSimulator } = require('../src/rail');
const { PostgresProviderRail } = require('../src/rail-durable');
const { PERSISTENCE_ERRORS, assertPersistenceAdapter } = require('../src/persistence/contract');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

function runPersistenceContractTests(suiteName, createContext) {
  test(`${suiteName}: adapter implements full persistence contract and healthCheck`, async () => {
    const ctx = await createContext();
    try {
      assertPersistenceAdapter(ctx.adapter);
      await ctx.adapter.init();
      const hc = await ctx.adapter.healthCheck();
      assert.equal(hc.ok, true);
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: begin() enforces non-empty idempotencyKey and handles duplicate/conflict`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      await assert.rejects(
        () => ctx.adapter.begin('', 1000, 'clean'),
        err => err.code === PERSISTENCE_ERRORS.IDEMPOTENCY_KEY_REQUIRED
      );
      await assert.rejects(
        () => ctx.adapter.begin(null, 1000, 'clean'),
        err => err.code === PERSISTENCE_ERRORS.IDEMPOTENCY_KEY_REQUIRED
      );

      const first = await ctx.adapter.begin('contract-k1', 1200, 'clean');
      assert.equal(first.duplicate, false);
      assert.ok(first.sagaId);

      const dup = await ctx.adapter.begin('contract-k1', 1200, 'clean');
      assert.equal(dup.duplicate, true);
      assert.equal(dup.sagaId, first.sagaId);
      assert.equal(dup.conflict, null);

      const mismatch = await ctx.adapter.begin('contract-k1', 9999, 'clean');
      assert.equal(mismatch.duplicate, true);
      assert.equal(mismatch.sagaId, first.sagaId);
      assert.equal(mismatch.conflict, 'AMOUNT_MISMATCH');

      const snap = await ctx.adapter.getSnapshot(first.sagaId);
      assert.equal(snap.amount, 1200);
      assert.equal(await ctx.adapter.getVersion(first.sagaId), 1);
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: authoritative version CAS rejects stale writers with CONCURRENT_ACCESS`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      const { sagaId } = await ctx.adapter.begin('contract-cas', 1500, 'crash_after_success');
      const adapter2 = await ctx.openSecondAdapter();
      try {
        const e1 = await ctx.adapter.load(sagaId);
        const e2 = await adapter2.load(sagaId);
        assert.equal(await ctx.adapter.getVersion(sagaId), 1);

        await e1.attempt();
        assert.equal(await ctx.adapter.getVersion(sagaId), 2);
        assert.equal(await adapter2.getVersion(sagaId), 2);

        // e2 still holds stale local snapshot/version from before e1 committed
        await assert.rejects(
          () => e2.attempt(),
          err => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
        );
        assert.equal((await ctx.adapter.getSnapshot(sagaId)).paymentId, e1.paymentId);
      } finally {
        await adapter2.close();
      }
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: atomic save persists saga, payment, and event; duplicate event is ignored`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      const { sagaId } = await ctx.adapter.begin('contract-atomic', 2000, 'crash_after_success');
      const engine = await ctx.adapter.load(sagaId);
      await engine.attempt();
      assert.equal(engine.state, 'EXTERNAL_UNKNOWN');

      const evRes = await engine.applyEventAsync({
        eventId: 'evt_contract_1',
        providerPaymentId: engine.providerPaymentId,
        status: 'SUCCEEDED',
        amount: 2000,
        signature: 'sig_abc'
      });
      assert.equal(evRes.applied, true);
      assert.equal(await ctx.adapter.hasEvent('evt_contract_1'), true);

      const recDup = await ctx.adapter.recordEvent({
        eventId: 'evt_contract_1',
        providerPaymentId: engine.providerPaymentId,
        eventType: 'payment',
        signature: 'sig_other'
      });
      assert.equal(recDup.inserted, false);
      const events = await ctx.adapter.listEvents();
      assert.equal(events.length, 1);
      assert.equal(events[0].signature, 'sig_abc');
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: second adapter observes committed sagas and providerPaymentIds without restart`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      const adapter2 = await ctx.openSecondAdapter();
      try {
        const { sagaId } = await ctx.adapter.begin('contract-live-read', 750, 'clean');
        const e1 = await ctx.adapter.load(sagaId);
        await e1.attempt();

        const listed = await adapter2.list();
        assert.ok(listed.includes(sagaId));
        const foundId = await adapter2.findSagaByProviderPaymentId(e1.providerPaymentId);
        assert.equal(foundId, sagaId);
        const snap = await adapter2.getSnapshot(sagaId);
        assert.equal(snap.state, 'SUCCEEDED');
        assert.equal(snap.ledger.debit, 750);
        assert.equal(await adapter2.getVersion(sagaId), 2);
      } finally {
        await adapter2.close();
      }
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: delete(sagaId) removes only target saga and its rail payment, leaving others intact`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      const a = await ctx.adapter.begin('contract-del-a', 1000, 'clean');
      const b = await ctx.adapter.begin('contract-del-b', 2000, 'clean');
      const ea = await ctx.adapter.load(a.sagaId);
      const eb = await ctx.adapter.load(b.sagaId);
      await ea.attempt();
      await eb.attempt();

      const delRes = await ctx.adapter.delete(a.sagaId);
      assert.equal(delRes.deleted, true);
      assert.equal(await ctx.adapter.load(a.sagaId), null);
      assert.deepEqual(await ctx.adapter.list(), [b.sagaId]);

      const delMissing = await ctx.adapter.delete('saga_nonexistent');
      assert.equal(delMissing.deleted, false);

      // Direct database oracle check: saga B's rail_payments row must remain untouched
      const payments = await ctx.inspectRailPayments();
      assert.equal(payments.length, 1);
      assert.equal(payments[0].payment_id, eb.paymentId);
      assert.equal(Number(payments[0].amount), 2000);
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: concurrent begin() with identical idempotencyKey creates exactly one saga row`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      const [r1, r2] = await Promise.all([
        ctx.adapter.begin('contract-race-begin', 1400, 'clean'),
        ctx.adapter.begin('contract-race-begin', 1400, 'clean')
      ]);
      assert.equal(r1.sagaId, r2.sagaId);
      assert.equal([r1.duplicate, r2.duplicate].filter(Boolean).length, 1);
      assert.equal((await ctx.adapter.list()).length, 1);
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: failed explicit CAS save leaves committed version and snapshot untouched`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      const { sagaId } = await ctx.adapter.begin('contract-bad-cas', 850, 'clean');
      const engine = await ctx.adapter.load(sagaId);
      engine.amount = 99999; // invalid overwrite attempt using wrong version
      await assert.rejects(
        () => ctx.adapter.save(engine, 99),
        err => err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS
      );
      const vs = await ctx.adapter.getVersionedSnapshot(sagaId);
      assert.equal(vs.version, 1);
      assert.equal(vs.snapshot.amount, 850);
    } finally {
      await ctx.cleanup();
    }
  });

  test(`${suiteName}: close() updates healthCheck and rejects subsequent writes`, async () => {
    const ctx = await createContext();
    try {
      await ctx.adapter.init();
      await ctx.adapter.close();
      const hc = await ctx.adapter.healthCheck();
      assert.equal(hc.ok, false);
      await assert.rejects(() => ctx.adapter.begin('after-close', 100, 'clean'));
    } finally {
      await ctx.cleanup();
    }
  });
}

runPersistenceContractTests('AsyncSqliteAdapter', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-contract-'));
  const dbPath = path.join(dir, 's.db');
  const store = new Store(dbPath, new PaymentRailSimulator());
  const adapter = store.asAsync();
  const extras = [];
  return {
    dbPath,
    adapter,
    async inspectRailPayments() {
      const db = new DatabaseSync(dbPath);
      try {
        return db.prepare('SELECT payment_id, amount FROM rail_payments').all();
      } finally {
        db.close();
      }
    },
    async openSecondAdapter() {
      const s2 = new Store(dbPath, new PaymentRailSimulator());
      extras.push(s2);
      return s2.asAsync();
    },
    async cleanup() {
      for (const s of extras) { try { s.close(); } catch {} }
      try { store.close(); } catch {}
      fs.rmSync(dir, { recursive: true, force: true });
    }
  };
});

const pgTestUrl = getTestDatabaseUrl();
if (pgTestUrl) {
  runPersistenceContractTests('PostgresStore', async () => {
    const iso = await createIsolatedPgDatabase(pgTestUrl);
    const rail = new PostgresProviderRail({ connectionString: iso.connectionString });
    const store = new PostgresStore({ connectionString: iso.connectionString }, rail);
    const extras = [];
    return {
      adapter: store,
      async inspectRailPayments() {
        const res = await iso.pool.query('SELECT payment_id, amount FROM rail_payments ORDER BY created_at');
        return res.rows;
      },
      async openSecondAdapter() {
        const r2 = new PostgresProviderRail({ connectionString: iso.connectionString });
        const s2 = new PostgresStore({ connectionString: iso.connectionString }, r2);
        await s2.init();
        extras.push({ store: s2, rail: r2 });
        return s2;
      },
      async cleanup() {
        for (const x of extras) {
          try { await x.store.close(); } catch {}
          try { await x.rail.close(); } catch {}
        }
        try { await store.close(); } catch {}
        try { await rail.close(); } catch {}
        await iso.cleanup();
      }
    };
  });
} else {
  test('PostgresStore contract tests require TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
}

module.exports = { runPersistenceContractTests };
