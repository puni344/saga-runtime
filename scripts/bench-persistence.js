// Reproducible alternating paired benchmark harness comparing:
//   (A) Legacy synchronous Store path vs (B) AsyncSqliteAdapter application path
// Uses identical SQLite settings, warm-up, alternating order across paired trials,
// median & IQR dispersion, and durable SQLite invariant checks after each trial.

const fs = require('fs');
const os = require('os');
const path = require('path');
const assert = require('node:assert/strict');
const { Store } = require('../src/persistence/sqlite-store');
const { PaymentRailSimulator } = require('../src/rail');

const OPS = Number(process.env.BENCH_OPS || 60);
const WARMUP = Number(process.env.BENCH_WARMUP || 15);
const PAIRS = Number(process.env.BENCH_PAIRS || 6);

function percentile(sorted, p) {
  if (!sorted.length) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

function summarize(values) {
  const s = [...values].sort((a, b) => a - b);
  const q1 = percentile(s, 25);
  const med = percentile(s, 50);
  const q3 = percentile(s, 75);
  return {
    min: Number(s[0].toFixed(3)),
    median: Number(med.toFixed(3)),
    q1: Number(q1.toFixed(3)),
    q3: Number(q3.toFixed(3)),
    iqr: Number((q3 - q1).toFixed(3)),
    max: Number(s[s.length - 1].toFixed(3))
  };
}

async function runBatch(mode, count, prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `bench-${mode}-`));
  const dbPath = path.join(dir, 'bench.db');
  const rail = new PaymentRailSimulator();
  const baseStore = new Store(dbPath, rail);
  const target = mode === 'async-adapter' ? baseStore.asAsync() : baseStore;
  const latenciesMs = [];
  const tStart = process.hrtime.bigint();
  try {
    for (let i = 0; i < count; i++) {
      const opStart = process.hrtime.bigint();
      const key = `${prefix}-${i}`;
      const begun = await target.begin(key, 1000 + (i % 50), 'clean');
      const engine = await target.load(begun.sagaId);
      const res = await engine.attempt();
      assert.equal(res.state, 'SUCCEEDED');
      const opEnd = process.hrtime.bigint();
      latenciesMs.push(Number(opEnd - opStart) / 1e6);
    }
    const tEnd = process.hrtime.bigint();
    // Correctness check against underlying SQLite table
    const rowCount = baseStore.db.prepare('SELECT COUNT(*) AS n FROM sagas').get().n;
    const paidCount = baseStore.db.prepare('SELECT COUNT(*) AS n FROM rail_payments WHERE status = ?').get('SUCCEEDED').n;
    assert.equal(rowCount, count);
    assert.equal(paidCount, count);
    const totalMs = Number(tEnd - tStart) / 1e6;
    const sorted = [...latenciesMs].sort((a, b) => a - b);
    return {
      totalMs: Number(totalMs.toFixed(3)),
      opsPerSec: Number(((count / totalMs) * 1000).toFixed(1)),
      p50Ms: Number(percentile(sorted, 50).toFixed(3)),
      p95Ms: Number(percentile(sorted, 95).toFixed(3)),
      errors: 0
    };
  } finally {
    baseStore.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

async function main() {
  // Warm-up both paths identically
  await runBatch('sync-baseline', WARMUP, 'warm-sync');
  await runBatch('async-adapter', WARMUP, 'warm-async');

  const syncTrials = [];
  const asyncTrials = [];
  for (let i = 0; i < PAIRS; i++) {
    // Alternate A/B vs B/A on odd/even trials to counter thermal/cache drift
    if (i % 2 === 0) {
      syncTrials.push(await runBatch('sync-baseline', OPS, `p${i}-s`));
      asyncTrials.push(await runBatch('async-adapter', OPS, `p${i}-a`));
    } else {
      asyncTrials.push(await runBatch('async-adapter', OPS, `p${i}-a`));
      syncTrials.push(await runBatch('sync-baseline', OPS, `p${i}-s`));
    }
  }

  const report = {
    node: process.version,
    platform: `${process.platform}/${process.arch}`,
    config: { opsPerTrial: OPS, warmupOps: WARMUP, pairedTrials: PAIRS, journalMode: 'DELETE' },
    syncBaseline: {
      totalMs: summarize(syncTrials.map(t => t.totalMs)),
      opsPerSec: summarize(syncTrials.map(t => t.opsPerSec)),
      p50Ms: summarize(syncTrials.map(t => t.p50Ms)),
      p95Ms: summarize(syncTrials.map(t => t.p95Ms)),
      trials: syncTrials
    },
    asyncAdapter: {
      totalMs: summarize(asyncTrials.map(t => t.totalMs)),
      opsPerSec: summarize(asyncTrials.map(t => t.opsPerSec)),
      p50Ms: summarize(asyncTrials.map(t => t.p50Ms)),
      p95Ms: summarize(asyncTrials.map(t => t.p95Ms)),
      trials: asyncTrials
    }
  };
  console.log(JSON.stringify(report, null, 2));
}

main().catch((err) => { console.error(err); process.exit(1); });
