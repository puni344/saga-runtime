// Reproducible S4 Multi-Trial Performance & Saturation Benchmark Suite.
// Measures HTTP throughput separately from unique payment intents, settled payments,
// settled refunds, reconciliations, idempotent replays, and 409 conflicts.
// Runs warm-up, 3 paired trials per core configuration, plus a sustained 60s window,
// and validates DB state with the independent persisted-state oracle.

const { execFileSync } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { Pool } = require('pg');
const { verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');

const ROOT = path.join(__dirname, '..');
const K6_BIN = fs.existsSync('C:\\Program Files\\k6\\k6.exe') ? 'C:\\Program Files\\k6\\k6.exe' : 'k6';
const DOCKER_BIN = fs.existsSync('C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe')
  ? 'C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe'
  : 'docker';
const BASE_URL = process.env.BASE_URL || 'http://127.0.0.1:18080';
const PG_URL = process.env.COMPOSE_DATABASE_URL || 'postgres://saga:saga_local_dev@127.0.0.1:15433/saga_runtime';
const API_KEY = process.env.BENCH_API_KEY || 'local-compose-operator-key';
const SEED = Number(process.env.BENCH_SEED || 20261211);

function median(nums) {
  const s = [...nums].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)];
}

async function dbCounters(pool) {
  const res = await pool.query(`
    SELECT
      (SELECT COUNT(*)::int FROM sagas) AS sagas_total,
      (SELECT COUNT(*)::int FROM sagas WHERE state = 'SUCCEEDED') AS sagas_succeeded,
      (SELECT COUNT(*)::int FROM sagas WHERE state = 'REFUNDED') AS sagas_refunded,
      (SELECT COUNT(*)::int FROM sagas WHERE state IN ('SUCCEEDED', 'REFUNDED')) AS sagas_settled,
      (SELECT COUNT(*)::int FROM provider_sim.payments WHERE status IN ('SUCCEEDED', 'REFUNDED')) AS prov_charges,
      (SELECT COUNT(*)::int FROM provider_sim.refunds WHERE status = 'REFUNDED') AS prov_refunds,
      (SELECT deadlocks::bigint FROM pg_stat_database WHERE datname = current_database()) AS pg_deadlocks
  `);
  return res.rows[0];
}

async function runSingleTrial(pool, tmpDir, cfg) {
  const before = await dbCounters(pool);
  const sumPath = path.join(tmpDir, `${cfg.name}_t${cfg.trial}.json`);
  const runTag = `${cfg.name}_t${cfg.trial}_${Date.now()}`;
  const startWall = Date.now();

  let maxConns = 0;
  let maxLocks = 0;
  let polling = true;
  const poller = (async () => {
    while (polling) {
      try {
        const a = await pool.query(`
          SELECT COUNT(*)::int AS total,
                 COUNT(*) FILTER (WHERE wait_event_type = 'Lock')::int AS locks
            FROM pg_stat_activity WHERE datname = current_database()
        `);
        maxConns = Math.max(maxConns, a.rows[0].total);
        maxLocks = Math.max(maxLocks, a.rows[0].locks);
      } catch {}
      await new Promise(r => setTimeout(r, 200));
    }
  })();

  execFileSync(K6_BIN, [
    'run',
    '--summary-trend-stats', 'avg,min,med,max,p(90),p(95),p(99)',
    '--summary-export', sumPath,
    '-e', `BASE_URL=${BASE_URL}`,
    '-e', `API_KEY=${API_KEY}`,
    '-e', `WORKLOAD=${cfg.workload}`,
    '-e', `VUS=${cfg.vus}`,
    '-e', `DURATION=${cfg.duration}`,
    '-e', `RUN_TAG=${runTag}`,
    '-e', `SEED=${SEED}`,
    path.join(ROOT, 'scripts', 'k6', 'workload.js')
  ], { cwd: ROOT, stdio: 'pipe' });

  polling = false;
  await poller;
  const wallSec = (Date.now() - startWall) / 1000;
  const after = await dbCounters(pool);
  const summary = JSON.parse(fs.readFileSync(sumPath, 'utf8'));
  const m = summary.metrics;

  const durationSec = Number(cfg.duration.replace('s', '')) || wallSec;
  const newSagas = after.sagas_total - before.sagas_total;
  const newCharges = after.prov_charges - before.prov_charges;
  const newRefunds = after.prov_refunds - before.prov_refunds;
  const reconciles = m.saga_reconcile_ok?.count || 0;
  const deadlocks = Number(after.pg_deadlocks) - Number(before.pg_deadlocks);

  return {
    trial: cfg.trial,
    durationSec,
    httpReqsTotal: m.http_reqs?.count || 0,
    httpReqRatePerSec: Number((m.http_reqs?.rate || 0).toFixed(2)),
    uniqueIntentsCreated: newSagas,
    uniqueIntentsPerSec: Number((newSagas / durationSec).toFixed(2)),
    settledUniquePayments: newCharges,
    settledUniquePaymentsPerSec: Number((newCharges / durationSec).toFixed(2)),
    settledUniqueRefunds: newRefunds,
    settledUniqueRefundsPerSec: Number((newRefunds / durationSec).toFixed(2)),
    reconciledOpsPerSec: Number((reconciles / durationSec).toFixed(2)),
    replayOrOkAttempts: m.saga_attempt_ok?.count || 0,
    expectedConflicts409: m.saga_attempt_expected_conflict?.count || 0,
    unexpectedErrors: m.saga_unexpected_errors?.count || 0,
    p50Ms: Number((m.http_req_duration?.med || 0).toFixed(2)),
    p95Ms: Number((m.http_req_duration?.['p(95)'] || 0).toFixed(2)),
    p99Ms: Number((m.http_req_duration?.['p(99)'] || 0).toFixed(2)),
    maxMs: Number((m.http_req_duration?.max || 0).toFixed(2)),
    maxPgConns: maxConns,
    maxLockWaiters: maxLocks,
    deadlocksObserved: deadlocks,
    replicaAHits: m.saga_replica_a_hits?.count || 0,
    replicaBHits: m.saga_replica_b_hits?.count || 0
  };
}

function aggregateTrials(name, workload, vus, duration, trials) {
  const vals = k => trials.map(t => t[k]);
  const med = k => median(vals(k));
  const min = k => Math.min(...vals(k));
  const max = k => Math.max(...vals(k));
  return {
    name,
    workload,
    vus,
    duration,
    trialCount: trials.length,
    median: {
      httpReqRatePerSec: med('httpReqRatePerSec'),
      uniqueIntentsPerSec: med('uniqueIntentsPerSec'),
      settledUniquePaymentsPerSec: med('settledUniquePaymentsPerSec'),
      settledUniqueRefundsPerSec: med('settledUniqueRefundsPerSec'),
      reconciledOpsPerSec: med('reconciledOpsPerSec'),
      p50Ms: med('p50Ms'),
      p95Ms: med('p95Ms'),
      p99Ms: med('p99Ms'),
      maxMs: med('maxMs')
    },
    variability: {
      httpReqRateRange: [min('httpReqRatePerSec'), max('httpReqRatePerSec')],
      p95RangeMs: [min('p95Ms'), max('p95Ms')],
      p99RangeMs: [min('p99Ms'), max('p99Ms')]
    },
    totals: {
      httpReqs: vals('httpReqsTotal').reduce((a, b) => a + b, 0),
      uniqueIntentsCreated: vals('uniqueIntentsCreated').reduce((a, b) => a + b, 0),
      settledUniquePayments: vals('settledUniquePayments').reduce((a, b) => a + b, 0),
      settledUniqueRefunds: vals('settledUniqueRefunds').reduce((a, b) => a + b, 0),
      expectedConflicts409: vals('expectedConflicts409').reduce((a, b) => a + b, 0),
      unexpectedErrors: vals('unexpectedErrors').reduce((a, b) => a + b, 0),
      deadlocksObserved: vals('deadlocksObserved').reduce((a, b) => a + b, 0),
      maxPgConns: max('maxPgConns'),
      maxLockWaiters: max('maxLockWaiters')
    },
    trials
  };
}

async function main() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's4bench-'));
  const pool = new Pool({ connectionString: PG_URL, max: 4 });
  try {
    const gitCommit = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: ROOT, encoding: 'utf8' }).trim();
    const k6Version = execFileSync(K6_BIN, ['version'], { encoding: 'utf8' }).trim();
    const pgVer = (await pool.query('SHOW server_version')).rows[0].server_version;

    // 5s Warm-up
    await runSingleTrial(pool, tmpDir, { name: 'warmup', workload: 'normal', vus: 10, duration: '5s', trial: 0 });
    await new Promise(r => setTimeout(r, 1000));

    const plan = [
      { name: 'normal_10vu', workload: 'normal', vus: 10, duration: '8s', trials: 3 },
      { name: 'replay_25vu', workload: 'replay', vus: 25, duration: '8s', trials: 3 },
      { name: 'conflict_25vu', workload: 'conflict', vus: 25, duration: '8s', trials: 1 },
      { name: 'mixed_50vu', workload: 'mixed', vus: 50, duration: '8s', trials: 3 },
      { name: 'refund_25vu', workload: 'refund', vus: 25, duration: '8s', trials: 3 },
      { name: 'webhook_dup_25vu', workload: 'webhook_dup', vus: 25, duration: '8s', trials: 3 },
      { name: 'review_gate_10vu', workload: 'review_gate', vus: 10, duration: '8s', trials: 1 },
      { name: 'retry_storm_100vu', workload: 'retry_storm', vus: 100, duration: '8s', trials: 3 },
      { name: 'sustained_normal_25vu_60s', workload: 'normal', vus: 25, duration: '60s', trials: 1 }
    ];

    const groups = [];
    for (const p of plan) {
      const trials = [];
      for (let t = 1; t <= p.trials; t++) {
        console.error(`[s4-bench] running ${p.name} trial ${t}/${p.trials} (${p.vus} VUs, ${p.duration})...`);
        trials.push(await runSingleTrial(pool, tmpDir, { ...p, trial: t }));
        await new Promise(r => setTimeout(r, 800));
      }
      groups.push(aggregateTrials(p.name, p.workload, p.vus, p.duration, trials));
    }

    const dockerStats = execFileSync(DOCKER_BIN, ['stats', '--no-stream', '--format', '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}'], { encoding: 'utf8' });
    const containerImages = execFileSync(DOCKER_BIN, ['compose', 'images', '--format', 'json'], { cwd: ROOT, encoding: 'utf8' });
    const oracle = await verifyGlobalDatabaseInvariants(pool);

    const report = {
      generatedAt: new Date().toISOString(),
      environment: {
        gitCommit,
        nodeVersion: process.version,
        postgresVersion: pgVer,
        k6Version,
        authMode: 'enforced',
        containerImages: containerImages.trim().split(/\r?\n/).filter(Boolean).map(l => {
          try { return JSON.parse(l); } catch { return l; }
        }),
        hostCpu: os.cpus()[0]?.model,
        hostCores: os.cpus().length,
        hostTotalRamGb: Number((os.totalmem() / (1024 ** 3)).toFixed(2)),
        warmupDuration: '5s',
        cooldownBetweenTrialsMs: 800,
        seed: SEED
      },
      groups,
      dockerStats: dockerStats.trim().split(/\r?\n/),
      globalDbOracle: {
        ok: oracle.ok,
        totalSagas: oracle.totalSagas,
        failureCount: oracle.failureCount,
        duplicateProviderChargeKeys: oracle.duplicateProviderChargeKeys,
        duplicateProviderRefundKeys: oracle.duplicateProviderRefundKeys,
        duplicateSagaKeys: oracle.duplicateSagaKeys,
        orphanOperations: oracle.orphanOperations,
        orphanProviderPayments: oracle.orphanProviderPayments
      }
    };

    const outDir = path.join(ROOT, 'docs', 'benchmarks');
    fs.mkdirSync(outDir, { recursive: true });
    fs.writeFileSync(path.join(outDir, 's4-benchmark-summary.json'), JSON.stringify(report, null, 2));
    console.log(JSON.stringify(report, null, 2));

    if (!oracle.ok) {
      console.error('ORACLE FAILED:', JSON.stringify(oracle.failures, null, 2));
      process.exitCode = 1;
    }
  } finally {
    await pool.end();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch(err => { console.error(err); process.exit(1); });
