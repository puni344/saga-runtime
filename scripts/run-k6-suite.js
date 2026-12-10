// Reproducible S3 k6 + Recovery Latency Runner against the live 2-replica Docker Compose stack.
// Runs controlled sequential workloads (10, 25, 50, 100 VUs), collects k6 percentiles,
// verifies zero unexpected failures, collects Docker CPU/memory stats + PG connection count,
// tests background recovery backlog draining latency, and validates persisted DB state
// via src/recovery/oracle.js.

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

async function runRecoveryLatencyProbe(pool, baseUrl) {
  const created = [];
  for (let i = 0; i < 12; i++) {
    const b = await fetch(`${baseUrl}/api/begin`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ idempotencyKey: `rec-probe-${Date.now()}-${i}`, amount: 900 + i, scenario: 'crash_after_success' })
    }).then(r => r.json());
    const a = await fetch(`${baseUrl}/api/attempt`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sagaId: b.sagaId })
    }).then(r => r.json());
    created.push({ sagaId: b.sagaId, startMs: Date.now() });
  }

  // Wait for replica-a & replica-b background recovery workers to reconcile all 12 EXTERNAL_UNKNOWN operations
  const startWait = Date.now();
  const settledTimes = new Map();
  const deadline = startWait + 15000;
  while (Date.now() < deadline && settledTimes.size < created.length) {
    const res = await pool.query(
      `SELECT saga_id, state, updated_at FROM sagas WHERE saga_id = ANY($1::text[])`,
      [created.map(c => c.sagaId)]
    );
    for (const row of res.rows) {
      if (row.state === 'SUCCEEDED' && !settledTimes.has(row.saga_id)) {
        const origin = created.find(c => c.sagaId === row.saga_id);
        settledTimes.set(row.saga_id, Date.now() - origin.startMs);
      }
    }
    if (settledTimes.size < created.length) await new Promise(r => setTimeout(r, 80));
  }
  const vals = [...settledTimes.values()].sort((a, b) => a - b);
  return {
    injectedCount: created.length,
    recoveredCount: vals.length,
    totalDrainWallMs: Date.now() - startWait,
    p50Ms: vals[Math.floor(vals.length * 0.5)] || null,
    p95Ms: vals[Math.min(vals.length - 1, Math.floor(vals.length * 0.95))] || null,
    maxMs: vals[vals.length - 1] || null
  };
}

async function main() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'k6-out-'));
  const pool = new Pool({ connectionString: PG_URL, max: 4 });
  const stages = [
    { name: 'normal_10vu', workload: 'normal', vus: 10, duration: '8s' },
    { name: 'replay_25vu', workload: 'replay', vus: 25, duration: '8s' },
    { name: 'mixed_50vu', workload: 'mixed', vus: 50, duration: '8s' },
    { name: 'retry_storm_100vu', workload: 'retry_storm', vus: 100, duration: '8s' }
  ];

  const results = [];
  try {
    for (const st of stages) {
      const sumPath = path.join(tmpDir, `${st.name}.json`);
      const runTag = `${st.name}_${Date.now()}`;
      execFileSync(K6_BIN, [
        'run',
        '--summary-trend-stats', 'avg,min,med,max,p(90),p(95),p(99)',
        '--summary-export', sumPath,
        '-e', `BASE_URL=${BASE_URL}`,
        '-e', `WORKLOAD=${st.workload}`,
        '-e', `VUS=${st.vus}`,
        '-e', `DURATION=${st.duration}`,
        '-e', `RUN_TAG=${runTag}`,
        path.join(ROOT, 'scripts', 'k6', 'workload.js')
      ], { cwd: ROOT, stdio: 'pipe' });

      const summary = JSON.parse(fs.readFileSync(sumPath, 'utf8'));
      const m = summary.metrics;
      const pgConns = await pool.query('SELECT COUNT(*)::int AS active_conns FROM pg_stat_activity WHERE datname = current_database()');
      results.push({
        stage: st.name,
        workload: st.workload,
        vus: st.vus,
        duration: st.duration,
        httpReqsTotal: m.http_reqs?.count || 0,
        httpReqRatePerSec: Number((m.http_reqs?.rate || 0).toFixed(2)),
        okAttempts: m.saga_attempt_ok?.count || 0,
        expectedConflicts409: m.saga_attempt_expected_conflict?.count || 0,
        unexpectedErrors: m.saga_unexpected_errors?.count || 0,
        httpReqFailedRate: Number((m.http_req_failed?.value || 0).toFixed(4)),
        latencyP50Ms: Number((m.http_req_duration?.med || 0).toFixed(2)),
        latencyP95Ms: Number((m.http_req_duration?.['p(95)'] || 0).toFixed(2)),
        latencyP99Ms: Number((m.http_req_duration?.['p(99)'] || 0).toFixed(2)),
        replicaAHits: m.saga_replica_a_hits?.count || 0,
        replicaBHits: m.saga_replica_b_hits?.count || 0,
        pgConnectionsAfterStage: pgConns.rows[0].active_conns
      });
    }

    const recoveryLatency = await runRecoveryLatencyProbe(pool, BASE_URL);
    const oracle = await verifyGlobalDatabaseInvariants(pool);
    const dockerStats = execFileSync(DOCKER_BIN, ['stats', '--no-stream', '--format', '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}'], { encoding: 'utf8' });

    console.log(JSON.stringify({
      baseUrl: BASE_URL,
      stages: results,
      recoveryLatency,
      globalDbOracle: {
        ok: oracle.ok,
        totalSagas: oracle.totalSagas,
        failureCount: oracle.failureCount,
        duplicateProviderChargeKeys: oracle.duplicateProviderChargeKeys,
        duplicateProviderRefundKeys: oracle.duplicateProviderRefundKeys,
        duplicateSagaKeys: oracle.duplicateSagaKeys,
        orphanOperations: oracle.orphanOperations
      },
      dockerStats: dockerStats.trim().split(/\r?\n/)
    }, null, 2));

    if (!oracle.ok) {
      console.error('GLOBAL ORACLE FAILED:', JSON.stringify(oracle.failures, null, 2));
      process.exitCode = 1;
    }
  } finally {
    await pool.end();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch(err => { console.error(err); process.exit(1); });
