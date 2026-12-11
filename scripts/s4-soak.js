// S4 Long-Running Stability / Soak Test Runner (Sections 13 & 21).
// Sustains steady mixed payment/reconcile/refund/webhook traffic against the
// 2-replica Docker Compose stack while sampling memory, connections, table
// sizes, recovery backlog, stuck leases, deadlocks, and interval latency.

const { execFileSync } = require('child_process');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { Pool } = require('pg');
const { verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');

const ROOT = path.join(__dirname, '..');
const DOCKER_BIN = fs.existsSync('C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe')
  ? 'C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe'
  : 'docker';
const BASE_URL = process.env.BASE_URL || 'http://127.0.0.1:18080';
const PG_URL = process.env.COMPOSE_DATABASE_URL || 'postgres://saga:saga_local_dev@127.0.0.1:15433/saga_runtime';
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || 'local-compose-webhook-secret';
const API_KEY = process.env.SOAK_API_KEY || 'local-compose-operator-key';
const SOAK_SECONDS = Number(process.env.SOAK_SECONDS || 600);
const CONCURRENCY = Number(process.env.SOAK_VUS || 12);
const SAMPLE_EVERY_SEC = Number(process.env.SOAK_SAMPLE_SEC || 30);

function pct(sorted, p) {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

async function sampleState(pool, latencyWindow) {
  const sorted = [...latencyWindow].sort((a, b) => a - b);
  const dockerRaw = execFileSync(DOCKER_BIN, ['stats', '--no-stream', '--format', '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}'], { encoding: 'utf8' });
  const dbRes = await pool.query(`
    SELECT
      (SELECT COUNT(*)::int FROM pg_stat_activity WHERE datname = current_database()) AS total_conns,
      (SELECT COUNT(*)::int FROM pg_stat_activity WHERE datname = current_database() AND state = 'active') AS active_conns,
      (SELECT deadlocks::bigint FROM pg_stat_database WHERE datname = current_database()) AS deadlocks,
      (SELECT COUNT(*)::int FROM payment_operations WHERE status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')) AS open_ops,
      (SELECT COUNT(*)::int FROM payment_operations WHERE status = 'CLAIMED' AND lease_expires_at < NOW() - INTERVAL '10 seconds') AS stuck_leases,
      (SELECT COUNT(*)::int FROM payment_operations WHERE status = 'MANUAL_REVIEW') AS manual_review,
      (SELECT COUNT(*)::int FROM sagas) AS sagas_count,
      pg_total_relation_size('sagas')::bigint AS sagas_bytes,
      pg_total_relation_size('payment_operations')::bigint AS ops_bytes,
      pg_total_relation_size('provider_sim.payments')::bigint AS prov_bytes
  `);
  const row = dbRes.rows[0];
  let metricsSnap = null;
  try {
    metricsSnap = await fetch(`${BASE_URL}/api/metrics`, {
      headers: { 'Authorization': `Bearer ${API_KEY}` }
    }).then(r => r.json());
  } catch {}

  return {
    ts: new Date().toISOString(),
    sampleRequests: latencyWindow.length,
    p50Ms: Number(pct(sorted, 0.5).toFixed(2)),
    p95Ms: Number(pct(sorted, 0.95).toFixed(2)),
    p99Ms: Number(pct(sorted, 0.99).toFixed(2)),
    maxMs: sorted.length ? Number(sorted[sorted.length - 1].toFixed(2)) : 0,
    totalPgConns: row.total_conns,
    activePgConns: row.active_conns,
    deadlocksCumulative: Number(row.deadlocks),
    openOps: row.open_ops,
    stuckLeases: row.stuck_leases,
    manualReviewOps: row.manual_review,
    sagasCount: row.sagas_count,
    tableBytes: {
      sagas: Number(row.sagas_bytes),
      paymentOperations: Number(row.ops_bytes),
      providerPayments: Number(row.prov_bytes)
    },
    replicaSampleMetrics: metricsSnap ? {
      replicaId: metricsSnap.replicaId,
      dbErrors: metricsSnap.counters?.db_errors_total || 0,
      versionConflicts: metricsSnap.counters?.version_conflicts_total || 0,
      staleLeaseRejections: metricsSnap.counters?.stale_lease_rejections_total || 0
    } : null,
    dockerContainers: dockerRaw.trim().split(/\r?\n/)
  };
}

async function main() {
  const pool = new Pool({ connectionString: PG_URL, max: 4 });
  pool.on('error', () => {});
  let stop = false;
  let unhandledErrors = 0;
  process.on('unhandledRejection', () => { unhandledErrors++; });

  const stats = { totalCycles: 0, okPayments: 0, okRefunds: 0, okWebhooks: 0, expected409: 0, unexpectedErrors: 0 };
  let latencyWindow = [];
  const samples = [];

  try {
    samples.push({ label: 'baseline', ...(await sampleState(pool, latencyWindow)) });
    const startMs = Date.now();
    const endMs = startMs + SOAK_SECONDS * 1000;

    // Steady pacing workers hitting live replicas via Nginx
    const workers = Array.from({ length: CONCURRENCY }, async (_, vu) => {
      let iter = 0;
      while (!stop && Date.now() < endMs) {
        iter++;
        const opStart = Date.now();
        try {
          const scenario = (iter % 5 === 0) ? 'crash_after_success' : 'clean';
          const key = `soak-${startMs}-v${vu}-i${iter}`;
          const amt = 1000 + ((vu + iter) % 250);
          const b = await fetch(`${BASE_URL}/api/begin`, {
            method: 'POST', headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${API_KEY}` },
            body: JSON.stringify({ idempotencyKey: key, amount: amt, scenario })
          });
          if (!b.ok) { stats.unexpectedErrors++; continue; }
          const bj = await b.json();
          const a = await fetch(`${BASE_URL}/api/attempt`, {
            method: 'POST', headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${API_KEY}` },
            body: JSON.stringify({ sagaId: bj.sagaId })
          });
          if (a.status === 200) {
            const aj = await a.json();
            stats.okPayments++;
            if (scenario === 'crash_after_success' && aj.providerPaymentId) {
              const whPayload = JSON.stringify({
                eventId: `evt_soak_${startMs}_${vu}_${iter}`,
                providerPaymentId: aj.providerPaymentId,
                status: 'SUCCEEDED',
                amount: amt
              });
              const sig = crypto.createHmac('sha256', WEBHOOK_SECRET).update(whPayload).digest('hex');
              const wh = await fetch(`${BASE_URL}/webhooks/payment`, {
                method: 'POST', headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sig },
                body: whPayload
              });
              if (wh.ok) stats.okWebhooks++;
              else stats.unexpectedErrors++;
            } else if (iter % 7 === 0) {
              const cmp = await fetch(`${BASE_URL}/api/compensate`, {
                method: 'POST', headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${API_KEY}` },
                body: JSON.stringify({ sagaId: bj.sagaId, reason: 'soak-refund' })
              });
              if (cmp.ok) stats.okRefunds++;
              else if (cmp.status === 409) stats.expected409++;
              else stats.unexpectedErrors++;
            }
          } else if (a.status === 409) {
            stats.expected409++;
          } else {
            stats.unexpectedErrors++;
          }
          stats.totalCycles++;
          latencyWindow.push(Date.now() - opStart);
        } catch {
          stats.unexpectedErrors++;
        }
        await new Promise(r => setTimeout(r, 40)); // steady sustainable cadence
      }
    });

    while (Date.now() < endMs) {
      const waitMs = Math.min(SAMPLE_EVERY_SEC * 1000, Math.max(0, endMs - Date.now()));
      if (waitMs > 0) await new Promise(r => setTimeout(r, waitMs));
      const elapsedSec = Math.round((Date.now() - startMs) / 1000);
      const snap = await sampleState(pool, latencyWindow);
      latencyWindow = [];
      samples.push({ label: `t=${elapsedSec}s`, ...snap });
      console.error(`[s4-soak] t=${elapsedSec}s sagas=${snap.sagasCount} conns=${snap.totalPgConns} openOps=${snap.openOps} deadlocks=${snap.deadlocksCumulative} p95=${snap.p95Ms}ms errs=${stats.unexpectedErrors}`);
      if (Date.now() >= endMs) break;
    }

    stop = true;
    await Promise.all(workers);

    // Wait up to 8s for any trailing background recovery before running global oracle
    const drainDeadline = Date.now() + 8000;
    while (Date.now() < drainDeadline) {
      const open = (await pool.query(`SELECT COUNT(*)::int AS n FROM payment_operations WHERE status IN ('AUTHORIZED','CLAIMED','SUBMITTED','EXTERNAL_UNKNOWN')`)).rows[0].n;
      if (open === 0) break;
      await new Promise(r => setTimeout(r, 100));
    }

    const finalSample = await sampleState(pool, latencyWindow);
    samples.push({ label: 'final_drained', ...finalSample });
    const oracle = await verifyGlobalDatabaseInvariants(pool);

    const summary = {
      generatedAt: new Date().toISOString(),
      durationSeconds: SOAK_SECONDS,
      concurrencyVUs: CONCURRENCY,
      stats,
      unhandledRejections: unhandledErrors,
      samples,
      finalGlobalOracle: {
        ok: oracle.ok,
        totalSagas: oracle.totalSagas,
        failureCount: oracle.failureCount,
        orphanProviderPayments: oracle.orphanProviderPayments,
        duplicateSagaKeys: oracle.duplicateSagaKeys,
        duplicateProviderChargeKeys: oracle.duplicateProviderChargeKeys
      }
    };

    fs.mkdirSync(path.join(ROOT, 'docs', 'benchmarks'), { recursive: true });
    fs.writeFileSync(path.join(ROOT, 'docs', 'benchmarks', 's4-soak-summary.json'), JSON.stringify(summary, null, 2));
    console.log(JSON.stringify(summary, null, 2));

    if (!oracle.ok || stats.unexpectedErrors > 0 || finalSample.stuckLeases > 0) {
      process.exitCode = 1;
    }
  } finally {
    await pool.end();
  }
}

main().catch(err => { console.error(err); process.exit(1); });
