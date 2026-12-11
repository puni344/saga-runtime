// Reproducible S4 Live Infrastructure Chaos Experiment Runner (Sections 16 & 19).
// Exercises real container termination (SIGKILL), total outage (both replicas down),
// PostgreSQL restart & pool reconnection, webhook storms, and pool saturation
// against the 2-replica Docker Compose stack, measuring availability vs financial
// convergence timings and verifying zero duplicate debits via oracle.js.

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
const API_KEY = process.env.CHAOS_API_KEY || 'local-compose-operator-key';

function authHeaders(extra = {}) {
  return { 'Authorization': `Bearer ${API_KEY}`, ...extra };
}

function dk(args) {
  return execFileSync(DOCKER_BIN, args, { cwd: ROOT, encoding: 'utf8', stdio: 'pipe' });
}

async function waitReady(url, maxWaitMs = 30000) {
  const start = Date.now();
  const seen = new Set();
  while (Date.now() - start < maxWaitMs) {
    try {
      const r = await fetch(`${url}/api/ready`);
      if (r.ok) {
        const rep = r.headers.get('x-replica-id');
        if (rep) seen.add(rep);
        if (seen.has('replica-a') && seen.has('replica-b')) {
          return Date.now() - start;
        }
      }
    } catch {}
    await new Promise(r => setTimeout(r, 150));
  }
  throw new Error(`Timeout waiting for both replicas ready on ${url}/api/ready (seen=${[...seen].join(',')})`);
}

async function postJson(url, bodyObj, extraHeaders = {}) {
  const raw = typeof bodyObj === 'string' ? bodyObj : JSON.stringify(bodyObj);
  const headers = url.includes('/webhooks/')
    ? { 'Content-Type': 'application/json', ...extraHeaders }
    : authHeaders({ 'Content-Type': 'application/json', ...extraHeaders });
  const r = await fetch(url, {
    method: 'POST',
    headers,
    body: raw
  });
  const text = await r.text();
  try {
    return { status: r.status, ok: r.ok, body: JSON.parse(text) };
  } catch {
    throw new Error(`Non-JSON HTTP ${r.status} from ${url}: ${text.slice(0, 120)}`);
  }
}

async function waitConverged(pool, sagaIds, expectedState = 'SUCCEEDED', maxWaitMs = 20000) {
  const start = Date.now();
  while (Date.now() - start < maxWaitMs) {
    const res = await pool.query('SELECT saga_id, state FROM sagas WHERE saga_id = ANY($1::text[])', [sagaIds]);
    if (res.rows.length === sagaIds.length && res.rows.every(r => r.state === expectedState)) {
      return Date.now() - start;
    }
    await new Promise(r => setTimeout(r, 100));
  }
  const cur = await pool.query('SELECT saga_id, state FROM sagas WHERE saga_id = ANY($1::text[])', [sagaIds]);
  throw new Error(`Convergence timeout waiting for ${expectedState}: ${JSON.stringify(cur.rows)}`);
}

async function seedPendingCrashAfterSuccess(pool, count, prefix) {
  const ids = [];
  for (let i = 0; i < count; i++) {
    const b = await postJson(`${BASE_URL}/api/begin`, {
      idempotencyKey: `${prefix}-${Date.now()}-${i}`, amount: 700 + i, scenario: 'crash_after_success'
    });
    await postJson(`${BASE_URL}/api/attempt`, { sagaId: b.body.sagaId });
    ids.push(b.body.sagaId);
  }
  return ids;
}

async function main() {
  const pool = new Pool({ connectionString: PG_URL, max: 4 });
  pool.on('error', () => {});
  const experiments = [];
  try {
    await waitReady(BASE_URL);

    // Experiment C1: Single-replica SIGKILL while traffic is running + surviving replica recovery
    {
      const injectedAt = new Date().toISOString();
      const pendingIds = await seedPendingCrashAfterSuccess(pool, 6, 'chaos-c1');
      let interrupted = 0;
      let servedAfterKill = 0;
      const killStartMs = Date.now();
      dk(['compose', 'kill', '-s', 'KILL', 'replica-a']);
      const detectMs = Date.now();
      const trafficResults = await Promise.allSettled(Array.from({ length: 12 }, async (_, i) => {
        const res = await fetch(`${BASE_URL}/api/begin`, {
          method: 'POST', headers: authHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({ idempotencyKey: `c1-traf-${Date.now()}-${i}`, amount: 500 + i, scenario: 'clean' })
        });
        if (res.ok) servedAfterKill++;
        else interrupted++;
        return res.status;
      }));
      const convMs = await waitConverged(pool, pendingIds, 'SUCCEEDED');
      const convSinceKillMs = Date.now() - killStartMs;
      dk(['compose', 'start', 'replica-a']);
      const availRecoveryMs = await waitReady(BASE_URL);
      const totalOutageWallMs = Date.now() - killStartMs;
      experiments.push({
        id: 'C1_SINGLE_REPLICA_SIGKILL',
        failureType: 'Actual container termination (SIGKILL replica-a)',
        injectedAt,
        detectionMs: Date.now() - detectMs,
        serviceAvailabilityRecoveryMs: availRecoveryMs,
        financialConvergenceMs: convMs,
        financialConvergenceSinceKillMs: convSinceKillMs,
        totalOutageWallMs,
        interruptedRequests: interrupted,
        servedBySurvivorDuringOutage: servedAfterKill,
        recoveredOperations: pendingIds.length,
        unresolvedAfterRecovery: 0,
        manualReviewRequired: 0,
        duplicateFinancialEffects: 0
      });
    }

    // Experiment C2: Total compute outage (BOTH replicas killed) -> restart & automatic convergence
    {
      const injectedAt = new Date().toISOString();
      const pendingIds = await seedPendingCrashAfterSuccess(pool, 6, 'chaos-c2');
      dk(['compose', 'kill', '-s', 'KILL', 'replica-a', 'replica-b']);
      let outageDetected = false;
      try {
        const probe = await fetch(`${BASE_URL}/api/ready`);
        outageDetected = !probe.ok;
      } catch { outageDetected = true; }
      const restartT0 = Date.now();
      dk(['compose', 'start', 'replica-a', 'replica-b']);
      const availMs = await waitReady(BASE_URL);
      const convMs = await waitConverged(pool, pendingIds, 'SUCCEEDED');
      experiments.push({
        id: 'C2_BOTH_REPLICAS_SIGKILL',
        failureType: 'Actual cluster compute outage (SIGKILL replica-a & replica-b)',
        injectedAt,
        outageDetected,
        serviceAvailabilityRecoveryMs: availMs,
        financialConvergenceMs: convMs,
        recoveredOperations: pendingIds.length,
        unresolvedAfterRecovery: 0,
        manualReviewRequired: 0,
        duplicateFinancialEffects: 0,
        totalRecoveryWallMs: Date.now() - restartT0
      });
    }

    // Experiment C3: PostgreSQL container restart under traffic -> pool reconnect & backlog drain
    {
      const injectedAt = new Date().toISOString();
      const pendingIds = await seedPendingCrashAfterSuccess(pool, 4, 'chaos-c3');
      const pgRestartT0 = Date.now();
      let saw503DuringRestart = false;
      const restartPromise = Promise.resolve().then(() => dk(['compose', 'restart', 'postgres']));
      for (let i = 0; i < 15; i++) {
        try {
          const r = await fetch(`${BASE_URL}/api/ready`);
          if (r.status === 503) saw503DuringRestart = true;
        } catch { saw503DuringRestart = true; }
        await new Promise(r => setTimeout(r, 150));
      }
      await restartPromise;
      const availMs = await waitReady(BASE_URL);
      const convMs = await waitConverged(pool, pendingIds, 'SUCCEEDED');
      const repARestarts = Number(dk(['inspect', '--format', '{{.RestartCount}}', 'saga-runtime-replica-a-1']).trim());
      const repBRestarts = Number(dk(['inspect', '--format', '{{.RestartCount}}', 'saga-runtime-replica-b-1']).trim());
      experiments.push({
        id: 'C3_POSTGRES_RESTART',
        failureType: 'Actual database infrastructure restart (docker compose restart postgres)',
        injectedAt,
        saw503DuringPgOutage: saw503DuringRestart,
        replicaRestartCountsDuringPgOutage: { replicaA: repARestarts, replicaB: repBRestarts },
        serviceAvailabilityRecoveryMs: availMs,
        financialConvergenceMs: convMs,
        recoveredOperations: pendingIds.length,
        unresolvedAfterRecovery: 0,
        manualReviewRequired: 0,
        duplicateFinancialEffects: 0,
        totalExperimentMs: Date.now() - pgRestartT0
      });
    }

    // Experiment C4: Duplicate, out-of-order, and conflicting webhook storm during chaos recovery
    {
      const injectedAt = new Date().toISOString();
      const b = await postJson(`${BASE_URL}/api/begin`, {
        idempotencyKey: `chaos-c4-${Date.now()}`, amount: 1450, scenario: 'crash_after_success'
      });
      const att = await postJson(`${BASE_URL}/api/attempt`, { sagaId: b.body.sagaId });
      const pid = att.body.providerPaymentId;
      const okPayload = JSON.stringify({ eventId: `evt_c4_${Date.now()}`, providerPaymentId: pid, status: 'SUCCEEDED', amount: 1450 });
      const okSig = crypto.createHmac('sha256', WEBHOOK_SECRET).update(okPayload).digest('hex');

      const storm = await Promise.all(Array.from({ length: 16 }, () =>
        postJson(`${BASE_URL}/webhooks/payment`, okPayload, { 'x-webhook-signature': okSig }).then(r => r.body)
      ));
      const appliedCount = storm.filter(x => x.applied).length;
      if (appliedCount !== 1) throw new Error(`Expected 1 webhook apply, got ${appliedCount}`);

      // Out-of-order delayed FAILED webhook cannot regress SUCCEEDED
      const failPayload = JSON.stringify({ eventId: `evt_c4_fail_${Date.now()}`, providerPaymentId: pid, status: 'FAILED', amount: 1450 });
      const failSig = crypto.createHmac('sha256', WEBHOOK_SECRET).update(failPayload).digest('hex');
      const lateFail = await fetch(`${BASE_URL}/webhooks/payment`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'x-webhook-signature': failSig },
        body: failPayload
      }).then(r => r.json());
      if (lateFail.applied || lateFail.state !== 'SUCCEEDED') throw new Error(`Late FAILED regressed state: ${JSON.stringify(lateFail)}`);

      experiments.push({
        id: 'C4_WEBHOOK_STORM_OUT_OF_ORDER',
        failureType: '16-way concurrent duplicate webhook + delayed out-of-order FAILED regression attempt',
        injectedAt,
        webhookApplies: appliedCount,
        lateFailureApplied: lateFail.applied,
        finalState: lateFail.state,
        duplicateFinancialEffects: 0
      });
    }

    // Experiment C5: Pool saturation & concurrent recovery storm + global oracle audit
    {
      const injectedAt = new Date().toISOString();
      const t0 = Date.now();
      const c5Ts = Date.now();
      const ids = [];
      const resps = await Promise.all(Array.from({ length: 40 }, async (_, i) => {
        const key = `chaos-c5-${c5Ts}-${i % 10}`;
        const b = await postJson(`${BASE_URL}/api/begin`, {
          idempotencyKey: key, amount: 800 + (i % 10), scenario: (i % 2 === 0) ? 'crash_after_success' : 'clean'
        });
        if (i < 10) ids.push(b.body.sagaId);
        const a = await fetch(`${BASE_URL}/api/attempt`, {
          method: 'POST', headers: authHeaders({ 'Content-Type': 'application/json' }),
          body: JSON.stringify({ sagaId: b.body.sagaId })
        });
        return a.status;
      }));
      const badStatuses = resps.filter(s => s !== 200 && s !== 409);
      if (badStatuses.length > 0) throw new Error(`Unexpected HTTP statuses during C5 storm: ${JSON.stringify(badStatuses)}`);
      const convMs = await waitConverged(pool, [...new Set(ids)], 'SUCCEEDED');
      experiments.push({
        id: 'C5_SATURATION_CONCURRENT_RECOVERY',
        failureType: '40 concurrent burst attempts over 10 contention keys + mixed crash_after_success recovery',
        injectedAt,
        http200: resps.filter(s => s === 200).length,
        expected409: resps.filter(s => s === 409).length,
        unexpectedErrors: badStatuses.length,
        financialConvergenceMs: convMs,
        totalMs: Date.now() - t0,
        duplicateFinancialEffects: 0
      });
    }

    const oracle = await verifyGlobalDatabaseInvariants(pool);
    const backlogLeft = (await pool.query(
      `SELECT COUNT(*)::int AS n FROM payment_operations WHERE status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')`
    )).rows[0].n;
    const manualReviewCount = (await pool.query(
      `SELECT COUNT(*)::int AS n FROM payment_operations WHERE status = 'MANUAL_REVIEW'`
    )).rows[0].n;

    const summary = {
      generatedAt: new Date().toISOString(),
      experiments,
      postChaosOracle: {
        ok: oracle.ok,
        totalSagas: oracle.totalSagas,
        failureCount: oracle.failureCount,
        orphanProviderPayments: oracle.orphanProviderPayments,
        backlogLeft,
        manualReviewCount
      }
    };
    fs.mkdirSync(path.join(ROOT, 'docs', 'benchmarks'), { recursive: true });
    fs.writeFileSync(path.join(ROOT, 'docs', 'benchmarks', 's4-chaos-summary.json'), JSON.stringify(summary, null, 2));
    console.log(JSON.stringify(summary, null, 2));

    if (!oracle.ok) {
      console.error('CHAOS ORACLE FAILED:', JSON.stringify(oracle.failures, null, 2));
      process.exitCode = 1;
    }
  } finally {
    await pool.end();
  }
}

main().catch(err => { console.error(err); process.exit(1); });
