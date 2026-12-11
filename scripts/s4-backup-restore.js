// S4 Backup & Restore Runbook Verification (Section 22).
// Exercises real pg_dump + restore into an isolated target DB, checks schema
// compatibility, boots PostgresStore + RecoveryWorker against the restored DB,
// drains unresolved pre-backup operations, and verifies with oracle.js.

const { execFileSync } = require('child_process');
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { Pool } = require('pg');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PostgresProviderRail } = require('../src/rail-durable');
const { RecoveryWorker } = require('../src/recovery/worker');
const { verifySchemaVersion } = require('../src/persistence/migrate');
const { verifyGlobalDatabaseInvariants } = require('../src/recovery/oracle');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('../tests/helpers/pg-test');

const ROOT = path.join(__dirname, '..');
const DOCKER_BIN = fs.existsSync('C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe')
  ? 'C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe'
  : 'docker';

async function main() {
  const baseUrl = getTestDatabaseUrl();
  if (!baseUrl) throw new Error('TEST_DATABASE_URL required');

  const containerName = process.env.PG_CONTAINER || 'saga-pg-test';
  const srcIso = await createIsolatedPgDatabase(baseUrl, 'bak_src');
  const dstIso = await createIsolatedPgDatabase(baseUrl, 'bak_dst');
  const dumpFile = path.join(os.tmpdir(), `saga_backup_${Date.now()}.sql`);

  try {
    // 1. Seed source DB with settled SUCCEEDED, settled REFUNDED, AND interrupted unresolved ops
    const srcRail = new PostgresProviderRail({ connectionString: srcIso.connectionString });
    const srcStore = new PostgresStore({ connectionString: srcIso.connectionString }, srcRail);
    await srcStore.init();

    const sOk = await srcStore.begin('bak-ok-1', 1200, 'clean');
    await srcStore.operations.executeHttpAttempt(sOk.sagaId, 'bak-w');

    const sRef = await srcStore.begin('bak-ref-1', 1500, 'clean');
    await srcStore.operations.executeHttpAttempt(sRef.sagaId, 'bak-w');
    await srcStore.operations.executeHttpCompensate(sRef.sagaId, 'bak-refund', 'bak-w');

    const sPending = await srcStore.begin('bak-pending-1', 1800, 'crash_after_success');
    await srcStore.operations.executeHttpAttempt(sPending.sagaId, 'bak-w');
    await srcIso.pool.query(`UPDATE payment_operations SET next_retry_at = NOW() - INTERVAL '1 second' WHERE saga_id = $1`, [sPending.sagaId]);

    await srcStore.close();
    await srcRail.close();

    // 2. Capture full logical SQL dump via pg_dump inside PostgreSQL container
    const srcDbName = new URL(srcIso.connectionString).pathname.slice(1);
    const dstDbName = new URL(dstIso.connectionString).pathname.slice(1);
    const dumpSql = execFileSync(DOCKER_BIN, [
      'exec', containerName,
      'pg_dump', '-U', 'saga_test', srcDbName
    ], { encoding: 'utf8', maxBuffer: 20 * 1024 * 1024 });
    fs.writeFileSync(dumpFile, dumpSql, 'utf8');

    // 3. Restore backup into isolated empty target DB
    execFileSync(DOCKER_BIN, [
      'exec', '-i', containerName,
      'psql', '-v', 'ON_ERROR_STOP=1', '-U', 'saga_test', '-d', dstDbName
    ], { input: dumpSql, encoding: 'utf8', stdio: ['pipe', 'pipe', 'pipe'] });

    // 4. Verify schema version & boot application adapters against restored target DB
    const ver = await verifySchemaVersion(dstIso.pool);
    assert.equal(ver.ok, true);
    assert.deepEqual(ver.applied, [1, 2, 3]);

    const dstRail = new PostgresProviderRail({ connectionString: dstIso.connectionString });
    const dstStore = new PostgresStore({ connectionString: dstIso.connectionString }, dstRail);
    await dstStore.init();

    // 5. Run RecoveryWorker against restored database to resolve pre-backup EXTERNAL_UNKNOWN op
    const worker = new RecoveryWorker({ workerId: 'restore-w', coordinator: dstStore.operations, store: dstStore, rail: dstRail, baseBackoffMs: 20 });
    await worker.runOnce();

    assert.equal((await dstStore.load(sOk.sagaId)).state, 'SUCCEEDED');
    assert.equal((await dstStore.load(sRef.sagaId)).state, 'REFUNDED');
    assert.equal((await dstStore.load(sPending.sagaId)).state, 'SUCCEEDED');

    const oracle = await verifyGlobalDatabaseInvariants(dstIso.pool);
    assert.equal(oracle.ok, true, JSON.stringify(oracle.failures));

    const summary = {
      generatedAt: new Date().toISOString(),
      sourceDb: srcDbName,
      restoredDb: dstDbName,
      dumpBytes: Buffer.byteLength(dumpSql, 'utf8'),
      schemaVersionOk: ver.ok,
      appliedMigrations: ver.applied,
      recoveredPendingCount: 1,
      restoredOracleOk: oracle.ok,
      restoredTotalSagas: oracle.totalSagas,
      externalProviderConsistencyNote: 'Backup restores provider_sim alongside public.* in this local simulator; in production with external third-party PSPs, restoring an older app DB snapshot cannot undo post-backup PSP settlements and requires forward PSP reconciliation.'
    };
    fs.mkdirSync(path.join(ROOT, 'docs', 'benchmarks'), { recursive: true });
    fs.writeFileSync(path.join(ROOT, 'docs', 'benchmarks', 's4-backup-restore-summary.json'), JSON.stringify(summary, null, 2));
    console.log(JSON.stringify(summary, null, 2));

    await dstStore.close();
    await dstRail.close();
  } finally {
    if (fs.existsSync(dumpFile)) fs.rmSync(dumpFile, { force: true });
    await srcIso.cleanup();
    await dstIso.cleanup();
  }
}

main().catch(err => { console.error(err); process.exit(1); });
