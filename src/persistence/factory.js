const fs = require('fs');
const path = require('path');
const { Store } = require('../store');
const { assertPersistenceAdapter } = require('./contract');
const { PostgresStore } = require('./postgres-store');
const { PaymentRailSimulator } = require('../rail');
const { PostgresProviderRail } = require('../rail-durable');
const { validateProviderAdapter } = require('../rail-contract');
const { Telemetry } = require('../telemetry');
const { RecoveryWorker } = require('../recovery/worker');

const LOCAL_DB_HOSTS = new Set(['127.0.0.1', 'localhost', '::1', 'postgres', 'saga-postgres', 'saga-pg']);

function assertSafeDatabaseTarget(connectionString, context = 'test') {
  if (!connectionString || typeof connectionString !== 'string') return;
  let parsed;
  try {
    parsed = new URL(connectionString);
  } catch {
    throw new Error(`UNSAFE_DB_TARGET: invalid ${context} PostgreSQL connection URL`);
  }
  const host = (parsed.hostname || '').toLowerCase();
  const allowRemote = process.env.ALLOW_NONLOCAL_TEST_DB === 'true';
  if (!allowRemote && !LOCAL_DB_HOSTS.has(host)) {
    throw new Error(`UNSAFE_DB_TARGET: refusing destructive ${context} action against non-local host "${host}"`);
  }
  const dbName = decodeURIComponent((parsed.pathname || '').replace(/^\//, ''));
  if (/prod|production|live/i.test(dbName) && !allowRemote) {
    throw new Error(`UNSAFE_DB_TARGET: refusing destructive ${context} action against database "${dbName}"`);
  }
}

function resolveBackendName(env = process.env) {
  const raw = (env.STORE_BACKEND || 'sqlite').trim().toLowerCase();
  if (raw !== 'sqlite' && raw !== 'postgres') {
    throw new Error(`INVALID_STORE_BACKEND: expected "sqlite" or "postgres", got "${env.STORE_BACKEND}"`);
  }
  return raw;
}

async function createPersistenceFromEnv(env = process.env, opts = {}) {
  const telemetry = opts.telemetry || new Telemetry({ replicaId: env.REPLICA_ID });
  const backend = resolveBackendName(env);
  if (backend === 'sqlite') {
    const dataDir = env.DATA_DIR || path.join(__dirname, '..', '..', 'data');
    if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });
    const rail = validateProviderAdapter(new PaymentRailSimulator());
    const store = new Store(path.join(dataDir, 'sagas.db'), rail);
    const adapter = assertPersistenceAdapter(store.asAsync());
    await adapter.init();
    return {
      backend: 'sqlite',
      store,
      adapter,
      rail,
      telemetry,
      recoveryWorker: null,
      close: () => adapter.close()
    };
  }

  // PostgreSQL backend: explicit configuration required; never silently fall back
  // to SQLite on missing config or connection errors.
  const connectionString = env.DATABASE_URL || null;
  if (!connectionString && !env.PGHOST) {
    throw new Error('POSTGRES_CONFIG_MISSING: DATABASE_URL (or PGHOST/PGDATABASE/PGUSER) is required when STORE_BACKEND=postgres');
  }

  const rail = validateProviderAdapter(new PostgresProviderRail({
    connectionString: connectionString || undefined,
    poolMax: env.PG_PROVIDER_POOL_MAX ? Number(env.PG_PROVIDER_POOL_MAX) : undefined,
    connectionTimeoutMillis: env.PG_CONNECT_TIMEOUT_MS ? Number(env.PG_CONNECT_TIMEOUT_MS) : undefined,
    statementTimeoutMs: env.PG_STATEMENT_TIMEOUT_MS ? Number(env.PG_STATEMENT_TIMEOUT_MS) : undefined
  }));
  const store = new PostgresStore({
    connectionString: connectionString || undefined,
    max: env.PG_POOL_MAX ? Number(env.PG_POOL_MAX) : undefined,
    connectionTimeoutMillis: env.PG_CONNECT_TIMEOUT_MS ? Number(env.PG_CONNECT_TIMEOUT_MS) : undefined,
    statementTimeoutMs: env.PG_STATEMENT_TIMEOUT_MS ? Number(env.PG_STATEMENT_TIMEOUT_MS) : undefined,
    autoMigrate: env.PG_AUTO_MIGRATE !== 'false',
    telemetry
  }, rail);
  const adapter = assertPersistenceAdapter(store);
  try {
    await adapter.init();
  } catch (e) {
    try { await adapter.close(); } catch {}
    try { await rail.close(); } catch {}
    throw e;
  }

  const recoveryWorker = env.RECOVERY_WORKER_ENABLED !== 'false'
    ? new RecoveryWorker({
        workerId: telemetry.replicaId,
        coordinator: store.operations,
        store,
        rail,
        telemetry,
        intervalMs: env.RECOVERY_INTERVAL_MS ? Number(env.RECOVERY_INTERVAL_MS) : 500,
        leaseMs: env.RECOVERY_LEASE_MS ? Number(env.RECOVERY_LEASE_MS) : 5000,
        batchSize: env.RECOVERY_BATCH_SIZE ? Number(env.RECOVERY_BATCH_SIZE) : 10,
        concurrency: env.RECOVERY_CONCURRENCY ? Number(env.RECOVERY_CONCURRENCY) : 3
      })
    : null;

  return {
    backend: 'postgres',
    store,
    adapter,
    rail,
    telemetry,
    recoveryWorker,
    async close() {
      if (recoveryWorker) {
        await recoveryWorker.stop(2500);
      }
      await adapter.close();
      await rail.close();
    }
  };
}

module.exports = { resolveBackendName, createPersistenceFromEnv, assertSafeDatabaseTarget };
