const fs = require('fs');
const path = require('path');
const { Store } = require('../store');
const { assertPersistenceAdapter } = require('./contract');
const { PostgresStore } = require('./postgres-store');
const { PaymentRailSimulator } = require('../rail');
const { PostgresProviderRail } = require('../rail-durable');
const { validateProviderAdapter } = require('../rail-contract');

function resolveBackendName(env = process.env) {
  const raw = (env.STORE_BACKEND || 'sqlite').trim().toLowerCase();
  if (raw !== 'sqlite' && raw !== 'postgres') {
    throw new Error(`INVALID_STORE_BACKEND: expected "sqlite" or "postgres", got "${env.STORE_BACKEND}"`);
  }
  return raw;
}

async function createPersistenceFromEnv(env = process.env) {
  const backend = resolveBackendName(env);
  if (backend === 'sqlite') {
    const dataDir = env.DATA_DIR || path.join(__dirname, '..', '..', 'data');
    if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });
    const rail = validateProviderAdapter(new PaymentRailSimulator());
    const store = new Store(path.join(dataDir, 'sagas.db'), rail);
    const adapter = assertPersistenceAdapter(store.asAsync());
    await adapter.init();
    return { backend: 'sqlite', store, adapter, rail, close: () => adapter.close() };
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
    autoMigrate: env.PG_AUTO_MIGRATE !== 'false'
  }, rail);
  const adapter = assertPersistenceAdapter(store);
  try {
    await adapter.init();
  } catch (e) {
    try { await adapter.close(); } catch {}
    try { await rail.close(); } catch {}
    throw e;
  }

  return {
    backend: 'postgres',
    store,
    adapter,
    rail,
    async close() {
      await adapter.close();
      await rail.close();
    }
  };
}

module.exports = { resolveBackendName, createPersistenceFromEnv };
