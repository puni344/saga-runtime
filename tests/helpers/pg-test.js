const crypto = require('crypto');
const { Client, Pool } = require('pg');
const { assertSafeDatabaseTarget } = require('../../src/persistence/factory');

function getTestDatabaseUrl() {
  return process.env.TEST_DATABASE_URL || null;
}

function withDatabaseName(connectionString, dbName) {
  const url = new URL(connectionString);
  url.pathname = '/' + dbName;
  return url.toString();
}

function validateSafeDbName(name) {
  if (!/^saga_test_[a-f0-9]{12}$/.test(name)) {
    throw new Error(`Unsafe isolated test database name: ${name}`);
  }
  return name;
}

async function createIsolatedPgDatabase(baseUrl = getTestDatabaseUrl()) {
  if (!baseUrl) return null;
  assertSafeDatabaseTarget(baseUrl, 'isolated-test');
  const dbName = validateSafeDbName('saga_test_' + crypto.randomBytes(6).toString('hex'));
  const admin = new Client({ connectionString: baseUrl });
  await admin.connect();
  try {
    await admin.query(`CREATE DATABASE ${dbName}`);
  } finally {
    await admin.end();
  }

  const dbUrl = withDatabaseName(baseUrl, dbName);
  const pool = new Pool({
    connectionString: dbUrl,
    max: 4,
    connectionTimeoutMillis: 8000,
    idleTimeoutMillis: 5000,
    statement_timeout: 8000
  });

  return {
    dbName,
    connectionString: dbUrl,
    pool,
    async cleanup() {
      try { await pool.end(); } catch {}
      const cleanupAdmin = new Client({ connectionString: baseUrl });
      await cleanupAdmin.connect();
      try {
        await cleanupAdmin.query(`DROP DATABASE IF EXISTS ${dbName} WITH (FORCE)`);
      } finally {
        await cleanupAdmin.end();
      }
    }
  };
}

module.exports = { getTestDatabaseUrl, createIsolatedPgDatabase };
