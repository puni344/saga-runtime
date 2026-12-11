// Dedicated PostgreSQL Migration Runner (S5 Least-Privilege Separation).
// Runs schema migrations with migrator/owner credentials (`MIGRATION_DATABASE_URL` or `DATABASE_URL`)
// and grants DML-only privileges on application tables to `PG_APP_ROLE` (default: `saga_app`)
// so runtime application replicas can run with `PG_AUTO_MIGRATE=false` and zero DDL rights.

const { Pool } = require('pg');
const { runMigrations, verifySchemaVersion } = require('../src/persistence/migrate');

function safeRoleIdentifier(name) {
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(name || '')) {
    throw new Error(`INVALID_ROLE_NAME: "${name}"`);
  }
  return name;
}

async function grantAppRolePrivileges(pool, roleName) {
  const role = safeRoleIdentifier(roleName);
  const exists = await pool.query('SELECT 1 FROM pg_roles WHERE rolname = $1', [role]);
  if (exists.rows.length === 0) return false;

  await pool.query(`GRANT USAGE ON SCHEMA public TO "${role}"`);
  await pool.query(`GRANT USAGE ON SCHEMA provider_sim TO "${role}"`);
  await pool.query(`GRANT SELECT, INSERT, UPDATE ON TABLE public.sagas, public.payment_operations, public.events, public.rail_payments TO "${role}"`);
  await pool.query(`GRANT SELECT ON TABLE public.schema_migrations TO "${role}"`);
  await pool.query(`GRANT SELECT, INSERT, UPDATE ON TABLE provider_sim.payments, provider_sim.refunds TO "${role}"`);
  return true;
}

async function main() {
  const conn = process.env.MIGRATION_DATABASE_URL || process.env.DATABASE_URL;
  if (!conn) {
    console.error('MIGRATION_DATABASE_URL or DATABASE_URL is required');
    process.exit(1);
  }
  const appRole = process.env.PG_APP_ROLE || 'saga_app';
  const pool = new Pool({
    connectionString: conn,
    max: 2,
    connectionTimeoutMillis: 10000,
    statement_timeout: 15000
  });
  try {
    const res = await runMigrations(pool);
    const ver = await verifySchemaVersion(pool);
    const granted = await grantAppRolePrivileges(pool, appRole);
    console.log(JSON.stringify({
      ok: ver.ok,
      version: ver.version,
      newlyApplied: res.newlyApplied,
      appRoleGranted: granted ? appRole : null
    }));
  } finally {
    await pool.end();
  }
}

if (require.main === module) {
  main().catch((err) => {
    console.error('Migration failed:', err.message);
    process.exit(1);
  });
}

module.exports = { grantAppRolePrivileges };
