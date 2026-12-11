const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { PERSISTENCE_ERRORS, createPersistenceError } = require('./contract');
const { withCheckedOutClient } = require('./pg-errors');

const DEFAULT_MIGRATIONS_DIR = path.join(__dirname, '..', '..', 'migrations');
const MIGRATION_LOCK_KEY = 847291002;

function normalizeSql(sql) {
  return String(sql).replace(/\r\n/g, '\n');
}

function checksumSql(sql) {
  return crypto.createHash('sha256').update(normalizeSql(sql), 'utf8').digest('hex');
}

function loadMigrationFiles(migrationsDir = DEFAULT_MIGRATIONS_DIR) {
  if (!fs.existsSync(migrationsDir)) {
    throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, `STORE_NOT_READY: migrations directory missing at ${migrationsDir}`);
  }
  const files = fs.readdirSync(migrationsDir)
    .filter(f => /^\d+_.+\.sql$/i.test(f))
    .map(file => {
      const m = /^(\d+)_(.+)\.sql$/i.exec(file);
      const fullPath = path.join(migrationsDir, file);
      const sql = normalizeSql(fs.readFileSync(fullPath, 'utf8'));
      return {
        version: Number(m[1]),
        name: file,
        sql,
        checksum: checksumSql(sql)
      };
    })
    .sort((a, b) => a.version - b.version);

  // Verify no duplicate version numbers on disk
  for (let i = 1; i < files.length; i++) {
    if (files[i].version === files[i - 1].version) {
      throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, `Duplicate migration version ${files[i].version}`);
    }
  }
  return files;
}

function schemaError(message) {
  const err = createPersistenceError(PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT, message);
  err.schemaIncompatible = true;
  return err;
}

async function runMigrations(pool, opts = {}) {
  const migrationsDir = opts.migrationsDir || DEFAULT_MIGRATIONS_DIR;
  const migrations = opts.migrations || loadMigrationFiles(migrationsDir);
  return withCheckedOutClient(pool, async (client) => {
    let lockHeld = false;
    let prevStatementTimeout = null;
    try {
      // Allow DDL migrations to finish cleanly even if caller pools enforce tight runtime query timeouts.
      try {
        const stRes = await client.query('SHOW statement_timeout');
        const curSt = stRes.rows[0]?.statement_timeout;
        if (curSt && curSt !== '0') {
          prevStatementTimeout = curSt;
          await client.query(`SELECT set_config('statement_timeout', '30000', false)`);
        }
      } catch {}
      await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);
      lockHeld = true;

      await client.query(`
        CREATE TABLE IF NOT EXISTS schema_migrations (
          version INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          checksum TEXT NOT NULL,
          applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
      `);

      const appliedRes = await client.query('SELECT version, name, checksum FROM schema_migrations ORDER BY version ASC');
      const appliedMap = new Map(appliedRes.rows.map(r => [Number(r.version), r]));
      const diskMap = new Map(migrations.map(m => [m.version, m]));

      for (const [ver, row] of appliedMap.entries()) {
        const disk = diskMap.get(ver);
        if (!disk) {
          throw schemaError(`SCHEMA_INCOMPATIBLE: database has unknown migration version ${ver} (${row.name})`);
        }
        if (disk.checksum !== row.checksum) {
          throw schemaError(`SCHEMA_INCOMPATIBLE: migration ${ver} (${row.name}) checksum mismatch`);
        }
      }

      const newlyApplied = [];
      for (const mig of migrations) {
        if (appliedMap.has(mig.version)) continue;
        await client.query('BEGIN');
        try {
          await client.query(mig.sql);
          await client.query(
            'INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)',
            [mig.version, mig.name, mig.checksum]
          );
          await client.query('COMMIT');
          newlyApplied.push(mig.version);
        } catch (e) {
          try { await client.query('ROLLBACK'); } catch {}
          throw e;
        }
      }

      return {
        currentVersion: migrations.length ? migrations[migrations.length - 1].version : 0,
        newlyApplied,
        totalMigrations: migrations.length
      };
    } finally {
      if (lockHeld) {
        try { await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]); } catch {}
      }
      if (prevStatementTimeout !== null) {
        try { await client.query(`SELECT set_config('statement_timeout', $1, false)`, [prevStatementTimeout]); } catch {}
      }
    }
  }, { rawErrors: true });
}

async function verifySchemaVersion(pool, opts = {}) {
  const migrationsDir = opts.migrationsDir || DEFAULT_MIGRATIONS_DIR;
  const migrations = opts.migrations || loadMigrationFiles(migrationsDir);
  const tableCheck = await pool.query(`SELECT to_regclass('public.schema_migrations') AS reg`);
  if (!tableCheck.rows[0]?.reg) {
    throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, 'STORE_NOT_READY: schema_migrations table does not exist (run migrations first)');
  }
  const appliedRes = await pool.query('SELECT version, name, checksum FROM schema_migrations ORDER BY version ASC');
  const appliedMap = new Map(appliedRes.rows.map(r => [Number(r.version), r]));

  for (const [ver, row] of appliedMap.entries()) {
    const expected = migrations.find(m => m.version === ver);
    if (!expected) {
      throw schemaError(`SCHEMA_INCOMPATIBLE: unexpected migration version ${ver} (${row.name})`);
    }
    if (expected.checksum !== row.checksum) {
      throw schemaError(`SCHEMA_INCOMPATIBLE: migration ${ver} checksum drift detected`);
    }
  }
  for (const mig of migrations) {
    if (!appliedMap.has(mig.version)) {
      throw createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, `STORE_NOT_READY: pending migration ${mig.version} (${mig.name}) not applied`);
    }
  }
  return {
    ok: true,
    version: migrations.length ? migrations[migrations.length - 1].version : 0,
    applied: appliedRes.rows.map(r => Number(r.version))
  };
}

module.exports = {
  DEFAULT_MIGRATIONS_DIR,
  MIGRATION_LOCK_KEY,
  checksumSql,
  loadMigrationFiles,
  runMigrations,
  verifySchemaVersion
};
