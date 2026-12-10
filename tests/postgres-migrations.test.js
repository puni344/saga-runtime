const test = require('node:test');
const assert = require('node:assert/strict');
const { loadMigrationFiles, runMigrations, verifySchemaVersion, checksumSql } = require('../src/persistence/migrate');
const { PostgresStore } = require('../src/persistence/postgres-store');
const { PERSISTENCE_ERRORS } = require('../src/persistence/contract');
const { getTestDatabaseUrl, createIsolatedPgDatabase } = require('./helpers/pg-test');

const pgUrl = getTestDatabaseUrl();

if (!pgUrl) {
  test('postgres-migrations require TEST_DATABASE_URL', { skip: 'TEST_DATABASE_URL not set' }, () => {});
} else {
  test('pg-migrations: fresh initialization creates schema_migrations, tables, constraints, and indexes', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    try {
      const res = await runMigrations(iso.pool);
      assert.equal(res.currentVersion, 3);
      assert.deepEqual(res.newlyApplied, [1, 2, 3]);

      const ver = await verifySchemaVersion(iso.pool);
      assert.equal(ver.ok, true);
      assert.deepEqual(ver.applied, [1, 2, 3]);

      // Verify core tables and provider_sim schema exist
      const tables = await iso.pool.query(
        `SELECT table_schema, table_name FROM information_schema.tables
          WHERE table_schema IN ('public', 'provider_sim')
          ORDER BY table_schema, table_name`
      );
      const names = tables.rows.map(r => `${r.table_schema}.${r.table_name}`);
      assert.deepEqual(names, [
        'provider_sim.payments',
        'provider_sim.refunds',
        'public.events',
        'public.payment_operations',
        'public.rail_payments',
        'public.sagas',
        'public.schema_migrations'
      ]);

      // Verify monetary columns are NUMERIC, not float/real/double precision
      const cols = await iso.pool.query(
        `SELECT table_schema, table_name, column_name, data_type
           FROM information_schema.columns
          WHERE (table_schema = 'public' AND table_name = 'sagas' AND column_name = 'amount_minor')
             OR (table_schema = 'provider_sim' AND table_name = 'payments' AND column_name = 'amount')`
      );
      assert.equal(cols.rows.length, 2);
      for (const c of cols.rows) {
        assert.equal(c.data_type, 'numeric', `${c.table_schema}.${c.table_name}.${c.column_name} must be numeric`);
      }
    } finally {
      await iso.cleanup();
    }
  });

  test('pg-migrations: repeated execution is idempotent', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    try {
      const first = await runMigrations(iso.pool);
      assert.deepEqual(first.newlyApplied, [1, 2, 3]);
      const second = await runMigrations(iso.pool);
      assert.deepEqual(second.newlyApplied, []);
      assert.equal(second.currentVersion, 3);
    } finally {
      await iso.cleanup();
    }
  });

  test('pg-migrations: concurrent migration execution serializes safely under advisory lock', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    try {
      const results = await Promise.all([
        runMigrations(iso.pool),
        runMigrations(iso.pool),
        runMigrations(iso.pool)
      ]);
      const appliedCounts = results.map(r => r.newlyApplied.length);
      assert.equal(appliedCounts.filter(n => n === 3).length, 1, 'exactly one concurrent runner applies migrations');
      assert.equal(appliedCounts.filter(n => n === 0).length, 2, 'other concurrent runners observe already applied');
      const rows = await iso.pool.query('SELECT version FROM schema_migrations ORDER BY version');
      assert.deepEqual(rows.rows.map(r => Number(r.version)), [1, 2, 3]);
    } finally {
      await iso.cleanup();
    }
  });

  test('pg-migrations: failed migration rolls back atomically without partial DDL or version stamp', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    try {
      const base = loadMigrationFiles();
      const withBrokenFourth = [
        ...base,
        {
          version: 4,
          name: '004_broken.sql',
          sql: 'CREATE TABLE should_roll_back (id INT PRIMARY KEY); SELECT * FROM nonexistent_table_triggering_error;',
          checksum: checksumSql('broken')
        }
      ];
      await assert.rejects(() => runMigrations(iso.pool, { migrations: withBrokenFourth }));

      // Partial table from failed migration must not exist
      const reg = await iso.pool.query(`SELECT to_regclass('public.should_roll_back') AS r`);
      assert.equal(reg.rows[0].r, null);
      const vers = await iso.pool.query('SELECT version FROM schema_migrations ORDER BY version');
      assert.deepEqual(vers.rows.map(r => Number(r.version)), [1, 2, 3]);
    } finally {
      await iso.cleanup();
    }
  });

  test('pg-migrations: refuses checksum drift, unknown versions, and unmigrated PostgresStore startup', async () => {
    const iso = await createIsolatedPgDatabase(pgUrl);
    try {
      // Starting PostgresStore with autoMigrate: false on empty DB fails loudly
      const uninitStore = new PostgresStore({ connectionString: iso.connectionString, autoMigrate: false });
      try {
        await assert.rejects(
          () => uninitStore.init(),
          err => err.code === PERSISTENCE_ERRORS.STORE_NOT_READY
        );
      } finally {
        await uninitStore.close();
      }

      // Migrate, then tamper with schema_migrations checksum
      await runMigrations(iso.pool);
      await iso.pool.query('UPDATE schema_migrations SET checksum = $1 WHERE version = 1', ['tampered_checksum']);
      await assert.rejects(
        () => verifySchemaVersion(iso.pool),
        err => err.schemaIncompatible === true
      );

      // Unexpected future migration version in DB also rejected
      await iso.pool.query('DELETE FROM schema_migrations WHERE version = 1');
      const disk = loadMigrationFiles();
      await iso.pool.query('INSERT INTO schema_migrations (version, name, checksum) VALUES (1, $1, $2)', [disk[0].name, disk[0].checksum]);
      await iso.pool.query('INSERT INTO schema_migrations (version, name, checksum) VALUES (999, $1, $2)', ['999_future.sql', 'abc']);
      await assert.rejects(
        () => verifySchemaVersion(iso.pool),
        err => err.schemaIncompatible === true
      );
    } finally {
      await iso.cleanup();
    }
  });
}
