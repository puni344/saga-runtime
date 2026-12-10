const { PERSISTENCE_ERRORS, createPersistenceError } = require('./contract');

function mapPgError(err) {
  if (!err) return err;
  if (err.code === PERSISTENCE_ERRORS.CONCURRENT_ACCESS ||
      err.code === PERSISTENCE_ERRORS.PERSISTED_STATE_CORRUPT ||
      err.code === PERSISTENCE_ERRORS.IDEMPOTENCY_KEY_REQUIRED ||
      err.code === PERSISTENCE_ERRORS.STORE_NOT_READY) {
    return err;
  }
  const pgCode = String(err.code || '');
  const msg = String(err.message || '');
  if (pgCode === '40001' || pgCode === '40P01' || pgCode === '55P03') {
    const mapped = createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, `CONCURRENT_ACCESS: PostgreSQL concurrency conflict (${pgCode}: ${msg})`);
    mapped.pgCode = pgCode;
    mapped.retryableWithoutReconcile = false;
    return mapped;
  }
  if (pgCode === '57014' || pgCode === '57P01' || pgCode === '57P02' || pgCode === '57P03' ||
      pgCode === '08000' || pgCode === '08003' || pgCode === '08006' || pgCode === 'ECONNREFUSED' ||
      /timeout|Connection terminated|pool|closed/i.test(msg)) {
    const mapped = createPersistenceError(PERSISTENCE_ERRORS.STORE_NOT_READY, `STORE_NOT_READY: PostgreSQL unavailable (${pgCode || msg})`);
    mapped.pgCode = pgCode;
    return mapped;
  }
  return err;
}

module.exports = { mapPgError };
