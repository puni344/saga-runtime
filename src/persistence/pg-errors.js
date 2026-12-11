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

function isConnectionError(err) {
  if (!err) return false;
  const code = String(err.code || err.pgCode || '');
  const msg = String(err.message || '');
  return (
    code === '57014' || code === '57P01' || code === '57P02' || code === '57P03' ||
    code === '08000' || code === '08003' || code === '08006' ||
    code === 'ECONNRESET' || code === 'ECONNREFUSED' || code === 'EPIPE' ||
    /timeout|Connection terminated|closed|ECONN/i.test(msg)
  );
}

async function withCheckedOutClient(pool, fn, opts = {}) {
  let client;
  try {
    client = await pool.connect();
  } catch (e) {
    throw opts.rawErrors ? e : mapPgError(e);
  }
  let socketError = null;
  const onError = (err) => {
    socketError = err;
    if (opts.telemetry) {
      opts.telemetry.inc('db_errors_total');
    }
  };
  if (typeof client.on === 'function') {
    client.on('error', onError);
  }
  let thrownErr = null;
  try {
    return await fn(client, () => socketError);
  } catch (e) {
    thrownErr = socketError || e;
    throw opts.rawErrors ? e : mapPgError(e);
  } finally {
    if (typeof client.removeListener === 'function') {
      client.removeListener('error', onError);
    }
    try {
      const destroyErr = socketError || (isConnectionError(thrownErr) ? thrownErr : null);
      client.release(destroyErr || undefined);
    } catch {}
  }
}

module.exports = { mapPgError, isConnectionError, withCheckedOutClient };
