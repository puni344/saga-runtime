// Persistence Contract — minimal, explicit boundary between the Saga Runtime
// and durable storage adapters (SQLite reference today; PostgreSQL in S2).
//
// Deliberately avoids ORMs or generic CRUD repositories so transaction
// boundaries, authoritative version reads, and atomic snapshot+rail+event
// commits remain explicit.

const PERSISTENCE_ERRORS = Object.freeze({
  CONCURRENT_ACCESS: 'CONCURRENT_ACCESS',
  PERSISTED_STATE_CORRUPT: 'PERSISTED_STATE_CORRUPT',
  IDEMPOTENCY_KEY_REQUIRED: 'IDEMPOTENCY_KEY_REQUIRED',
  STORE_NOT_READY: 'STORE_NOT_READY'
});

function createPersistenceError(code, message) {
  const err = new Error(message);
  err.code = code;
  return err;
}

const PERSISTENCE_ADAPTER_METHODS = Object.freeze([
  'init',
  'begin',
  'load',
  'getSnapshot',
  'getVersion',
  'save',
  'delete',
  'list',
  'hasEvent',
  'recordEvent',
  'listEvents',
  'findSagaByProviderPaymentId',
  'withLock',
  'healthCheck',
  'close'
]);

function assertPersistenceAdapter(adapter) {
  if (!adapter || typeof adapter !== 'object') {
    throw new TypeError('Persistence adapter must be an object');
  }
  for (const method of PERSISTENCE_ADAPTER_METHODS) {
    if (typeof adapter[method] !== 'function') {
      throw new TypeError(`Persistence adapter missing required method: ${method}`);
    }
  }
  return adapter;
}

module.exports = {
  PERSISTENCE_ERRORS,
  PERSISTENCE_ADAPTER_METHODS,
  createPersistenceError,
  assertPersistenceAdapter
};
