// Payment Provider Contract — explicit failure and durability boundary for
// simulated and future real payment gateway adapters.
//
// IMPORTANT DURABILITY BOUNDARY:
// A real payment provider executes and persists charges independently of the
// application's database. Today's `PaymentRailSimulator` holds `_payments` in
// process memory and piggybacks on `Store.save()`'s SQLite transaction to
// survive local restarts. This is a documented prototype limitation:
// `PaymentRailSimulator` is NOT an independently durable external service yet.

const PROVIDER_METHODS = Object.freeze([
  'createOrder',
  'submitPayment',
  'getPaymentStatus',
  'refundPayment',
  'getPaymentRecord',
  'setPaymentStatus',
  'getState',
  'loadState'
]);

const PAYMENT_OUTCOME_STATUSES = Object.freeze(['SUCCEEDED', 'FAILED', 'UNKNOWN', 'REJECTED']);
const REFUND_OUTCOME_STATUSES = Object.freeze(['REFUNDED', 'ALREADY_REFUNDED', 'UNKNOWN', 'FAILED', 'NOT_FOUND', 'REJECTED']);

function validateProviderAdapter(rail) {
  if (!rail || typeof rail !== 'object') {
    throw new TypeError('Payment provider adapter must be an object');
  }
  if (typeof rail.kind !== 'string' || !rail.kind) {
    throw new TypeError('Payment provider adapter must declare a non-empty `kind`');
  }
  for (const method of PROVIDER_METHODS) {
    if (typeof rail[method] !== 'function') {
      throw new TypeError(`Payment provider adapter missing required method: ${method}`);
    }
  }
  return rail;
}

module.exports = {
  PROVIDER_METHODS,
  PAYMENT_OUTCOME_STATUSES,
  REFUND_OUTCOME_STATUSES,
  validateProviderAdapter
};
