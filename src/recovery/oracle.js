// Independent Persisted-State Correctness Oracle (Section 16).
// Queries PostgreSQL application tables (public.sagas, public.payment_operations,
// public.events) and external provider tables (provider_sim.payments, provider_sim.refunds)
// directly without using SagaEngine.verify() as an oracle.

const { parseMoneyScaled, addMoney, subMoney, moneyEquals } = require('../money');

async function verifySagaPersistedInvariants(pool, sagaId) {
  const violations = [];
  const sagaRes = await pool.query('SELECT * FROM sagas WHERE saga_id = $1', [sagaId]);
  if (sagaRes.rows.length === 0) {
    return { ok: false, sagaId, violations: ['SAGA_MISSING'] };
  }
  const sRow = sagaRes.rows[0];
  const snap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : sRow.snapshot;

  const opsRes = await pool.query('SELECT * FROM payment_operations WHERE saga_id = $1', [sagaId]);
  const provPayRes = await pool.query('SELECT * FROM provider_sim.payments WHERE idempotency_key = $1', [sRow.idempotency_key]);
  const refundKey = `${sRow.idempotency_key}:refund`;
  const provRefRes = await pool.query('SELECT * FROM provider_sim.refunds WHERE idempotency_key = $1', [refundKey]);
  const eventsRes = snap.paymentId
    ? await pool.query('SELECT event_id, payload_hash, signature, applied_at FROM events WHERE provider_payment_id = $1', [snap.paymentId])
    : { rows: [] };

  const debits = (snap.ledger?.entries || []).filter(e => e.kind === 'DEBIT');
  const refunds = (snap.ledger?.entries || []).filter(e => e.kind === 'REFUND');
  const debitTotal = debits.reduce((sum, e) => addMoney(sum, e.amount), 0);
  const refundTotal = refunds.reduce((sum, e) => addMoney(sum, e.amount), 0);
  const netTotal = subMoney(debitTotal, refundTotal);

  if (provPayRes.rows.length > 1) violations.push(`MULTIPLE_PROVIDER_CHARGES:${provPayRes.rows.length}`);
  if (provRefRes.rows.length > 1) violations.push(`MULTIPLE_PROVIDER_REFUNDS:${provRefRes.rows.length}`);
  if (debits.length > 1) violations.push(`MULTIPLE_LEDGER_DEBITS:${debits.length}`);
  if (refunds.length > 1) violations.push(`MULTIPLE_LEDGER_REFUNDS:${refunds.length}`);
  if (Number(sRow.version) < 1) violations.push(`INVALID_VERSION:${sRow.version}`);

  if (sRow.state !== snap.state) violations.push(`ROW_SNAPSHOT_STATE_MISMATCH:${sRow.state}!=${snap.state}`);
  if (!moneyEquals(sRow.amount_minor, snap.amount)) violations.push(`AMOUNT_MISMATCH:${sRow.amount_minor}!=${snap.amount}`);

  const uniqueEventIds = new Set(eventsRes.rows.map(r => r.event_id));
  if (uniqueEventIds.size !== eventsRes.rows.length) violations.push('DUPLICATE_EVENT_ROWS');

  if (sRow.state === 'SUCCEEDED') {
    if (debits.length !== 1) violations.push('SUCCEEDED_WITHOUT_SINGLE_DEBIT');
    if (refunds.length !== 0) violations.push('SUCCEEDED_HAS_REFUND_ENTRY');
    if (!moneyEquals(netTotal, sRow.amount_minor)) violations.push('SUCCEEDED_NET_DEBIT_MISMATCH');
    if (provPayRes.rows.length !== 1 || provPayRes.rows[0].status !== 'SUCCEEDED') {
      violations.push('SUCCEEDED_PROVIDER_NOT_SUCCEEDED');
    }
  } else if (sRow.state === 'REFUNDED') {
    if (debits.length !== 1 || refunds.length !== 1) violations.push('REFUNDED_MISSING_LEDGER_PAIR');
    if (netTotal !== 0) violations.push(`REFUNDED_NONZERO_NET:${netTotal}`);
    if (provPayRes.rows.length !== 1 || provPayRes.rows[0].status !== 'REFUNDED') {
      violations.push('REFUNDED_PROVIDER_NOT_REFUNDED');
    }
    if (provRefRes.rows.length !== 1) violations.push('REFUNDED_MISSING_PROVIDER_REFUND');
  } else if (sRow.state === 'FAILED') {
    if (netTotal !== 0) violations.push(`FAILED_NONZERO_NET:${netTotal}`);
  }

  return {
    ok: violations.length === 0,
    sagaId,
    state: sRow.state,
    version: Number(sRow.version),
    providerChargeCount: provPayRes.rows.length,
    providerRefundCount: provRefRes.rows.length,
    ledgerDebitCount: debits.length,
    ledgerRefundCount: refunds.length,
    operationCount: opsRes.rows.length,
    eventCount: eventsRes.rows.length,
    violations
  };
}

async function verifyGlobalDatabaseInvariants(pool) {
  const sagasRes = await pool.query('SELECT saga_id FROM sagas ORDER BY created_at ASC');
  const perSaga = [];
  const failures = [];
  for (const row of sagasRes.rows) {
    const check = await verifySagaPersistedInvariants(pool, row.saga_id);
    perSaga.push(check);
    if (!check.ok) failures.push(check);
  }
  const dupPayKeys = await pool.query('SELECT idempotency_key, COUNT(*) AS n FROM provider_sim.payments GROUP BY idempotency_key HAVING COUNT(*) > 1');
  const dupRefKeys = await pool.query('SELECT idempotency_key, COUNT(*) AS n FROM provider_sim.refunds GROUP BY idempotency_key HAVING COUNT(*) > 1');
  const dupSagaKeys = await pool.query('SELECT idempotency_key, COUNT(*) AS n FROM sagas GROUP BY idempotency_key HAVING COUNT(*) > 1');
  const orphanOps = await pool.query('SELECT COUNT(*) AS n FROM payment_operations po LEFT JOIN sagas s ON po.saga_id = s.saga_id WHERE s.saga_id IS NULL');

  return {
    ok: failures.length === 0 && dupPayKeys.rows.length === 0 && dupRefKeys.rows.length === 0 && dupSagaKeys.rows.length === 0 && Number(orphanOps.rows[0].n) === 0,
    totalSagas: sagasRes.rows.length,
    failureCount: failures.length,
    failures,
    duplicateProviderChargeKeys: dupPayKeys.rows.length,
    duplicateProviderRefundKeys: dupRefKeys.rows.length,
    duplicateSagaKeys: dupSagaKeys.rows.length,
    orphanOperations: Number(orphanOps.rows[0].n)
  };
}

module.exports = { verifySagaPersistedInvariants, verifyGlobalDatabaseInvariants };
