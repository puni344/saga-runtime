// Independent Persisted-State Correctness Oracle (S3 / S3.1 / S4).
// Queries PostgreSQL application tables (public.sagas, public.payment_operations,
// public.events) and external provider tables (provider_sim.payments, provider_sim.refunds)
// directly without using SagaEngine.verify() or src/money.js calculation helpers.

const ORACLE_SCALE = 10000n;
const ORACLE_MAX_WHOLE = 900000000000n;

function oracleParseScaled(raw) {
  if (raw === null || raw === undefined || raw === '' || typeof raw === 'boolean' || typeof raw === 'object') {
    throw new Error('ORACLE_INVALID_MONEY');
  }
  const str = typeof raw === 'number' ? (Number.isFinite(raw) ? String(raw) : 'NaN') : String(raw).trim();
  if (!/^\d+(\.\d+)?$/.test(str)) {
    throw new Error(`ORACLE_INVALID_MONEY_FORMAT:${str}`);
  }
  const [intPart, fracPart = ''] = str.split('.');
  if (fracPart.length > 4) {
    throw new Error(`ORACLE_EXCESS_PRECISION:${str}`);
  }
  const scaled = BigInt(intPart) * ORACLE_SCALE + BigInt(fracPart.padEnd(4, '0'));
  if (scaled < 0n || scaled > ORACLE_MAX_WHOLE * ORACLE_SCALE) {
    throw new Error(`ORACLE_OUT_OF_RANGE:${str}`);
  }
  return scaled;
}

function oracleTryParseNonNeg(raw, allowZero = true) {
  try {
    const val = oracleParseScaled(raw);
    if (!allowZero && val === 0n) return { ok: false, error: 'ZERO_NOT_ALLOWED' };
    return { ok: true, value: val };
  } catch (e) {
    return { ok: false, error: e.message };
  }
}

function _evaluateSagaInvariants(sRow, opsRows, provPayRows, provRefRows, eventRows) {
  const sagaId = sRow.saga_id;
  const violations = [];
  let snap;
  try {
    snap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : sRow.snapshot;
    if (!snap || typeof snap !== 'object') throw new Error('null');
  } catch {
    return { ok: false, sagaId, violations: ['CORRUPT_SNAPSHOT_JSON'] };
  }

  const rowAmt = oracleTryParseNonNeg(sRow.amount_minor, false);
  const snapAmt = oracleTryParseNonNeg(snap.amount, false);
  if (!rowAmt.ok || !snapAmt.ok || rowAmt.value !== snapAmt.value) {
    violations.push(`AMOUNT_MISMATCH:${sRow.amount_minor}!=${snap.amount}`);
  }
  const expectedScaled = rowAmt.ok ? rowAmt.value : 0n;

  if (Number(sRow.version) < 1) violations.push(`INVALID_VERSION:${sRow.version}`);
  if (Number(sRow.fencing_token || 0) < 0) violations.push(`INVALID_SAGA_FENCING_TOKEN:${sRow.fencing_token}`);
  if (sRow.state !== snap.state) violations.push(`ROW_SNAPSHOT_STATE_MISMATCH:${sRow.state}!=${snap.state}`);
  if (snap.idempotencyKey && sRow.idempotency_key !== snap.idempotencyKey) {
    violations.push(`ROW_SNAPSHOT_IDEMPOTENCY_MISMATCH:${sRow.idempotency_key}!=${snap.idempotencyKey}`);
  }
  if ((sRow.provider_payment_id || null) !== (snap.paymentId || null)) {
    violations.push(`ROW_SNAPSHOT_PAYMENT_ID_MISMATCH:${sRow.provider_payment_id}!=${snap.paymentId}`);
  }

  const entries = Array.isArray(snap.ledger?.entries) ? snap.ledger.entries : [];
  const debits = [];
  const refunds = [];
  let debitScaledSum = 0n;
  let refundScaledSum = 0n;

  for (const e of entries) {
    if (e.kind === 'DEBIT') {
      debits.push(e);
      const parsed = oracleTryParseNonNeg(e.amount, false);
      if (!parsed.ok || (rowAmt.ok && parsed.value !== expectedScaled)) {
        violations.push(`INCORRECT_LEDGER_ENTRY_AMOUNT:DEBIT:${e.amount}`);
      } else {
        debitScaledSum += parsed.value;
      }
    } else if (e.kind === 'REFUND') {
      refunds.push(e);
      const parsed = oracleTryParseNonNeg(e.amount, false);
      if (!parsed.ok || (rowAmt.ok && parsed.value !== expectedScaled)) {
        violations.push(`INCORRECT_LEDGER_ENTRY_AMOUNT:REFUND:${e.amount}`);
      } else {
        refundScaledSum += parsed.value;
      }
    } else {
      violations.push(`UNEXPECTED_LEDGER_ENTRY_KIND:${e.kind}`);
    }
  }

  const netScaled = debitScaledSum - refundScaledSum;
  if (snap.ledger) {
    const snapDebit = oracleTryParseNonNeg(snap.ledger.debit ?? 0, true);
    const snapCredit = oracleTryParseNonNeg(snap.ledger.credit ?? 0, true);
    if (!snapDebit.ok || snapDebit.value !== netScaled) {
      violations.push(`LEDGER_SUMMARY_DEBIT_MISMATCH:${snap.ledger.debit}!=${netScaled.toString()}`);
    }
    if (!snapCredit.ok || snapCredit.value !== refundScaledSum) {
      violations.push(`LEDGER_SUMMARY_CREDIT_MISMATCH:${snap.ledger.credit}!=${refundScaledSum.toString()}`);
    }
  }

  if (provPayRows.length > 1) violations.push(`MULTIPLE_PROVIDER_CHARGES:${provPayRows.length}`);
  if (provRefRows.length > 1) violations.push(`MULTIPLE_PROVIDER_REFUNDS:${provRefRows.length}`);
  if (debits.length > 1) violations.push(`MULTIPLE_LEDGER_DEBITS:${debits.length}`);
  if (refunds.length > 1) violations.push(`MULTIPLE_LEDGER_REFUNDS:${refunds.length}`);

  for (const pp of provPayRows) {
    const ppAmt = oracleTryParseNonNeg(pp.amount, false);
    if (!ppAmt.ok || (rowAmt.ok && ppAmt.value !== expectedScaled)) {
      violations.push(`PROVIDER_PAYMENT_AMOUNT_MISMATCH:${pp.amount}!=${sRow.amount_minor}`);
    }
  }
  for (const pr of provRefRows) {
    const prAmt = oracleTryParseNonNeg(pr.amount, false);
    if (!prAmt.ok || (rowAmt.ok && prAmt.value !== expectedScaled)) {
      violations.push(`PROVIDER_REFUND_AMOUNT_MISMATCH:${pr.amount}!=${sRow.amount_minor}`);
    }
  }

  const terminalStates = new Set(['SUCCEEDED', 'REFUNDED', 'FAILED']);
  let hasRecoverableOp = false;
  let hasManualReviewOp = false;
  for (const op of opsRows) {
    const opAmt = oracleTryParseNonNeg(op.amount_decimal, false);
    if (!opAmt.ok || (rowAmt.ok && opAmt.value !== expectedScaled)) {
      violations.push(`OPERATION_AMOUNT_MISMATCH:${op.operation_id}:${op.amount_decimal}`);
    }
    if (Number(op.fencing_token) < 0) {
      violations.push(`INVALID_FENCING_TOKEN_NEGATIVE:${op.operation_id}:${op.fencing_token}`);
    }
    if (op.status === 'CLAIMED' && (!op.lease_owner || !op.lease_expires_at)) {
      violations.push(`INVALID_OPERATION_LEASE_OWNERSHIP:${op.operation_id}`);
    }
    if (op.status !== 'CLAIMED' && op.lease_owner !== null) {
      violations.push(`STALE_OPERATION_OWNER_ON_NON_CLAIMED:${op.operation_id}:${op.status}`);
    }
    if (op.status === 'SUCCEEDED' && Number(sRow.fencing_token || 0) < Number(op.fencing_token)) {
      violations.push(`INVALID_FENCING_TOKEN_PROGRESSION:${op.operation_id}:saga=${sRow.fencing_token}<op=${op.fencing_token}`);
    }
    if (['AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN'].includes(op.status)) {
      if (Number(op.attempt_count) < Number(op.max_attempts)) {
        hasRecoverableOp = true;
      }
      if (terminalStates.has(sRow.state)) {
        violations.push(`UNEXPECTED_UNRESOLVED_OPERATION_ON_TERMINAL:${op.operation_id}:${sRow.state}:${op.status}`);
      }
    }
    if (op.status === 'MANUAL_REVIEW') {
      hasManualReviewOp = true;
    }
  }

  const uniqueEventIds = new Set(eventRows.map(r => r.event_id));
  if (uniqueEventIds.size !== eventRows.length) violations.push('DUPLICATE_EVENT_ROWS');

  const provPay = provPayRows[0] || null;
  const provRefSuccess = provRefRows.some(r => r.status === 'REFUNDED');

  if (sRow.state === 'SUCCEEDED') {
    if (debits.length !== 1) violations.push('SUCCEEDED_WITHOUT_SINGLE_DEBIT');
    if (refunds.length !== 0) violations.push('SUCCEEDED_HAS_REFUND_ENTRY');
    if (rowAmt.ok && netScaled !== expectedScaled) violations.push('SUCCEEDED_NET_DEBIT_MISMATCH');
    if (!provPay || provPay.status !== 'SUCCEEDED') {
      violations.push('SUCCEEDED_PROVIDER_NOT_SUCCEEDED');
    }
    if (provRefSuccess) violations.push('PROVIDER_REFUNDED_WITHOUT_APP_RECONCILE');
  } else if (sRow.state === 'REFUNDED') {
    if (debits.length !== 1 || refunds.length !== 1) violations.push('REFUNDED_MISSING_LEDGER_PAIR');
    if (netScaled !== 0n) violations.push(`REFUNDED_NONZERO_NET:${netScaled.toString()}`);
    if (!provPay || provPay.status !== 'REFUNDED') {
      violations.push('REFUNDED_PROVIDER_NOT_REFUNDED');
    }
    if (!provRefSuccess) violations.push('REFUNDED_MISSING_PROVIDER_REFUND');
  } else if (sRow.state === 'FAILED') {
    if (debits.length !== 0 || refunds.length !== 0) violations.push('FAILED_WITH_LEDGER_ENTRIES');
    if (netScaled !== 0n) violations.push(`FAILED_NONZERO_NET:${netScaled.toString()}`);
    if (provPay && (provPay.status === 'SUCCEEDED' || provPay.status === 'REFUNDED') && !hasRecoverableOp && !hasManualReviewOp) {
      violations.push('FAILED_WITH_SETTLED_PROVIDER_CHARGE');
    }
  } else {
    if (sRow.state === 'COMPENSATING') {
      if (debits.length !== 1) violations.push('COMPENSATING_WITHOUT_DEBIT');
      if (refunds.length !== 0) violations.push('COMPENSATING_ALREADY_HAS_REFUND_ENTRY');
    } else if (['CREATED', 'AUTHORIZED'].includes(sRow.state)) {
      if (debits.length !== 0 || refunds.length !== 0) {
        violations.push(`PRE_SETTLEMENT_STATE_HAS_LEDGER_ENTRIES:${sRow.state}`);
      }
      if (provPay && (provPay.status === 'SUCCEEDED' || provPay.status === 'REFUNDED') && !hasRecoverableOp && !hasManualReviewOp) {
        violations.push('STRANDED_PROVIDER_CHARGE_NO_RECOVERY_OP');
      }
      if (provRefSuccess && !hasRecoverableOp) {
        violations.push('INCONSISTENT_PROVIDER_REFUND_STATE');
      }
    }
  }

  return {
    ok: violations.length === 0,
    sagaId,
    state: sRow.state,
    version: Number(sRow.version),
    inFlightPending: !terminalStates.has(sRow.state) && (hasRecoverableOp || hasManualReviewOp),
    providerChargeCount: provPayRows.length,
    providerRefundCount: provRefRows.length,
    ledgerDebitCount: debits.length,
    ledgerRefundCount: refunds.length,
    operationCount: opsRows.length,
    eventCount: eventRows.length,
    violations
  };
}

async function verifySagaPersistedInvariants(pool, sagaId) {
  const sagaRes = await pool.query('SELECT * FROM sagas WHERE saga_id = $1', [sagaId]);
  if (sagaRes.rows.length === 0) {
    return { ok: false, sagaId, violations: ['SAGA_MISSING'] };
  }
  const sRow = sagaRes.rows[0];
  let snap;
  try {
    snap = typeof sRow.snapshot === 'string' ? JSON.parse(sRow.snapshot) : sRow.snapshot;
  } catch {
    return { ok: false, sagaId, violations: ['CORRUPT_SNAPSHOT_JSON'] };
  }

  const opsRes = await pool.query('SELECT * FROM payment_operations WHERE saga_id = $1 ORDER BY created_at ASC', [sagaId]);
  const provPayRes = await pool.query('SELECT * FROM provider_sim.payments WHERE idempotency_key = $1', [sRow.idempotency_key]);
  const refundKey = `${sRow.idempotency_key}:refund`;
  const provRefRes = await pool.query('SELECT * FROM provider_sim.refunds WHERE idempotency_key = $1', [refundKey]);
  const eventsRes = snap?.paymentId
    ? await pool.query('SELECT event_id, payload_hash, signature, applied_at FROM events WHERE provider_payment_id = $1', [snap.paymentId])
    : { rows: [] };

  return _evaluateSagaInvariants(sRow, opsRes.rows, provPayRes.rows, provRefRes.rows, eventsRes.rows);
}

async function verifyGlobalDatabaseInvariants(pool) {
  const sagasRes = await pool.query('SELECT * FROM sagas ORDER BY created_at ASC');
  const opsAll = await pool.query('SELECT * FROM payment_operations ORDER BY created_at ASC');
  const provPaysAll = await pool.query('SELECT * FROM provider_sim.payments');
  const provRefsAll = await pool.query('SELECT * FROM provider_sim.refunds');
  const eventsAll = await pool.query('SELECT event_id, provider_payment_id, payload_hash, signature, applied_at FROM events');

  const opsBySaga = new Map();
  for (const r of opsAll.rows) {
    let arr = opsBySaga.get(r.saga_id);
    if (!arr) { arr = []; opsBySaga.set(r.saga_id, arr); }
    arr.push(r);
  }
  const payByKey = new Map();
  for (const r of provPaysAll.rows) {
    let arr = payByKey.get(r.idempotency_key);
    if (!arr) { arr = []; payByKey.set(r.idempotency_key, arr); }
    arr.push(r);
  }
  const refByKey = new Map();
  for (const r of provRefsAll.rows) {
    let arr = refByKey.get(r.idempotency_key);
    if (!arr) { arr = []; refByKey.set(r.idempotency_key, arr); }
    arr.push(r);
  }
  const evtByPid = new Map();
  for (const r of eventsAll.rows) {
    if (!r.provider_payment_id) continue;
    let arr = evtByPid.get(r.provider_payment_id);
    if (!arr) { arr = []; evtByPid.set(r.provider_payment_id, arr); }
    arr.push(r);
  }

  const failures = [];
  let inFlightLagCount = 0;
  for (const sRow of sagasRes.rows) {
    const pid = sRow.provider_payment_id || null;
    const check = _evaluateSagaInvariants(
      sRow,
      opsBySaga.get(sRow.saga_id) || [],
      payByKey.get(sRow.idempotency_key) || [],
      refByKey.get(`${sRow.idempotency_key}:refund`) || [],
      pid ? (evtByPid.get(pid) || []) : []
    );
    if (check.inFlightPending) inFlightLagCount++;
    if (!check.ok && failures.length < 50) failures.push(check);
  }

  const dupPayKeys = await pool.query('SELECT idempotency_key, COUNT(*) AS n FROM provider_sim.payments GROUP BY idempotency_key HAVING COUNT(*) > 1');
  const dupRefKeys = await pool.query('SELECT idempotency_key, COUNT(*) AS n FROM provider_sim.refunds GROUP BY idempotency_key HAVING COUNT(*) > 1');
  const dupSagaKeys = await pool.query('SELECT idempotency_key, COUNT(*) AS n FROM sagas GROUP BY idempotency_key HAVING COUNT(*) > 1');
  const orphanOps = await pool.query('SELECT COUNT(*) AS n FROM payment_operations po LEFT JOIN sagas s ON po.saga_id = s.saga_id WHERE s.saga_id IS NULL');
  const orphanProvPayments = await pool.query(
    `SELECT COUNT(*) AS n
       FROM provider_sim.payments pp
       LEFT JOIN sagas s ON s.idempotency_key = pp.idempotency_key
      WHERE s.saga_id IS NULL`
  );
  const orphanProvRefunds = await pool.query(
    `SELECT COUNT(*) AS n
       FROM provider_sim.refunds pr
       LEFT JOIN provider_sim.payments pp ON pp.payment_id = pr.payment_id
       LEFT JOIN sagas s ON s.idempotency_key = pp.idempotency_key
      WHERE pp.payment_id IS NULL OR s.saga_id IS NULL`
  );

  const orphanPaymentCount = Number(orphanProvPayments.rows[0].n);
  const orphanRefundCount = Number(orphanProvRefunds.rows[0].n);
  const orphanOpCount = Number(orphanOps.rows[0].n);

  return {
    ok: failures.length === 0 &&
      dupPayKeys.rows.length === 0 &&
      dupRefKeys.rows.length === 0 &&
      dupSagaKeys.rows.length === 0 &&
      orphanOpCount === 0 &&
      orphanPaymentCount === 0 &&
      orphanRefundCount === 0,
    totalSagas: sagasRes.rows.length,
    failureCount: failures.length,
    inFlightLagCount,
    failures,
    duplicateProviderChargeKeys: dupPayKeys.rows.length,
    duplicateProviderRefundKeys: dupRefKeys.rows.length,
    duplicateSagaKeys: dupSagaKeys.rows.length,
    orphanOperations: orphanOpCount,
    orphanProviderPayments: orphanPaymentCount,
    orphanProviderRefunds: orphanRefundCount
  };
}

module.exports = { verifySagaPersistedInvariants, verifyGlobalDatabaseInvariants, oracleParseScaled };
