const test = require('node:test');
const assert = require('node:assert/strict');
const { parseMoneyScaled, scaledToPgString, addMoney, subMoney, moneyEquals, normalizeAmount } = require('../src/money');
const { SagaEngine } = require('../src/saga');
const { PaymentRailSimulator } = require('../src/rail');

test('s3.0 audit: fixed-point money helpers prevent binary float drift and validate 4-decimal/range bounds', () => {
  assert.equal(addMoney(0.1, 0.2), 0.3);
  assert.equal(subMoney(0.3, 0.1), 0.2);
  assert.equal(moneyEquals('19.9900', 19.99), true);
  assert.equal(scaledToPgString(parseMoneyScaled(19.99)), '19.9900');
  assert.equal(normalizeAmount('1234.50'), 1234.5);

  assert.throws(() => parseMoneyScaled(0), /Amount must be positive/);
  assert.throws(() => parseMoneyScaled(-5), /Amount must be positive/);
  assert.throws(() => parseMoneyScaled(1.12345), /INVALID_MONEY_PRECISION/);
  assert.throws(() => parseMoneyScaled(900000000001), /AMOUNT_OUT_OF_RANGE/);
});

test('s3.0 audit: reconciling refund_unknown resolves to REFUNDED if provider settled, or returns to COMPENSATING (never SUCCEEDED) if still SUCCEEDED', async () => {
  // Case A: external refund actually succeeded despite UNKNOWN response
  const railSettled = new PaymentRailSimulator();
  const s1 = new SagaEngine({ amount: 0.3, scenario: 'clean', rail: railSettled });
  await s1.attempt();
  assert.equal(s1.state, 'SUCCEEDED');

  railSettled._refundFailMode = 'refund_unknown';
  s1.compensate('customer refund');
  assert.equal(s1.state, 'EXTERNAL_UNKNOWN');

  // Simulate provider having completed refund out-of-band / response lost after commit
  railSettled._refundFailMode = 'none';
  railSettled.setPaymentStatus(s1.paymentId, 'REFUNDED');
  s1.reconcile();
  assert.equal(s1.state, 'REFUNDED');
  assert.equal(s1.ledger.debit, 0);
  assert.equal(s1.ledger.entries.filter(e => e.kind === 'REFUND').length, 1);

  // Case B: external refund did NOT apply (provider still SUCCEEDED) -> stays COMPENSATING, never regresses to SUCCEEDED
  const railPending = new PaymentRailSimulator();
  const s2 = new SagaEngine({ amount: 1500, scenario: 'clean', rail: railPending });
  await s2.attempt();
  railPending._refundFailMode = 'refund_unknown';
  s2.compensate('customer refund');
  assert.equal(s2.state, 'EXTERNAL_UNKNOWN');

  railPending._refundFailMode = 'none';
  s2.reconcile();
  assert.equal(s2.state, 'COMPENSATING');
  assert.equal(s2.ledger.entries.filter(e => e.kind === 'REFUND').length, 0);
});

test('s3.0 audit: REFUNDED webhook reconciles COMPENSATING saga cleanly with 1 REFUND ledger entry', async () => {
  const rail = new PaymentRailSimulator();
  const engine = new SagaEngine({ amount: 1200, scenario: 'clean', rail });
  await engine.attempt();
  rail._refundFailMode = 'refund_failure';
  await engine.compensateAsync('refund fail');
  assert.equal(engine.state, 'COMPENSATING');

  rail._refundFailMode = 'none';
  const wh = await engine.applyEventAsync({
    eventId: 'evt_refund_wh_1',
    providerPaymentId: engine.providerPaymentId,
    type: 'refund',
    status: 'REFUNDED',
    amount: 1200
  });
  assert.equal(wh.applied, true);
  assert.equal(wh.reason, 'RECONCILED_REFUNDED');
  assert.equal(engine.state, 'REFUNDED');
  assert.equal(engine.ledger.debit, 0);
  assert.equal(engine.ledger.entries.filter(e => e.kind === 'REFUND').length, 1);
});
