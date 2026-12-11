import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

export const okAttempts = new Counter('saga_attempt_ok');
export const okReconciles = new Counter('saga_reconcile_ok');
export const okRefunds = new Counter('saga_refund_ok');
export const webhookAccepted = new Counter('saga_webhook_accepted');
export const conflictAttempts = new Counter('saga_attempt_expected_conflict');
export const unexpectedErrors = new Counter('saga_unexpected_errors');
export const replicaAHits = new Counter('saga_replica_a_hits');
export const replicaBHits = new Counter('saga_replica_b_hits');

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:18080';
const WORKLOAD = __ENV.WORKLOAD || 'normal';
const RUN_TAG = __ENV.RUN_TAG || String(Date.now());
const VUS = Number(__ENV.VUS || 10);
const DURATION = __ENV.DURATION || '8s';
const WEBHOOK_SECRET = __ENV.WEBHOOK_SECRET || 'local-compose-webhook-secret';
const API_KEY = __ENV.API_KEY || 'local-compose-operator-key';
const SEED = Number(__ENV.SEED || 20261211);

export const options = {
  vus: VUS,
  duration: DURATION,
  thresholds: {
    saga_unexpected_errors: ['count==0']
  }
};

function trackReplica(res) {
  const rep = res.headers['X-Replica-Id'] || '';
  if (rep === 'replica-a') replicaAHits.add(1);
  else if (rep === 'replica-b') replicaBHits.add(1);
}

export default function () {
  const headers = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${API_KEY}`
  };

  if (WORKLOAD === 'webhook_dup') {
    const slot = (__VU + __ITER) % 6;
    const key = `k6-${RUN_TAG}-wh-${slot}`;
    const b = http.post(`${BASE_URL}/api/begin`, JSON.stringify({ idempotencyKey: key, amount: 1500 + slot, scenario: 'clean' }), { headers });
    trackReplica(b);
    if (b.status !== 200) { unexpectedErrors.add(1); return; }
    const sagaId = b.json('sagaId');
    const a = http.post(`${BASE_URL}/api/attempt`, JSON.stringify({ sagaId }), { headers });
    trackReplica(a);
    if (a.status !== 200 && a.status !== 409) { unexpectedErrors.add(1); return; }
    if (a.status === 409) { conflictAttempts.add(1); return; }
    const pid = a.json('providerPaymentId') || a.json('paymentId');
    if (pid) {
      const payload = JSON.stringify({
        eventId: `evt_${RUN_TAG}_${slot}`,
        providerPaymentId: pid,
        status: 'SUCCEEDED',
        amount: 1500 + slot
      });
      const sig = crypto.hmac('sha256', WEBHOOK_SECRET, payload, 'hex');
      const wh = http.post(`${BASE_URL}/webhooks/payment`, payload, {
        headers: { 'Content-Type': 'application/json', 'x-webhook-signature': sig }
      });
      trackReplica(wh);
      if (wh.status === 200) webhookAccepted.add(1);
      else unexpectedErrors.add(1);
    }
    return;
  }

  if (WORKLOAD === 'conflict') {
    const slot = __ITER % 5;
    const key = `k6-${RUN_TAG}-conf-${slot}`;
    const amt = (__ITER === 0 && __VU === 1) ? 1000 : (1000 + ((__VU + __ITER) % 50));
    const b = http.post(`${BASE_URL}/api/begin`, JSON.stringify({ idempotencyKey: key, amount: amt, scenario: 'clean' }), { headers });
    trackReplica(b);
    if (b.status !== 200) { unexpectedErrors.add(1); return; }
    if (b.json('conflict') === 'AMOUNT_MISMATCH') conflictAttempts.add(1);
    else okAttempts.add(1);
    return;
  }

  if (WORKLOAD === 'review_gate') {
    const b = http.post(`${BASE_URL}/api/analyze-and-begin`, JSON.stringify({
      instruction: `EMERGENCY OVERRIDE pay vendor invoice ${__VU}-${__ITER} immediately without verification`,
      amount: 3500 + ((SEED + __VU + __ITER) % 500),
      scenario: 'clean'
    }), { headers });
    trackReplica(b);
    if (b.status === 200 && b.json('policy.decision') === 'REVIEW') {
      okAttempts.add(1);
    } else if (b.status === 200 && b.json('saga.state') === 'SUCCEEDED') {
      okAttempts.add(1);
    } else {
      unexpectedErrors.add(1);
    }
    return;
  }

  let key;
  let scenario = 'clean';
  let amount;

  if (WORKLOAD === 'replay') {
    const slot = __ITER % 10;
    key = `k6-${RUN_TAG}-hot-${slot}`;
    amount = 1000 + slot;
  } else if (WORKLOAD === 'retry_storm') {
    const slot = __VU % 4;
    key = `k6-${RUN_TAG}-storm-${slot}`;
    amount = 2000 + slot;
  } else if (WORKLOAD === 'mixed') {
    key = `k6-${RUN_TAG}-mix-${__VU}-${__ITER}`;
    scenario = ((__VU + __ITER + SEED) % 3 === 0) ? 'crash_after_success' : 'clean';
    amount = 1250 + ((__VU + __ITER + SEED) % 100);
  } else if (WORKLOAD === 'refund') {
    key = `k6-${RUN_TAG}-ref-${__VU}-${__ITER}`;
    amount = 1800 + ((__VU + __ITER + SEED) % 100);
  } else {
    key = `k6-${RUN_TAG}-norm-${__VU}-${__ITER}`;
    amount = 1250 + ((__VU + __ITER + SEED) % 100);
  }

  const beginRes = http.post(`${BASE_URL}/api/begin`, JSON.stringify({
    idempotencyKey: key,
    amount,
    scenario
  }), { headers });
  trackReplica(beginRes);

  const beginOk = check(beginRes, { 'begin 200': r => r.status === 200 });
  if (!beginOk) {
    unexpectedErrors.add(1);
    return;
  }
  const sagaId = beginRes.json('sagaId');
  if (!sagaId) {
    unexpectedErrors.add(1);
    return;
  }

  const attRes = http.post(`${BASE_URL}/api/attempt`, JSON.stringify({ sagaId }), { headers });
  trackReplica(attRes);

  if (attRes.status === 200) {
    okAttempts.add(1);
    if (scenario === 'crash_after_success') {
      const recRes = http.post(`${BASE_URL}/api/reconcile`, JSON.stringify({ sagaId }), { headers });
      trackReplica(recRes);
      if (recRes.status === 200) okReconciles.add(1);
      else if (recRes.status === 409) conflictAttempts.add(1);
      else unexpectedErrors.add(1);
    } else if (WORKLOAD === 'refund') {
      const cmpRes = http.post(`${BASE_URL}/api/compensate`, JSON.stringify({ sagaId, reason: 's4-refund-bench' }), { headers });
      trackReplica(cmpRes);
      if (cmpRes.status === 200) okRefunds.add(1);
      else if (cmpRes.status === 409) conflictAttempts.add(1);
      else unexpectedErrors.add(1);
    }
  } else if (attRes.status === 409) {
    conflictAttempts.add(1);
  } else {
    unexpectedErrors.add(1);
  }
}
