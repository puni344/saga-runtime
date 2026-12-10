import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

export const okAttempts = new Counter('saga_attempt_ok');
export const conflictAttempts = new Counter('saga_attempt_expected_conflict');
export const unexpectedErrors = new Counter('saga_unexpected_errors');
export const replicaAHits = new Counter('saga_replica_a_hits');
export const replicaBHits = new Counter('saga_replica_b_hits');

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:18080';
const WORKLOAD = __ENV.WORKLOAD || 'normal';
const RUN_TAG = __ENV.RUN_TAG || String(Date.now());
const VUS = Number(__ENV.VUS || 10);
const DURATION = __ENV.DURATION || '8s';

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
    scenario = (__ITER % 3 === 0) ? 'crash_after_success' : 'clean';
    amount = 1250 + ((__VU + __ITER) % 100);
  } else {
    key = `k6-${RUN_TAG}-norm-${__VU}-${__ITER}`;
    amount = 1250 + ((__VU + __ITER) % 100);
  }

  const headers = { 'Content-Type': 'application/json' };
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
      if (recRes.status === 200) okAttempts.add(1);
      else if (recRes.status === 409) conflictAttempts.add(1);
      else unexpectedErrors.add(1);
    }
  } else if (attRes.status === 409) {
    conflictAttempts.add(1);
  } else {
    unexpectedErrors.add(1);
  }
}
