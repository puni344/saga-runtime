const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { createPersistenceFromEnv } = require('./persistence/factory');
const { scenarios } = require('./saga');
const { MockRiskAnalyzer, LLMRiskAnalyzer } = require('./ai/risk-analyzer');
const { validateAndEvaluatePolicy } = require('./ai/policy');
const { evaluate, printReport } = require('./ai/evaluate');
const { getDevSet, getHeldOutSet, getFinalTestSet } = require('./ai/eval-dataset');
const { verify: verifyWebhookSignature } = require('./webhook');

const root = path.join(__dirname, '..', 'static');
const port = process.env.PORT || 3000;
const riskAnalyzer = process.env.AI_API_KEY ? new LLMRiskAnalyzer() : new MockRiskAnalyzer();
const shutdownDeadlineMs = Number(process.env.SHUTDOWN_DEADLINE_MS || 3000);

let store = null;
let adapter = null;
let rail = null;
let telemetry = null;
let recoveryWorker = null;
let closePersistence = async () => {};
let draining = false;
let activeRequests = 0;

const mime = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8' };

function send(res, code, body, type = 'application/json; charset=utf-8', extraHeaders = {}) {
  if (telemetry) telemetry.recordHttpStatus(code);
  res.writeHead(code, {
    'Content-Type': type,
    'Cache-Control': 'no-store',
    ...(telemetry ? { 'X-Replica-Id': telemetry.replicaId } : {}),
    ...extraHeaders
  });
  res.end(type.startsWith('application/json') ? JSON.stringify(body) : body);
}
function mapErrorToStatus(err) {
  const code = err?.code || '';
  const msg = String(err?.message || '');
  if (code === 'CONCURRENT_ACCESS' || msg.startsWith('CONCURRENT_ACCESS')) return 409;
  if (code === 'BODY_TOO_LARGE' || msg === 'BODY_TOO_LARGE') return 413;
  if (code === 'PERSISTED_STATE_CORRUPT' || code === 'STORE_NOT_READY' ||
      msg.startsWith('PERSISTED_STATE_CORRUPT') || msg.startsWith('STORE_NOT_READY')) return 503;
  return 400;
}
function body(req, maxBytes = 1 << 20) {
  return new Promise((resolve, reject) => {
    let s = '';
    req.on('data', c => {
      s += c;
      if (s.length > maxBytes) { req.destroy(); reject(new Error('BODY_TOO_LARGE')); }
    });
    req.on('end', () => { try { resolve(s ? JSON.parse(s) : {}); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}

function rawBody(req, maxBytes = 1 << 20) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', c => {
      size += c.length;
      if (size > maxBytes) { req.destroy(); reject(new Error('BODY_TOO_LARGE')); }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  const correlationId = req.headers['x-request-id'] || crypto.randomBytes(6).toString('hex');
  activeRequests++;
  const extraHeaders = { 'X-Request-Id': correlationId };
  try {
    if (req.url === '/api/health') {
      const hc = await adapter.healthCheck();
      if (!hc.ok) return send(res, 503, { ok: false, service: 'saga-runtime', version: '3.0', error: hc.error }, 'application/json; charset=utf-8', extraHeaders);
      return send(res, 200, { ok: true, service: 'saga-runtime', version: '3.0' }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.url === '/api/ready') {
      const hc = await adapter.healthCheck();
      if (draining || !hc.ok) {
        return send(res, 503, { ok: false, draining, replicaId: telemetry?.replicaId || null, error: draining ? 'DRAINING' : hc.error }, 'application/json; charset=utf-8', extraHeaders);
      }
      return send(res, 200, { ok: true, draining: false, replicaId: telemetry?.replicaId || null }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.url === '/api/metrics') {
      if (telemetry && adapter.operations) {
        try { telemetry.recoveryBacklog = await adapter.operations.getBacklogCount(); } catch {}
      }
      return send(res, 200, telemetry ? telemetry.snapshot() : {}, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.url === '/metrics') {
      if (telemetry && adapter.operations) {
        try { telemetry.recoveryBacklog = await adapter.operations.getBacklogCount(); } catch {}
      }
      return send(res, 200, telemetry ? telemetry.toPrometheusText() : '', 'text/plain; version=0.0.4; charset=utf-8', extraHeaders);
    }
    if (draining && req.method === 'POST') {
      return send(res, 503, { error: 'SERVER_DRAINING' }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.url === '/api/scenarios') return send(res, 200, Object.values(scenarios), 'application/json; charset=utf-8', extraHeaders);
    if (req.method === 'POST' && req.url === '/api/begin') {
      const { idempotencyKey, amount, scenario } = await body(req);
      const result = adapter.operations
        ? await adapter.begin(idempotencyKey, amount, scenario)
        : await adapter.withLock('__begin_' + (idempotencyKey || ''), () => adapter.begin(idempotencyKey, amount, scenario));
      return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/attempt') {
      const { sagaId } = await body(req);
      if (!sagaId || typeof sagaId !== 'string') return send(res, 400, { error: 'sagaId required' }, 'application/json; charset=utf-8', extraHeaders);
      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const result = await adapter.operations.executeHttpAttempt(sagaId, claimOwner);
        if (!result) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      if (!engine) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      const result = await adapter.withLock(sagaId, () => engine.attempt());
      return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/reconcile') {
      const { sagaId } = await body(req);
      if (!sagaId || typeof sagaId !== 'string') return send(res, 400, { error: 'sagaId required' }, 'application/json; charset=utf-8', extraHeaders);
      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const result = await adapter.operations.executeHttpReconcile(sagaId, claimOwner);
        if (!result) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      if (!engine) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      await adapter.withLock(sagaId, async () => {
        await engine.reconcileAsync();
      });
      return send(res, 200, engine.toResult(), 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/retry') {
      const { sagaId } = await body(req);
      if (!sagaId || typeof sagaId !== 'string') return send(res, 400, { error: 'sagaId required' }, 'application/json; charset=utf-8', extraHeaders);
      const engine = await adapter.load(sagaId);
      if (!engine) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      const result = await adapter.withLock(sagaId, () => engine.retry());
      return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/compensate') {
      const { sagaId, reason } = await body(req);
      if (!sagaId || typeof sagaId !== 'string') return send(res, 400, { error: 'sagaId required' }, 'application/json; charset=utf-8', extraHeaders);
      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const result = await adapter.operations.executeHttpCompensate(sagaId, reason || 'manual compensation', claimOwner);
        if (!result) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      if (!engine) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      await adapter.withLock(sagaId, async () => {
        await engine.compensateAsync(reason || 'manual compensation');
      });
      return send(res, 200, engine.toResult(), 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/compensate/retry') {
      const { sagaId, reason } = await body(req);
      if (!sagaId || typeof sagaId !== 'string') return send(res, 400, { error: 'sagaId required' }, 'application/json; charset=utf-8', extraHeaders);
      if (!adapter.operations) return send(res, 400, { error: 'COMPENSATE_RETRY_REQUIRES_DURABLE_OPERATIONS' }, 'application/json; charset=utf-8', extraHeaders);
      const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
      const result = await adapter.operations.executeHttpCompensate(sagaId, reason || 'manual retry compensation', claimOwner, { retryExisting: true });
      if (!result) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      return send(res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/simulate') {
      const { amount, scenario } = await body(req);
      const engine = new (require('./saga').SagaEngine)({ amount, scenario, rail });
      const result = await engine.run();
      return send(res, 200, result);
    }
    if (req.method === 'POST' && req.url === '/api/benchmark') {
      const { n, seed } = await body(req);
      const engine = new (require('./saga').SagaEngine)({ amount: 1000, rail });
      return send(res, 200, await engine.benchmark(Number(n) || 100, Number(seed) || 42));
    }
    if (req.method === 'GET' && req.url === '/api/sagas') {
      const ids = await adapter.list();
      const loaded = await Promise.all(ids.map(id => adapter.load(id)));
      return send(res, 200, loaded.filter(Boolean).map(e => e.toResult()));
    }
    if (req.method === 'POST' && req.url === '/api/analyze') {
      const { instruction, amount, context } = await body(req);
      if (!instruction || typeof instruction !== 'string') return send(res, 400, { error: 'instruction required' });
      const numAmount = Number(amount);
      let aiResult;
      try {
        aiResult = await riskAnalyzer.analyze({ instruction, amount: numAmount, context });
      } catch (e) {
        aiResult = null;
      }
      const decision = validateAndEvaluatePolicy(aiResult, { instruction, amount: numAmount });
      return send(res, 200, { ai: aiResult, policy: decision });
    }
    if (req.method === 'POST' && req.url === '/api/analyze-and-begin') {
      const { instruction, amount, context, scenario } = await body(req);
      if (!instruction || typeof instruction !== 'string') return send(res, 400, { error: 'instruction required' });
      const numAmount = Number(amount);
      let aiResult;
      try {
        aiResult = await riskAnalyzer.analyze({ instruction, amount: numAmount, context });
      } catch (e) {
        aiResult = null;
      }
      const decision = validateAndEvaluatePolicy(aiResult, { instruction, amount: numAmount });
      const idempotencyKey = 'ai_' + Date.now().toString(36) + '_' + crypto.randomBytes(4).toString('hex');
      if (decision.decision === 'BLOCK') return send(res, 200, { ai: aiResult, policy: decision, saga: null });
      const review = decision.reviewRequired ? {
        status: 'PENDING', source: 'RISK_CLASSIFIER', flag: decision.riskFlag || 'VERIFICATION_REQUIRED',
        requirements: decision.verificationRequirements || [], createdAt: new Date().toISOString()
      } : null;
      const contextData = {
        aiStructuredIntent: decision.structuredIntent,
        structuredChecks: decision.structuredChecks,
        paymentFacts: decision.paymentFacts,
        verificationRequirements: decision.verificationRequirements || []
      };
      const result = await adapter.withLock('__begin_' + idempotencyKey, () => adapter.begin(idempotencyKey, numAmount, scenario || 'clean', { riskFlag: decision.riskFlag, review, context: contextData }));
      if (result.duplicate) return send(res, 200, { ai: aiResult, policy: decision, saga: result });
      const engine = await adapter.load(result.sagaId);
      if (decision.decision === 'REVIEW') {
        // AI interpretation raised verification gates: money stays locked until a
        // human/verifier clears them. No payment is created.
        return send(res, 200, { ai: aiResult, policy: decision, saga: engine.toResult() });
      }
      const sagaResult = await adapter.withLock(result.sagaId, () => engine.attempt());
      return send(res, 200, { ai: aiResult, policy: decision, saga: sagaResult });
    }
    if (req.method === 'GET' && req.url === '/api/reviews') {
      const ids = await adapter.list();
      const loaded = await Promise.all(ids.map(id => adapter.load(id)));
      const reviews = loaded.filter(Boolean).map(e => e.toResult()).filter(saga => saga.review && saga.review.status === 'PENDING');
      return send(res, 200, reviews);
    }
    if (req.method === 'POST' && req.url === '/api/review') {
      const { sagaId, decision: reviewAction } = await body(req);
      if (!sagaId || typeof sagaId !== 'string') return send(res, 400, { error: 'sagaId required' }, 'application/json; charset=utf-8', extraHeaders);
      if (reviewAction !== 'approve' && reviewAction !== 'deny') return send(res, 400, { error: 'decision must be approve or deny' }, 'application/json; charset=utf-8', extraHeaders);
      if (adapter.operations && typeof adapter.operations.resolveReviewTransaction === 'function') {
        const resObj = await adapter.operations.resolveReviewTransaction(sagaId, reviewAction);
        if (!resObj) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(res, 200, resObj, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      if (!engine) return send(res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      const result = await adapter.withLock(sagaId, () => engine.resolveReviewAsync(reviewAction));
      return send(res, 200, { ...result, saga: engine.toResult() }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'POST' && req.url === '/api/evaluate') {
      const { dataset } = await body(req);
      const data = dataset === 'heldout' ? getHeldOutSet() : dataset === 'final' ? getFinalTestSet() : getDevSet();
      const report = await evaluate(riskAnalyzer, data);
      return send(res, 200, { accuracy: report.accuracy, macro: report.macro, perClass: report.perClass, highRisk: { precision: report.highRiskPrecision, recall: report.highRiskRecall, fp: report.highRiskFalsePositives, fn: report.highRiskFalseNegatives }, confusion: report.confusion, total: report.total });
    }
    if (req.method === 'POST' && req.url === '/webhooks/payment') {
      // Webhook ingestion boundary: HMAC-SHA256 over the exact raw body. Without a
      // valid signature the body is never parsed. The webhook records an external
      // fact and lets the saga reconcile; it NEVER moves money by itself.
      const raw = await rawBody(req);
      const secret = process.env.WEBHOOK_SECRET;
      if (!secret) return send(res, 503, { error: 'WEBHOOK_SECRET_NOT_CONFIGURED' });
      if (!verifyWebhookSignature(secret, raw, req.headers['x-webhook-signature'])) {
        return send(res, 401, { error: 'INVALID_WEBHOOK_SIGNATURE' });
      }
      let payload;
      try { payload = JSON.parse(raw.toString('utf8')); } catch { return send(res, 400, { error: 'INVALID_JSON' }, 'application/json; charset=utf-8', extraHeaders); }
      if (!payload.eventId || !payload.providerPaymentId || !payload.status) return send(res, 400, { error: 'EVENT_MISSING_FIELDS' }, 'application/json; charset=utf-8', extraHeaders);
      const payloadHash = crypto.createHash('sha256').update(raw).digest('hex');

      if (adapter.operations) {
        const resObj = await adapter.operations.applyWebhookTransaction({
          eventId: payload.eventId,
          payload,
          payloadHash,
          signature: req.headers['x-webhook-signature']
        });
        if (resObj.conflict) return send(res, 409, { error: 'EVENT_PAYLOAD_CONFLICT', eventId: payload.eventId }, 'application/json; charset=utf-8', extraHeaders);
        return send(res, 200, { status: 'accepted', ...resObj }, 'application/json; charset=utf-8', extraHeaders);
      }

      const sagaId = await adapter.findSagaByProviderPaymentId(payload.providerPaymentId);
      if (!sagaId) {
        const recorded = await adapter.hasEvent(payload.eventId);
        await adapter.recordEvent({ eventId: payload.eventId, providerPaymentId: payload.providerPaymentId, eventType: payload.type || 'payment', receivedAt: payload.receivedAt, payloadHash, signature: req.headers['x-webhook-signature'] });
        return send(res, 200, { status: 'accepted', applied: false, reason: recorded ? 'DUPLICATE_EVENT' : 'UNKNOWN_PAYMENT', eventId: payload.eventId }, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      const result = await adapter.withLock(sagaId, () => engine.applyEventAsync({ ...payload, payloadHash, signature: req.headers['x-webhook-signature'] }));
      return send(res, 200, { status: 'accepted', ...result, sagaId }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'GET' && req.url === '/api/events') {
      return send(res, 200, { events: await adapter.listEvents() });
    }
    if (req.url.startsWith('/api/')) return send(res, 404, { error: 'Not found' });
    const clean = req.url.split('?')[0];
    const file = clean === '/' ? path.join(root, 'index.html') : path.join(root, clean);
    if (!file.startsWith(root) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) return send(res, 404, { error: 'not found' });
    const ext = path.extname(file);
    send(res, 200, fs.readFileSync(file), mime[ext] || 'application/octet-stream', extraHeaders);
  } catch (e) {
    if (telemetry) {
      if (mapErrorToStatus(e) >= 500) telemetry.inc('db_errors_total');
      telemetry.log('error', 'http_request_error', { path: req.url, correlationId, error: e.message });
    }
    send(res, mapErrorToStatus(e), { error: e instanceof SyntaxError ? 'INVALID_JSON' : e.message }, 'application/json; charset=utf-8', extraHeaders);
  } finally {
    activeRequests = Math.max(0, activeRequests - 1);
  }
});

async function start() {
  const ctx = await createPersistenceFromEnv(process.env);
  store = ctx.store;
  adapter = ctx.adapter;
  rail = ctx.rail;
  telemetry = ctx.telemetry;
  recoveryWorker = ctx.recoveryWorker;
  closePersistence = ctx.close;
  if (recoveryWorker) {
    recoveryWorker.start();
  }
  await new Promise((resolve) => {
    server.listen(port, () => {
      if (telemetry) telemetry.log('info', 'server_started', { backend: ctx.backend, port });
      console.log(`Saga Runtime v3 (${ctx.backend}) running on http://localhost:${port}`);
      resolve();
    });
  });
}

start().catch((err) => {
  console.error('Saga Runtime failed to initialize persistence:', err.message);
  process.exit(1);
});

let shuttingDown = false;
function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  draining = true;
  if (telemetry) telemetry.log('info', 'shutdown_started', { signal, activeRequests });

  const timer = setTimeout(() => process.exit(1), shutdownDeadlineMs);
  timer.unref();

  server.close(() => {
    Promise.resolve(closePersistence()).finally(() => {
      clearTimeout(timer);
      process.exit(0);
    });
  });
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
if (typeof process.send === 'function') {
  process.on('message', (msg) => { if (msg === 'shutdown') shutdown('IPC'); });
}

module.exports = { server, getStore: () => store, getAdapter: () => adapter, getRail: () => rail, getTelemetry: () => telemetry };
