const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { createPersistenceFromEnv } = require('./persistence/factory');
const { scenarios } = require('./saga');
const { MockRiskAnalyzer, LLMRiskAnalyzer } = require('./ai/risk-analyzer');
const { validateAndEvaluatePolicy } = require('./ai/policy');
const { evaluate } = require('./ai/evaluate');
const { getDevSet, getHeldOutSet, getFinalTestSet } = require('./ai/eval-dataset');
const { verify: verifyWebhookSignature, verifyTimestamped, verifyTimestamp, validateWebhookPayload } = require('./webhook');
const {
  SCOPES,
  scopeIdempotencyKey,
  scrubSensitiveString,
  sanitizeCorrelationId,
  resolveSecurityConfig,
  KeyRegistry,
  hasAnyPermission,
  assertSagaOwnership,
  resolveClientIp,
  RateLimiter,
  buildSecurityHeaders,
  evaluateCors
} = require('./security');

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

let secConfig = null;
let keyRegistry = null;
let rateLimiter = null;

function ensureSecurityInitialized() {
  if (!secConfig) {
    secConfig = resolveSecurityConfig(process.env);
    keyRegistry = new KeyRegistry(process.env);
    rateLimiter = new RateLimiter({
      windowMs: secConfig.rateLimitWindowMs,
      maxRequests: secConfig.rateLimitMax
    });
  }
}

const mime = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8' };

function send(req, res, code, bodyData, type = 'application/json; charset=utf-8', extraHeaders = {}) {
  if (telemetry) telemetry.recordHttpStatus(code);
  const cfg = secConfig || { enableHsts: false, trustProxy: false };
  res.writeHead(code, {
    'Content-Type': type,
    'Cache-Control': 'no-store',
    ...buildSecurityHeaders(req, cfg),
    ...(telemetry ? { 'X-Replica-Id': telemetry.replicaId } : {}),
    ...extraHeaders
  });
  res.end(type.startsWith('application/json') ? JSON.stringify(bodyData) : bodyData);
}

function mapErrorToStatus(err) {
  const code = err?.code || '';
  const msg = String(err?.message || '');
  if (code === 'CONCURRENT_ACCESS' || msg.startsWith('CONCURRENT_ACCESS')) return 409;
  if (code === 'BODY_TOO_LARGE' || msg === 'BODY_TOO_LARGE') return 413;
  if (code === 'UNSUPPORTED_MEDIA_TYPE' || msg === 'UNSUPPORTED_MEDIA_TYPE') return 415;
  if (code === 'PERSISTED_STATE_CORRUPT' || code === 'STORE_NOT_READY' ||
      msg.startsWith('PERSISTED_STATE_CORRUPT') || msg.startsWith('STORE_NOT_READY')) return 503;
  return 400;
}

function assertJsonContentType(req) {
  const ct = String(req.headers['content-type'] || '').toLowerCase();
  if (!ct.includes('application/json')) {
    const err = new Error('UNSUPPORTED_MEDIA_TYPE');
    err.code = 'UNSUPPORTED_MEDIA_TYPE';
    throw err;
  }
}

function body(req, maxBytes = 65536) {
  assertJsonContentType(req);
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', c => {
      size += c.length;
      if (size > maxBytes) { req.destroy(); reject(new Error('BODY_TOO_LARGE')); return; }
      chunks.push(c);
    });
    req.on('end', () => {
      try {
        const raw = Buffer.concat(chunks).toString('utf8');
        if (!raw) return resolve({});
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          return reject(new Error('INVALID_JSON_OBJECT'));
        }
        resolve(parsed);
      } catch (e) {
        reject(e);
      }
    });
    req.on('error', reject);
  });
}

function rawBody(req, maxBytes = 131072) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', c => {
      size += c.length;
      if (size > maxBytes) { req.destroy(); reject(new Error('BODY_TOO_LARGE')); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function parsePagination(searchParams) {
  const rawLimit = searchParams.get('limit');
  const rawOffset = searchParams.get('offset');
  let limit = 50;
  let offset = 0;
  if (rawLimit !== null) {
    if (!/^\d+$/.test(rawLimit) || Number(rawLimit) < 1 || Number(rawLimit) > 100) {
      return { ok: false, error: 'INVALID_PAGINATION_LIMIT' };
    }
    limit = Number(rawLimit);
  }
  if (rawOffset !== null) {
    if (!/^\d+$/.test(rawOffset) || Number(rawOffset) > 1000000) {
      return { ok: false, error: 'INVALID_PAGINATION_OFFSET' };
    }
    offset = Number(rawOffset);
  }
  return { ok: true, limit, offset };
}

function parseBoundedText(val, field, maxLen, required = false) {
  if (val === undefined || val === null) {
    if (required) return { ok: false, error: `${field} required` };
    return { ok: true, value: undefined };
  }
  if (typeof val !== 'string') return { ok: false, error: `${field} must be a string` };
  if (required && val.trim().length === 0) return { ok: false, error: `${field} required` };
  if (val.length > maxLen) return { ok: false, error: `${field} exceeds max length ${maxLen}` };
  return { ok: true, value: val };
}

function isProtectedPath(pathname) {
  return pathname.startsWith('/api/') || pathname === '/metrics';
}

function getWebhookSecrets() {
  const list = [];
  if (process.env.WEBHOOK_SECRETS) list.push(process.env.WEBHOOK_SECRETS);
  if (process.env.WEBHOOK_SECRET) list.push(process.env.WEBHOOK_SECRET);
  if (process.env.WEBHOOK_PREVIOUS_SECRET) list.push(process.env.WEBHOOK_PREVIOUS_SECRET);
  return list.join(',');
}

const KNOWN_ROUTES = new Map([
  ['/api/health', ['GET']],
  ['/api/ready', ['GET']],
  ['/api/metrics', ['GET']],
  ['/metrics', ['GET']],
  ['/api/scenarios', ['GET']],
  ['/api/begin', ['POST']],
  ['/api/attempt', ['POST']],
  ['/api/reconcile', ['POST']],
  ['/api/retry', ['POST']],
  ['/api/compensate', ['POST']],
  ['/api/compensate/retry', ['POST']],
  ['/api/simulate', ['POST']],
  ['/api/benchmark', ['POST']],
  ['/api/sagas', ['GET']],
  ['/api/analyze', ['POST']],
  ['/api/analyze-and-begin', ['POST']],
  ['/api/reviews', ['GET']],
  ['/api/review', ['POST']],
  ['/api/evaluate', ['POST']],
  ['/api/events', ['GET']],
  ['/webhooks/payment', ['POST']]
]);

const server = http.createServer({
  maxHeaderSize: Number(process.env.HTTP_MAX_HEADER_SIZE || 16384)
}, async (req, res) => {
  ensureSecurityInitialized();
  const correlationId = sanitizeCorrelationId(req.headers['x-request-id']);
  activeRequests++;
  const cors = evaluateCors(req, secConfig);
  const extraHeaders = { 'X-Request-Id': correlationId, ...cors.headers };

  try {
    if (!cors.ok) {
      return send(req, res, 403, { error: 'CORS_ORIGIN_FORBIDDEN' }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (req.method === 'OPTIONS') {
      res.writeHead(204, {
        ...buildSecurityHeaders(req, secConfig),
        ...extraHeaders
      });
      return res.end();
    }

    const rawUrl = String(req.url || '/');
    if (rawUrl.length > 2048) {
      return send(req, res, 414, { error: 'URI_TOO_LONG' }, 'application/json; charset=utf-8', extraHeaders);
    }

    const qIdx = rawUrl.indexOf('?');
    const pathname = qIdx >= 0 ? rawUrl.slice(0, qIdx) : rawUrl;
    const searchParams = new URLSearchParams(qIdx >= 0 ? rawUrl.slice(qIdx + 1) : '');
    let paramCount = 0;
    for (const _ of searchParams.keys()) {
      paramCount++;
      if (paramCount > 10) {
        return send(req, res, 400, { error: 'TOO_MANY_QUERY_PARAMS' }, 'application/json; charset=utf-8', extraHeaders);
      }
    }

    if (pathname === '/api/health' && req.method === 'GET') {
      const hc = await adapter.healthCheck();
      if (!hc.ok) {
        return send(req, res, 503, { ok: false, service: 'saga-runtime', version: '3.0', error: scrubSensitiveString(hc.error || 'UNHEALTHY') }, 'application/json; charset=utf-8', extraHeaders);
      }
      return send(req, res, 200, { ok: true, service: 'saga-runtime', version: '3.0' }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (pathname === '/api/ready' && req.method === 'GET') {
      const hc = await adapter.healthCheck();
      if (draining || !hc.ok) {
        return send(req, res, 503, { ok: false, draining, replicaId: telemetry?.replicaId || null, error: draining ? 'DRAINING' : scrubSensitiveString(hc.error || 'NOT_READY') }, 'application/json; charset=utf-8', extraHeaders);
      }
      return send(req, res, 200, { ok: true, draining: false, replicaId: telemetry?.replicaId || null }, 'application/json; charset=utf-8', extraHeaders);
    }

    const allowedMethods = KNOWN_ROUTES.get(pathname);
    if (allowedMethods && !allowedMethods.includes(req.method)) {
      return send(req, res, 405, { error: 'METHOD_NOT_ALLOWED' }, 'application/json; charset=utf-8', {
        ...extraHeaders,
        Allow: allowedMethods.join(', ')
      });
    }

    if (!allowedMethods && (pathname.startsWith('/api/') || pathname.startsWith('/webhooks/'))) {
      return send(req, res, 404, { error: 'Not found' }, 'application/json; charset=utf-8', extraHeaders);
    }

    // Authenticate protected routes when enforced
    let principal = { enforced: false, clientId: null, keyId: 'local_demo', role: 'demo', permissions: new Set(Object.values(SCOPES)) };
    if (secConfig.enforced && isProtectedPath(pathname)) {
      const auth = keyRegistry.authenticate(req);
      if (!auth.ok) {
        return send(req, res, auth.status, { error: auth.error }, 'application/json; charset=utf-8', extraHeaders);
      }
      principal = auth.principal;
    }

    // Per-identity + IP rate limiting on API and webhook endpoints
    if (allowedMethods) {
      const clientIp = resolveClientIp(req, secConfig.trustProxy);
      const bucketKey = pathname === '/webhooks/payment'
        ? `wh:${clientIp}`
        : `api:${principal.enforced ? principal.keyId : 'anon'}:${clientIp}`;
      const rl = rateLimiter.check(bucketKey);
      if (rl.limit > 0) {
        extraHeaders['X-RateLimit-Limit'] = String(rl.limit);
        extraHeaders['X-RateLimit-Remaining'] = String(rl.remaining);
        extraHeaders['X-RateLimit-Reset'] = String(Math.ceil(rl.resetAt / 1000));
      }
      if (!rl.allowed) {
        return send(req, res, 429, { error: 'RATE_LIMIT_EXCEEDED' }, 'application/json; charset=utf-8', {
          ...extraHeaders,
          'Retry-After': String(rl.retryAfterSec)
        });
      }
    }

    const requireScope = (...scopes) => {
      if (!secConfig.enforced) return true;
      if (hasAnyPermission(principal, scopes)) return true;
      send(req, res, 403, { error: 'INSUFFICIENT_PERMISSIONS' }, 'application/json; charset=utf-8', extraHeaders);
      return false;
    };

    const enforceClientSagaScope = async (sagaId) => {
      if (!secConfig.enforced || hasAnyPermission(principal, [SCOPES.PAYMENTS_READ_ALL, SCOPES.ADMIN_MANAGE])) {
        return { ok: true };
      }
      const existing = await adapter.load(sagaId);
      if (!existing) {
        send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return { ok: false };
      }
      const own = assertSagaOwnership(existing, principal);
      if (!own.ok) {
        send(req, res, own.status, { error: own.error }, 'application/json; charset=utf-8', extraHeaders);
        return { ok: false };
      }
      return { ok: true, engine: existing };
    };

    const validateScenarioAndFault = (scenarioVal, faultPointVal) => {
      const sc = scenarioVal === undefined ? 'clean' : scenarioVal;
      if (typeof sc !== 'string' || !scenarios[sc]) {
        return { ok: false, status: 400, error: 'INVALID_SCENARIO' };
      }
      const needsDemoPrivilege = (sc !== 'clean') || (faultPointVal !== undefined && faultPointVal !== null);
      if (needsDemoPrivilege && secConfig.enforced) {
        if (!secConfig.allowDemoControls || !hasAnyPermission(principal, [SCOPES.DEMO_RUN])) {
          return { ok: false, status: 403, error: 'FAULT_INJECTION_FORBIDDEN' };
        }
      }
      return { ok: true, scenario: sc };
    };

    if (pathname === '/api/metrics') {
      if (!requireScope(SCOPES.OBSERVABILITY_READ)) return;
      if (telemetry && adapter.operations) {
        try { telemetry.recoveryBacklog = await adapter.operations.getBacklogCount(); } catch {}
      }
      return send(req, res, 200, telemetry ? telemetry.snapshot() : {}, 'application/json; charset=utf-8', extraHeaders);
    }
    if (pathname === '/metrics') {
      if (!requireScope(SCOPES.OBSERVABILITY_READ)) return;
      if (telemetry && adapter.operations) {
        try { telemetry.recoveryBacklog = await adapter.operations.getBacklogCount(); } catch {}
      }
      return send(req, res, 200, telemetry ? telemetry.toPrometheusText() : '', 'text/plain; version=0.0.4; charset=utf-8', extraHeaders);
    }
    if (draining && req.method === 'POST') {
      return send(req, res, 503, { error: 'SERVER_DRAINING' }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (pathname === '/api/scenarios') {
      if (!requireScope(SCOPES.PAYMENTS_READ, SCOPES.PAYMENTS_READ_ALL, SCOPES.DEMO_RUN)) return;
      return send(req, res, 200, Object.values(scenarios), 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/begin') {
      if (!requireScope(SCOPES.PAYMENTS_WRITE)) return;
      const { idempotencyKey, amount, scenario, faultPoint } = await body(req, secConfig.maxBodyBytes);
      const scCheck = validateScenarioAndFault(scenario, faultPoint);
      if (!scCheck.ok) return send(req, res, scCheck.status, { error: scCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      if (idempotencyKey !== undefined && typeof idempotencyKey === 'string' && idempotencyKey.length > 128) {
        return send(req, res, 400, { error: 'IDEMPOTENCY_KEY_TOO_LONG' }, 'application/json; charset=utf-8', extraHeaders);
      }

      const clientScoped = secConfig.enforced && principal.clientId && typeof idempotencyKey === 'string' && idempotencyKey.trim();
      const effectiveKey = clientScoped ? scopeIdempotencyKey(principal.clientId, idempotencyKey) : idempotencyKey;
      const metadata = clientScoped ? { clientId: principal.clientId } : (principal.clientId ? { clientId: principal.clientId } : {});
      const result = adapter.operations
        ? await adapter.begin(effectiveKey, amount, scCheck.scenario, metadata)
        : await adapter.withLock('__begin_' + (effectiveKey || ''), () => adapter.begin(effectiveKey, amount, scCheck.scenario, metadata));
      return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/attempt') {
      if (!requireScope(SCOPES.PAYMENTS_WRITE)) return;
      const { sagaId } = await body(req, secConfig.maxBodyBytes);
      const idCheck = parseBoundedText(sagaId, 'sagaId', 128, true);
      if (!idCheck.ok) return send(req, res, 400, { error: idCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const scoped = await enforceClientSagaScope(sagaId);
      if (!scoped.ok) return;

      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const result = await adapter.operations.executeHttpAttempt(sagaId, claimOwner);
        if (!result) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = scoped.engine || await adapter.load(sagaId);
      if (!engine) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      const result = await adapter.withLock(sagaId, () => engine.attempt());
      return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/reconcile') {
      if (!requireScope(SCOPES.PAYMENTS_RECONCILE)) return;
      const { sagaId } = await body(req, secConfig.maxBodyBytes);
      const idCheck = parseBoundedText(sagaId, 'sagaId', 128, true);
      if (!idCheck.ok) return send(req, res, 400, { error: idCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const scoped = await enforceClientSagaScope(sagaId);
      if (!scoped.ok) return;

      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const result = await adapter.operations.executeHttpReconcile(sagaId, claimOwner);
        if (!result) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = scoped.engine || await adapter.load(sagaId);
      if (!engine) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      await adapter.withLock(sagaId, async () => {
        await engine.reconcileAsync();
      });
      return send(req, res, 200, engine.toResult(), 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/retry') {
      if (!requireScope(SCOPES.PAYMENTS_WRITE)) return;
      const { sagaId } = await body(req, secConfig.maxBodyBytes);
      const idCheck = parseBoundedText(sagaId, 'sagaId', 128, true);
      if (!idCheck.ok) return send(req, res, 400, { error: idCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const scoped = await enforceClientSagaScope(sagaId);
      if (!scoped.ok) return;

      const engine = scoped.engine || await adapter.load(sagaId);
      if (!engine) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      const result = await adapter.withLock(sagaId, () => engine.retry());
      return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/compensate') {
      if (!requireScope(SCOPES.PAYMENTS_REFUND)) return;
      const { sagaId, reason } = await body(req, secConfig.maxBodyBytes);
      const idCheck = parseBoundedText(sagaId, 'sagaId', 128, true);
      if (!idCheck.ok) return send(req, res, 400, { error: idCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const reasonCheck = parseBoundedText(reason, 'reason', 500, false);
      if (!reasonCheck.ok) return send(req, res, 400, { error: reasonCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const scoped = await enforceClientSagaScope(sagaId);
      if (!scoped.ok) return;

      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const result = await adapter.operations.executeHttpCompensate(sagaId, reason || 'manual compensation', claimOwner);
        if (!result) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = scoped.engine || await adapter.load(sagaId);
      if (!engine) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      await adapter.withLock(sagaId, async () => {
        await engine.compensateAsync(reason || 'manual compensation');
      });
      return send(req, res, 200, engine.toResult(), 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/compensate/retry') {
      if (!requireScope(SCOPES.PAYMENTS_REFUND)) return;
      const { sagaId, reason } = await body(req, secConfig.maxBodyBytes);
      const idCheck = parseBoundedText(sagaId, 'sagaId', 128, true);
      if (!idCheck.ok) return send(req, res, 400, { error: idCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const reasonCheck = parseBoundedText(reason, 'reason', 500, false);
      if (!reasonCheck.ok) return send(req, res, 400, { error: reasonCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const scoped = await enforceClientSagaScope(sagaId);
      if (!scoped.ok) return;

      if (!adapter.operations) return send(req, res, 400, { error: 'COMPENSATE_RETRY_REQUIRES_DURABLE_OPERATIONS' }, 'application/json; charset=utf-8', extraHeaders);
      const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
      const result = await adapter.operations.executeHttpCompensate(sagaId, reason || 'manual retry compensation', claimOwner, { retryExisting: true });
      if (!result) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/simulate') {
      if (!secConfig.allowDemoControls || (secConfig.enforced && !hasAnyPermission(principal, [SCOPES.DEMO_RUN]))) {
        return send(req, res, 403, { error: 'DEMO_CONTROLS_DISABLED' }, 'application/json; charset=utf-8', extraHeaders);
      }
      const { amount, scenario } = await body(req, secConfig.maxBodyBytes);
      const engine = new (require('./saga').SagaEngine)({ amount, scenario, rail });
      const result = await engine.run();
      return send(req, res, 200, result, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/benchmark') {
      if (!secConfig.allowDemoControls || (secConfig.enforced && !hasAnyPermission(principal, [SCOPES.DEMO_RUN]))) {
        return send(req, res, 403, { error: 'DEMO_CONTROLS_DISABLED' }, 'application/json; charset=utf-8', extraHeaders);
      }
      const { n, seed } = await body(req, secConfig.maxBodyBytes);
      const boundedN = Math.min(1000, Math.max(1, Number(n) || 100));
      const engine = new (require('./saga').SagaEngine)({ amount: 1000, rail });
      return send(req, res, 200, await engine.benchmark(boundedN, Number(seed) || 42), 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'GET' && pathname === '/api/sagas') {
      if (!requireScope(SCOPES.PAYMENTS_READ, SCOPES.PAYMENTS_READ_ALL)) return;
      const pag = parsePagination(searchParams);
      if (!pag.ok) return send(req, res, 400, { error: pag.error }, 'application/json; charset=utf-8', extraHeaders);

      const ids = await adapter.list();
      const loaded = await Promise.all(ids.map(id => adapter.load(id)));
      let items = loaded.filter(Boolean).map(e => e.toResult());
      if (secConfig.enforced && !hasAnyPermission(principal, [SCOPES.PAYMENTS_READ_ALL, SCOPES.ADMIN_MANAGE])) {
        items = items.filter(s => s.clientId === principal.clientId);
      }
      if (searchParams.has('limit') || searchParams.has('offset')) {
        items = items.slice(pag.offset, pag.offset + pag.limit);
      }
      return send(req, res, 200, items, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/analyze') {
      if (!requireScope(SCOPES.PAYMENTS_WRITE, SCOPES.DEMO_RUN)) return;
      const { instruction, amount, context } = await body(req, secConfig.maxBodyBytes);
      const instCheck = parseBoundedText(instruction, 'instruction', 2000, true);
      if (!instCheck.ok) return send(req, res, 400, { error: instCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const ctxCheck = parseBoundedText(context, 'context', 2000, false);
      if (!ctxCheck.ok) return send(req, res, 400, { error: ctxCheck.error }, 'application/json; charset=utf-8', extraHeaders);

      const numAmount = Number(amount);
      let aiResult;
      try {
        aiResult = await riskAnalyzer.analyze({ instruction, amount: numAmount, context });
      } catch (e) {
        aiResult = null;
      }
      const decision = validateAndEvaluatePolicy(aiResult, { instruction, amount: numAmount });
      return send(req, res, 200, { ai: aiResult, policy: decision }, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/analyze-and-begin') {
      if (!requireScope(SCOPES.PAYMENTS_WRITE)) return;
      const { instruction, amount, context, scenario, faultPoint } = await body(req, secConfig.maxBodyBytes);
      const scCheck = validateScenarioAndFault(scenario, faultPoint);
      if (!scCheck.ok) return send(req, res, scCheck.status, { error: scCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const instCheck = parseBoundedText(instruction, 'instruction', 2000, true);
      if (!instCheck.ok) return send(req, res, 400, { error: instCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      const ctxCheck = parseBoundedText(context, 'context', 2000, false);
      if (!ctxCheck.ok) return send(req, res, 400, { error: ctxCheck.error }, 'application/json; charset=utf-8', extraHeaders);

      const numAmount = Number(amount);
      let aiResult;
      try {
        aiResult = await riskAnalyzer.analyze({ instruction, amount: numAmount, context });
      } catch (e) {
        aiResult = null;
      }
      const decision = validateAndEvaluatePolicy(aiResult, { instruction, amount: numAmount });
      const rawKey = 'ai_' + Date.now().toString(36) + '_' + crypto.randomBytes(4).toString('hex');
      const idempotencyKey = (secConfig.enforced && principal.clientId) ? scopeIdempotencyKey(principal.clientId, rawKey) : rawKey;
      if (decision.decision === 'BLOCK') return send(req, res, 200, { ai: aiResult, policy: decision, saga: null }, 'application/json; charset=utf-8', extraHeaders);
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
      const meta = { riskFlag: decision.riskFlag, review, context: contextData, clientId: principal.clientId || null };
      const result = adapter.operations
        ? await adapter.begin(idempotencyKey, numAmount, scCheck.scenario, meta)
        : await adapter.withLock('__begin_' + idempotencyKey, () => adapter.begin(idempotencyKey, numAmount, scCheck.scenario, meta));
      if (result.duplicate) return send(req, res, 200, { ai: aiResult, policy: decision, saga: result }, 'application/json; charset=utf-8', extraHeaders);
      const engine = await adapter.load(result.sagaId);
      if (decision.decision === 'REVIEW') {
        return send(req, res, 200, { ai: aiResult, policy: decision, saga: engine.toResult() }, 'application/json; charset=utf-8', extraHeaders);
      }
      if (adapter.operations) {
        const claimOwner = `${telemetry.replicaId}:${crypto.randomBytes(6).toString('hex')}`;
        const sagaResult = await adapter.operations.executeHttpAttempt(result.sagaId, claimOwner);
        return send(req, res, 200, { ai: aiResult, policy: decision, saga: sagaResult }, 'application/json; charset=utf-8', extraHeaders);
      }
      const sagaResult = await adapter.withLock(result.sagaId, () => engine.attempt());
      return send(req, res, 200, { ai: aiResult, policy: decision, saga: sagaResult }, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'GET' && pathname === '/api/reviews') {
      if (!requireScope(SCOPES.REVIEWS_DECIDE)) return;
      const pag = parsePagination(searchParams);
      if (!pag.ok) return send(req, res, 400, { error: pag.error }, 'application/json; charset=utf-8', extraHeaders);

      const ids = await adapter.list();
      const loaded = await Promise.all(ids.map(id => adapter.load(id)));
      let reviews = loaded.filter(Boolean).map(e => e.toResult()).filter(saga => saga.review && saga.review.status === 'PENDING');
      if (searchParams.has('limit') || searchParams.has('offset')) {
        reviews = reviews.slice(pag.offset, pag.offset + pag.limit);
      }
      return send(req, res, 200, reviews, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/review') {
      if (!requireScope(SCOPES.REVIEWS_DECIDE)) return;
      const { sagaId, decision: reviewAction } = await body(req, secConfig.maxBodyBytes);
      const idCheck = parseBoundedText(sagaId, 'sagaId', 128, true);
      if (!idCheck.ok) return send(req, res, 400, { error: idCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      if (reviewAction !== 'approve' && reviewAction !== 'deny') return send(req, res, 400, { error: 'decision must be approve or deny' }, 'application/json; charset=utf-8', extraHeaders);
      if (adapter.operations && typeof adapter.operations.resolveReviewTransaction === 'function') {
        const resObj = await adapter.operations.resolveReviewTransaction(sagaId, reviewAction);
        if (!resObj) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
        return send(req, res, 200, resObj, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      if (!engine) return send(req, res, 404, { error: 'Saga not found' }, 'application/json; charset=utf-8', extraHeaders);
      const result = await adapter.withLock(sagaId, () => engine.resolveReviewAsync(reviewAction));
      return send(req, res, 200, { ...result, saga: engine.toResult() }, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/api/evaluate') {
      if (!secConfig.allowDemoControls || (secConfig.enforced && !hasAnyPermission(principal, [SCOPES.DEMO_RUN]))) {
        return send(req, res, 403, { error: 'DEMO_CONTROLS_DISABLED' }, 'application/json; charset=utf-8', extraHeaders);
      }
      const { dataset } = await body(req, secConfig.maxBodyBytes);
      const data = dataset === 'heldout' ? getHeldOutSet() : dataset === 'final' ? getFinalTestSet() : getDevSet();
      const report = await evaluate(riskAnalyzer, data);
      return send(req, res, 200, { accuracy: report.accuracy, macro: report.macro, perClass: report.perClass, highRisk: { precision: report.highRiskPrecision, recall: report.highRiskRecall, fp: report.highRiskFalsePositives, fn: report.highRiskFalseNegatives }, confusion: report.confusion, total: report.total }, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'POST' && pathname === '/webhooks/payment') {
      const raw = await rawBody(req, secConfig.webhookMaxBodyBytes);
      const secret = getWebhookSecrets();
      if (!secret) return send(req, res, 503, { error: 'WEBHOOK_SECRET_NOT_CONFIGURED' }, 'application/json; charset=utf-8', extraHeaders);
      const sigHeader = req.headers['x-webhook-signature'];
      const tsHeader = req.headers['x-webhook-timestamp'];
      const matchedTimestampedSig = tsHeader !== undefined && verifyTimestamped(secret, raw, sigHeader, tsHeader);
      const matchedRawSig = !matchedTimestampedSig && verifyWebhookSignature(secret, raw, sigHeader);
      if (!matchedTimestampedSig && !matchedRawSig) {
        return send(req, res, 401, { error: 'INVALID_WEBHOOK_SIGNATURE' }, 'application/json; charset=utf-8', extraHeaders);
      }
      assertJsonContentType(req);
      let payload;
      try { payload = JSON.parse(raw.toString('utf8')); } catch { return send(req, res, 400, { error: 'INVALID_JSON' }, 'application/json; charset=utf-8', extraHeaders); }
      const effectiveTs = matchedTimestampedSig ? tsHeader : payload?.timestamp;
      if (secConfig.webhookMaxSkewSeconds > 0) {
        if (tsHeader !== undefined && !matchedTimestampedSig && String(payload?.timestamp ?? '').trim() !== String(tsHeader).trim()) {
          return send(req, res, 401, { error: 'WEBHOOK_TIMESTAMP_UNAUTHENTICATED' }, 'application/json; charset=utf-8', extraHeaders);
        }
        if (secConfig.webhookRequireTimestamp || tsHeader !== undefined || payload?.timestamp !== undefined) {
          const tsCheck = verifyTimestamp(effectiveTs, secConfig.webhookMaxSkewSeconds);
          if (!tsCheck.ok) {
            return send(req, res, 401, { error: tsCheck.error }, 'application/json; charset=utf-8', extraHeaders);
          }
        }
      }
      const payloadCheck = validateWebhookPayload(payload);
      if (!payloadCheck.ok) {
        return send(req, res, 400, { error: payloadCheck.error }, 'application/json; charset=utf-8', extraHeaders);
      }

      const payloadHash = crypto.createHash('sha256').update(raw).digest('hex');

      if (adapter.operations) {
        const resObj = await adapter.operations.applyWebhookTransaction({
          eventId: payload.eventId,
          payload,
          payloadHash,
          signature: req.headers['x-webhook-signature']
        });
        if (resObj.conflict) return send(req, res, 409, { error: 'EVENT_PAYLOAD_CONFLICT', eventId: payload.eventId }, 'application/json; charset=utf-8', extraHeaders);
        return send(req, res, 200, { status: 'accepted', ...resObj }, 'application/json; charset=utf-8', extraHeaders);
      }

      const sagaId = await adapter.findSagaByProviderPaymentId(payload.providerPaymentId);
      if (!sagaId) {
        const recorded = await adapter.hasEvent(payload.eventId);
        await adapter.recordEvent({ eventId: payload.eventId, providerPaymentId: payload.providerPaymentId, eventType: payload.type || 'payment', receivedAt: payload.receivedAt, payloadHash, signature: req.headers['x-webhook-signature'] });
        return send(req, res, 200, { status: 'accepted', applied: false, reason: recorded ? 'DUPLICATE_EVENT' : 'UNKNOWN_PAYMENT', eventId: payload.eventId }, 'application/json; charset=utf-8', extraHeaders);
      }
      const engine = await adapter.load(sagaId);
      const result = await adapter.withLock(sagaId, () => engine.applyEventAsync({ ...payload, payloadHash, signature: req.headers['x-webhook-signature'] }));
      return send(req, res, 200, { status: 'accepted', ...result, sagaId }, 'application/json; charset=utf-8', extraHeaders);
    }

    if (req.method === 'GET' && pathname === '/api/events') {
      if (!requireScope(SCOPES.PAYMENTS_READ_ALL, SCOPES.OBSERVABILITY_READ, SCOPES.ADMIN_MANAGE)) return;
      const pag = parsePagination(searchParams);
      if (!pag.ok) return send(req, res, 400, { error: pag.error }, 'application/json; charset=utf-8', extraHeaders);
      let evs = await adapter.listEvents();
      if (searchParams.has('limit') || searchParams.has('offset')) {
        evs = evs.slice(pag.offset, pag.offset + pag.limit);
      }
      return send(req, res, 200, { events: evs }, 'application/json; charset=utf-8', extraHeaders);
    }

    if (pathname.startsWith('/api/')) return send(req, res, 404, { error: 'Not found' }, 'application/json; charset=utf-8', extraHeaders);

    const file = pathname === '/' ? path.join(root, 'index.html') : path.resolve(root, '.' + pathname);
    if (!file.startsWith(root + path.sep) && file !== path.join(root, 'index.html')) {
      return send(req, res, 404, { error: 'not found' }, 'application/json; charset=utf-8', extraHeaders);
    }
    if (!fs.existsSync(file) || fs.statSync(file).isDirectory()) return send(req, res, 404, { error: 'not found' }, 'application/json; charset=utf-8', extraHeaders);
    const ext = path.extname(file);
    send(req, res, 200, fs.readFileSync(file), mime[ext] || 'application/octet-stream', extraHeaders);
  } catch (e) {
    const safeMsg = scrubSensitiveString(e.message);
    if (telemetry) {
      if (mapErrorToStatus(e) >= 500) telemetry.inc('db_errors_total');
      telemetry.log('error', 'http_request_error', { path: req.url, correlationId, error: safeMsg });
    }
    send(req, res, mapErrorToStatus(e), { error: e instanceof SyntaxError ? 'INVALID_JSON' : safeMsg }, 'application/json; charset=utf-8', extraHeaders);
  } finally {
    activeRequests = Math.max(0, activeRequests - 1);
  }
});

server.requestTimeout = Number(process.env.HTTP_REQUEST_TIMEOUT_MS || 15000);
server.headersTimeout = Number(process.env.HTTP_HEADERS_TIMEOUT_MS || 10000);
server.keepAliveTimeout = 5000;

async function start() {
  ensureSecurityInitialized();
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
      if (telemetry) telemetry.log('info', 'server_started', { backend: ctx.backend, port, securityMode: secConfig.mode, demoControls: secConfig.allowDemoControls });
      console.log(`Saga Runtime v3 (${ctx.backend}, security=${secConfig.mode}) running on http://localhost:${port}`);
      resolve();
    });
  });
}

start().catch((err) => {
  console.error('Saga Runtime failed to initialize:', scrubSensitiveString(err.message));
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
