// Application Security Module (S5):
// - Scoped API-key authentication & RBAC with constant-time SHA-256 verification
// - Dynamic key file/env reload for credential rotation & revocation
// - Deny-by-default enforcement in production/enforced mode; explicit local dev bypass
// - Multi-client ownership isolation & client-scoped idempotency keys
// - Fixed-window bounded in-memory rate limiting with proxy-spoofing protection
// - CORS allowlist, security headers, correlation ID sanitization, & log/error scrubbing

const crypto = require('crypto');
const fs = require('fs');

const SCOPES = Object.freeze({
  PAYMENTS_WRITE: 'payments:write',
  PAYMENTS_READ: 'payments:read',
  PAYMENTS_READ_ALL: 'payments:read_all',
  PAYMENTS_RECONCILE: 'payments:reconcile',
  PAYMENTS_REFUND: 'payments:refund',
  REVIEWS_DECIDE: 'reviews:decide',
  OBSERVABILITY_READ: 'observability:read',
  ADMIN_MANAGE: 'admin:manage',
  DEMO_RUN: 'demo:run'
});

const ROLE_DEFAULT_SCOPES = Object.freeze({
  client: [
    SCOPES.PAYMENTS_WRITE,
    SCOPES.PAYMENTS_READ,
    SCOPES.PAYMENTS_RECONCILE,
    SCOPES.PAYMENTS_REFUND
  ],
  reviewer: [
    SCOPES.REVIEWS_DECIDE,
    SCOPES.PAYMENTS_READ_ALL
  ],
  operator: [
    SCOPES.PAYMENTS_WRITE,
    SCOPES.PAYMENTS_READ,
    SCOPES.PAYMENTS_READ_ALL,
    SCOPES.PAYMENTS_RECONCILE,
    SCOPES.PAYMENTS_REFUND,
    SCOPES.REVIEWS_DECIDE,
    SCOPES.OBSERVABILITY_READ
  ],
  observability: [
    SCOPES.OBSERVABILITY_READ
  ],
  admin: Object.values(SCOPES)
});

function sha256Digest(value) {
  return crypto.createHash('sha256').update(String(value), 'utf8').digest();
}

function timingSafeSecretEqual(a, b) {
  const da = sha256Digest(a);
  const db = sha256Digest(b);
  return crypto.timingSafeEqual(da, db);
}

function scopeIdempotencyKey(clientId, rawKey) {
  return `cid:${encodeURIComponent(String(clientId))}:${encodeURIComponent(String(rawKey))}`;
}

function scrubSensitiveString(str) {
  return String(str || '')
    .replace(/(postgres(?:ql)?:\/\/[^:\s]+:)[^@\s]+(@)/gi, '$1[REDACTED]$2')
    .replace(/(Bearer\s+)[A-Za-z0-9._~+/=-]+/gi, '$1[REDACTED]')
    .replace(/([?&](?:key|api_?key|token|secret)=)[^&\s]+/gi, '$1[REDACTED]');
}

function sanitizeCorrelationId(raw) {
  if (typeof raw === 'string') {
    const trimmed = raw.trim();
    if (/^[A-Za-z0-9._-]{1,64}$/.test(trimmed)) return trimmed;
  }
  return crypto.randomBytes(8).toString('hex');
}

function parseCorsOrigins(raw) {
  if (!raw || typeof raw !== 'string') return new Set();
  return new Set(
    raw
      .split(',')
      .map(s => s.trim())
      .filter(Boolean)
  );
}

function resolveSecurityConfig(env = process.env) {
  const nodeEnv = String(env.NODE_ENV || '').trim().toLowerCase();
  const authModeRaw = String(env.AUTH_MODE || '').trim().toLowerCase();

  if (authModeRaw && authModeRaw !== 'enforced' && authModeRaw !== 'demo') {
    throw new Error(`UNSAFE_CONFIG: invalid AUTH_MODE "${env.AUTH_MODE}" (expected "enforced" or "demo")`);
  }
  if (nodeEnv === 'production' && (env.ALLOW_INSECURE_DEMO === 'true' || authModeRaw === 'demo')) {
    throw new Error('UNSAFE_CONFIG: insecure demo auth mode is forbidden when NODE_ENV=production');
  }

  const hasExplicitKeys = Boolean(env.API_KEYS_JSON || env.API_KEYS_FILE || env.API_KEY);
  const enforced = authModeRaw === 'enforced' || nodeEnv === 'production' || hasExplicitKeys;
  const allowDemoControls = enforced
    ? env.ALLOW_DEMO_CONTROLS === 'true'
    : env.ALLOW_DEMO_CONTROLS !== 'false';

  return {
    nodeEnv,
    enforced,
    mode: enforced ? 'enforced' : 'local_demo',
    allowDemoControls,
    trustProxy: env.TRUST_PROXY === 'true',
    enableHsts: env.ENABLE_HSTS === 'true',
    corsAllowedOrigins: parseCorsOrigins(env.CORS_ALLOWED_ORIGINS || ''),
    rateLimitWindowMs: Math.max(1000, Number(env.RATE_LIMIT_WINDOW_MS || 60000)),
    rateLimitMax: Number.isFinite(Number(env.RATE_LIMIT_MAX))
      ? Math.max(0, Number(env.RATE_LIMIT_MAX))
      : (enforced ? 120 : 10000),
    maxBodyBytes: Math.max(1024, Number(env.HTTP_MAX_BODY_BYTES || 65536)),
    webhookMaxBodyBytes: Math.max(1024, Number(env.WEBHOOK_MAX_BODY_BYTES || 131072)),
    webhookMaxSkewSeconds: Math.max(0, Number(env.WEBHOOK_MAX_SKEW_SECONDS || 0)),
    webhookRequireTimestamp: env.WEBHOOK_REQUIRE_TIMESTAMP === 'true'
  };
}

function normalizeKeyRecord(idFallback, rec) {
  if (!rec || typeof rec !== 'object') return null;
  const secret = rec.key || rec.secret || rec.token;
  const keyHashHex = rec.keyHash || rec.sha256 || null;
  if (!secret && !keyHashHex) return null;

  const role = typeof rec.role === 'string' && rec.role.trim() ? rec.role.trim().toLowerCase() : 'client';
  const rawScopes = Array.isArray(rec.scopes)
    ? rec.scopes
    : Array.isArray(rec.permissions)
      ? rec.permissions
      : (ROLE_DEFAULT_SCOPES[role] || []);

  const digest = keyHashHex
    ? Buffer.from(String(keyHashHex).trim().toLowerCase(), 'hex')
    : sha256Digest(String(secret));
  if (digest.length !== 32) {
    throw new Error(`UNSAFE_CONFIG: API key "${rec.id || idFallback}" has invalid SHA-256 digest length`);
  }

  return {
    id: String(rec.id || idFallback),
    digest,
    clientId: typeof rec.clientId === 'string' && rec.clientId.trim() ? rec.clientId.trim() : null,
    role,
    permissions: new Set(rawScopes.map(s => String(s).trim()).filter(Boolean)),
    revoked: Boolean(rec.revoked),
    expiresAt: rec.expiresAt ? new Date(rec.expiresAt).getTime() : null
  };
}

class KeyRegistry {
  constructor(env = process.env) {
    this._env = env;
    this._filePath = env.API_KEYS_FILE || null;
    this._fileMtimeMs = -1;
    this._records = [];
    this.reload();
  }

  reload() {
    const records = [];
    const jsonSource = this._env.API_KEYS_JSON;
    if (jsonSource && String(jsonSource).trim()) {
      const parsed = JSON.parse(jsonSource);
      if (Array.isArray(parsed)) {
        parsed.forEach((item, idx) => {
          const norm = normalizeKeyRecord(`env_key_${idx + 1}`, item);
          if (norm) records.push(norm);
        });
      } else if (parsed && typeof parsed === 'object') {
        for (const [k, v] of Object.entries(parsed)) {
          const norm = normalizeKeyRecord(k, v);
          if (norm) records.push(norm);
        }
      }
    }

    if (this._filePath && fs.existsSync(this._filePath)) {
      const stat = fs.statSync(this._filePath);
      this._fileMtimeMs = stat.mtimeMs;
      const parsed = JSON.parse(fs.readFileSync(this._filePath, 'utf8'));
      const list = Array.isArray(parsed) ? parsed : Object.entries(parsed || {}).map(([id, v]) => ({ id, ...v }));
      list.forEach((item, idx) => {
        const norm = normalizeKeyRecord(`file_key_${idx + 1}`, item);
        if (norm) records.push(norm);
      });
    }

    if (this._env.API_KEY && String(this._env.API_KEY).trim()) {
      records.push(normalizeKeyRecord('env_primary', {
        id: 'env_primary',
        key: String(this._env.API_KEY).trim(),
        role: 'operator',
        clientId: null
      }));
    }

    this._records = records;
  }

  _refreshFileIfChanged() {
    if (!this._filePath) return;
    try {
      if (!fs.existsSync(this._filePath)) return;
      const stat = fs.statSync(this._filePath);
      if (stat.mtimeMs !== this._fileMtimeMs) {
        this.reload();
      }
    } catch {
      // Fail closed on read error rather than opening access
      this._records = [];
    }
  }

  authenticate(req) {
    this._refreshFileIfChanged();

    const urlStr = String(req.url || '');
    const qIdx = urlStr.indexOf('?');
    if (qIdx >= 0) {
      const qs = new URLSearchParams(urlStr.slice(qIdx + 1));
      if (qs.has('apiKey') || qs.has('api_key') || qs.has('token') || qs.has('key')) {
        return { ok: false, status: 401, error: 'CREDENTIALS_NOT_ALLOWED_IN_QUERY' };
      }
    }

    let provided = null;
    const authHeader = req.headers.authorization;
    if (typeof authHeader === 'string' && authHeader.trim()) {
      const m = /^Bearer\s+(.+)$/i.exec(authHeader.trim());
      if (!m || !m[1].trim()) {
        return { ok: false, status: 401, error: 'MALFORMED_AUTHORIZATION_HEADER' };
      }
      provided = m[1].trim();
    } else if (typeof req.headers['x-api-key'] === 'string' && req.headers['x-api-key'].trim()) {
      provided = req.headers['x-api-key'].trim();
    }

    if (!provided) {
      return { ok: false, status: 401, error: 'AUTHENTICATION_REQUIRED' };
    }

    const candidateDigest = sha256Digest(provided);
    let matched = null;
    for (const rec of this._records) {
      if (crypto.timingSafeEqual(candidateDigest, rec.digest)) {
        matched = rec;
      }
    }

    if (!matched) {
      return { ok: false, status: 401, error: 'INVALID_CREDENTIALS' };
    }
    if (matched.revoked) {
      return { ok: false, status: 401, error: 'CREDENTIALS_REVOKED' };
    }
    if (matched.expiresAt && Number.isFinite(matched.expiresAt) && Date.now() > matched.expiresAt) {
      return { ok: false, status: 401, error: 'CREDENTIALS_EXPIRED' };
    }

    return {
      ok: true,
      principal: {
        enforced: true,
        keyId: matched.id,
        clientId: matched.clientId,
        role: matched.role,
        permissions: matched.permissions
      }
    };
  }
}

function hasAnyPermission(principal, required = []) {
  if (!principal || !principal.enforced) return true;
  if (principal.permissions.has(SCOPES.ADMIN_MANAGE)) return true;
  return required.some(scope => principal.permissions.has(scope));
}

function assertSagaOwnership(sagaSnapshot, principal) {
  if (!principal || !principal.enforced) return { ok: true };
  if (hasAnyPermission(principal, [SCOPES.PAYMENTS_READ_ALL, SCOPES.ADMIN_MANAGE])) {
    return { ok: true };
  }
  const ownerClientId = sagaSnapshot?.clientId || null;
  if (!principal.clientId || !ownerClientId || ownerClientId !== principal.clientId) {
    return { ok: false, status: 403, error: 'FORBIDDEN_CROSS_CLIENT_ACCESS' };
  }
  return { ok: true };
}

function resolveClientIp(req, trustProxy) {
  if (trustProxy) {
    const xRealIp = req.headers['x-real-ip'];
    if (typeof xRealIp === 'string' && xRealIp.trim()) {
      return xRealIp.trim();
    }
    const xff = req.headers['x-forwarded-for'];
    if (typeof xff === 'string' && xff.trim()) {
      const parts = xff.split(',').map(s => s.trim()).filter(Boolean);
      if (parts.length > 0) return parts[parts.length - 1];
    }
  }
  return req.socket?.remoteAddress || 'unknown';
}

class RateLimiter {
  constructor(opts = {}) {
    this.windowMs = Math.max(1000, Number(opts.windowMs || 60000));
    this.maxRequests = Number.isFinite(Number(opts.maxRequests)) ? Math.max(0, Number(opts.maxRequests)) : 120;
    this.maxEntries = Math.max(100, Number(opts.maxEntries || 10000));
    this._buckets = new Map();
  }

  check(bucketKey, now = Date.now()) {
    if (this.maxRequests === 0) {
      return { allowed: true, limit: 0, remaining: 0, resetAt: now + this.windowMs };
    }
    let entry = this._buckets.get(bucketKey);
    if (!entry || now >= entry.resetAt) {
      if (this._buckets.size >= this.maxEntries) {
        for (const [k, v] of this._buckets.entries()) {
          if (now >= v.resetAt) this._buckets.delete(k);
          if (this._buckets.size < this.maxEntries) break;
        }
        if (this._buckets.size >= this.maxEntries) {
          const oldestKey = this._buckets.keys().next().value;
          if (oldestKey !== undefined) this._buckets.delete(oldestKey);
        }
      }
      entry = { count: 0, resetAt: now + this.windowMs };
      this._buckets.set(bucketKey, entry);
    }

    entry.count += 1;
    const remaining = Math.max(0, this.maxRequests - entry.count);
    return {
      allowed: entry.count <= this.maxRequests,
      limit: this.maxRequests,
      remaining,
      resetAt: entry.resetAt,
      retryAfterSec: Math.max(1, Math.ceil((entry.resetAt - now) / 1000))
    };
  }
}

function buildSecurityHeaders(req, secConfig) {
  const isTls = Boolean(
    secConfig.enableHsts ||
    req.socket?.encrypted ||
    (secConfig.trustProxy && String(req.headers['x-forwarded-proto'] || '').toLowerCase() === 'https')
  );
  const headers = {
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
    'Referrer-Policy': 'no-referrer',
    'Permissions-Policy': 'geolocation=(), microphone=(), camera=()',
    'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'"
  };
  if (isTls) {
    headers['Strict-Transport-Security'] = 'max-age=31536000; includeSubDomains';
  }
  return headers;
}

function evaluateCors(req, secConfig) {
  const origin = req.headers.origin;
  if (!origin) return { ok: true, headers: {} };
  const normalized = String(origin).trim();
  const host = req.headers.host;
  const isSameOrigin = host && (normalized === `http://${host}` || normalized === `https://${host}`);
  if (isSameOrigin || secConfig.corsAllowedOrigins.has(normalized)) {
    return {
      ok: true,
      headers: {
        'Access-Control-Allow-Origin': normalized,
        'Vary': 'Origin',
        'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
        'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-API-Key, X-Request-Id, X-Webhook-Signature, X-Webhook-Timestamp'
      }
    };
  }
  return { ok: false, headers: { 'Vary': 'Origin' } };
}

module.exports = {
  SCOPES,
  ROLE_DEFAULT_SCOPES,
  sha256Digest,
  timingSafeSecretEqual,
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
};
