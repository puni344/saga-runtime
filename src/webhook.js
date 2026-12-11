// Webhook signature helper: HMAC-SHA256 over the exact raw request body.
// Supports secret rotation (comma-separated WEBHOOK_SECRETS / arrays) and
// optional timestamp skew validation before payload processing.
const crypto = require('crypto');
const { parseMoneyScaled } = require('./money');

const ALLOWED_EVENT_TYPES = new Set([
  'payment',
  'payment.succeeded',
  'payment.failed',
  'refund',
  'refund.succeeded',
  'refund.failed'
]);

function normalizeSecrets(secretOrList) {
  if (Array.isArray(secretOrList)) {
    return secretOrList.map(s => String(s || '').trim()).filter(Boolean);
  }
  if (typeof secretOrList === 'string') {
    return secretOrList.split(',').map(s => s.trim()).filter(Boolean);
  }
  return [];
}

function sign(secret, rawBody) {
  const active = normalizeSecrets(secret)[0] || String(secret || '');
  return crypto.createHmac('sha256', active).update(rawBody).digest('hex');
}

function _timestampedPayload(timestamp, rawBody) {
  const prefix = Buffer.from(`${String(timestamp).trim()}.`, 'utf8');
  const bodyBuf = Buffer.isBuffer(rawBody) ? rawBody : Buffer.from(String(rawBody || ''), 'utf8');
  return Buffer.concat([prefix, bodyBuf]);
}

function signTimestamped(secret, timestamp, rawBody) {
  return sign(secret, _timestampedPayload(timestamp, rawBody));
}

function verifyTimestamped(secretOrList, rawBody, signature, timestamp) {
  if (timestamp === undefined || timestamp === null || String(timestamp).trim() === '') {
    return false;
  }
  return verify(secretOrList, _timestampedPayload(timestamp, rawBody), signature);
}

function verify(secretOrList, rawBody, signature) {
  const secrets = normalizeSecrets(secretOrList);
  if (secrets.length === 0 || typeof signature !== 'string' || !signature.trim()) return false;
  const trimmed = signature.trim().toLowerCase();
  if (!/^[a-f0-9]{64}$/.test(trimmed)) return false;
  const provided = Buffer.from(trimmed, 'hex');
  for (const secret of secrets) {
    const expectedHex = crypto.createHmac('sha256', secret).update(rawBody).digest('hex');
    const expected = Buffer.from(expectedHex, 'hex');
    if (expected.length === provided.length && crypto.timingSafeEqual(expected, provided)) {
      return true;
    }
  }
  return false;
}

function verifyTimestamp(rawTimestamp, maxSkewSeconds = 0, nowMs = Date.now()) {
  if (!maxSkewSeconds || maxSkewSeconds <= 0) return { ok: true };
  if (rawTimestamp === undefined || rawTimestamp === null || String(rawTimestamp).trim() === '') {
    return { ok: false, error: 'WEBHOOK_TIMESTAMP_REQUIRED' };
  }
  const s = String(rawTimestamp).trim();
  const parsedMs = /^\d+(\.\d+)?$/.test(s) ? Number(s) * 1000 : Date.parse(s);
  if (!Number.isFinite(parsedMs)) {
    return { ok: false, error: 'INVALID_WEBHOOK_TIMESTAMP' };
  }
  if (Math.abs(nowMs - parsedMs) > maxSkewSeconds * 1000) {
    return { ok: false, error: 'WEBHOOK_TIMESTAMP_EXPIRED' };
  }
  return { ok: true };
}

function validateWebhookPayload(payload) {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    return { ok: false, error: 'INVALID_WEBHOOK_PAYLOAD' };
  }
  if (
    typeof payload.eventId !== 'string' || !payload.eventId.trim() || payload.eventId.length > 128 ||
    typeof payload.providerPaymentId !== 'string' || !payload.providerPaymentId.trim() || payload.providerPaymentId.length > 128 ||
    typeof payload.status !== 'string' || !payload.status.trim() || payload.status.length > 64
  ) {
    return { ok: false, error: 'EVENT_MISSING_FIELDS' };
  }
  if (payload.type !== undefined) {
    if (typeof payload.type !== 'string' || !ALLOWED_EVENT_TYPES.has(payload.type)) {
      return { ok: false, error: 'UNSUPPORTED_WEBHOOK_EVENT_TYPE' };
    }
  }
  if (payload.amount !== undefined && payload.amount !== null) {
    try {
      parseMoneyScaled(payload.amount);
    } catch {
      return { ok: false, error: 'INVALID_WEBHOOK_AMOUNT' };
    }
  }
  return { ok: true };
}

module.exports = {
  ALLOWED_EVENT_TYPES,
  normalizeSecrets,
  sign,
  signTimestamped,
  verify,
  verifyTimestamped,
  verifyTimestamp,
  validateWebhookPayload
};
