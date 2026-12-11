// Exact fixed-point monetary representation helpers.
// Existing API contracts exchange monetary amounts as decimal Numbers with up
// to 4 fractional digits (e.g. 1500, 19.99). Internally, values are validated
// and scaled by 10,000 into BigInt integer sub-units so sums, subtractions, and
// equality checks never suffer IEEE-754 floating-point drift.

const SCALE = 10000n;
const MAX_AMOUNT_DECIMAL = 900000000000; // 9e11 * 10^4 <= Number.MAX_SAFE_INTEGER

function parseMoneyScaled(raw) {
  if (raw === null || raw === undefined || raw === '') {
    throw new Error('Amount must be positive');
  }
  if (typeof raw === 'boolean' || typeof raw === 'object') {
    throw new Error('Amount must be positive');
  }
  const str = typeof raw === 'number' ? (Number.isFinite(raw) ? String(raw) : 'NaN') : String(raw).trim();
  if (!/^\d+(\.\d+)?$/.test(str)) {
    // Reject NaN, Infinity, negative numbers, scientific notation above bounds, non-numeric text
    const num = Number(raw);
    if (!Number.isFinite(num) || num <= 0) {
      throw new Error('Amount must be positive');
    }
    throw new Error(`INVALID_MONEY_FORMAT: "${str}" cannot be represented safely as fixed decimal`);
  }
  const [intPart, fracPart = ''] = str.split('.');
  if (fracPart.length > 4) {
    throw new Error('INVALID_MONEY_PRECISION: monetary amount supports at most 4 decimal places');
  }
  const paddedFrac = fracPart.padEnd(4, '0');
  const scaled = BigInt(intPart) * SCALE + BigInt(paddedFrac);
  if (scaled <= 0n) {
    throw new Error('Amount must be positive');
  }
  if (scaled > BigInt(MAX_AMOUNT_DECIMAL) * SCALE) {
    throw new Error('AMOUNT_OUT_OF_RANGE: amount exceeds maximum supported safe monetary value');
  }
  return scaled;
}

function scaledToNumber(scaled) {
  const neg = scaled < 0n;
  const abs = neg ? -scaled : scaled;
  const whole = abs / SCALE;
  const frac = abs % SCALE;
  const num = frac === 0n ? Number(whole) : Number(`${whole}.${String(frac).padStart(4, '0')}`);
  return neg ? -num : num;
}

function scaledToPgString(scaled) {
  const neg = scaled < 0n;
  const abs = neg ? -scaled : scaled;
  const whole = abs / SCALE;
  const frac = String(abs % SCALE).padStart(4, '0');
  return `${neg ? '-' : ''}${whole}.${frac}`;
}

function normalizeAmount(raw) {
  return scaledToNumber(parseMoneyScaled(raw));
}

function moneyEquals(a, b) {
  try {
    return parseMoneyScaled(a) === parseMoneyScaled(b);
  } catch {
    return false;
  }
}

function addMoney(a, b) {
  const sa = a === 0 || a === '0' ? 0n : parseMoneyScaled(a);
  const sb = b === 0 || b === '0' ? 0n : parseMoneyScaled(b);
  return scaledToNumber(sa + sb);
}

function subMoney(a, b) {
  const sa = a === 0 || a === '0' ? 0n : parseMoneyScaled(a);
  const sb = b === 0 || b === '0' ? 0n : parseMoneyScaled(b);
  return scaledToNumber(sa - sb);
}

module.exports = {
  SCALE,
  MAX_AMOUNT_DECIMAL,
  parseMoneyScaled,
  scaledToNumber,
  scaledToPgString,
  normalizeAmount,
  moneyEquals,
  addMoney,
  subMoney
};
