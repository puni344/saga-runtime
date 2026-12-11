const crypto = require('crypto');

const SENSITIVE_KEY_RE = /^(authorization|cookie|set-cookie|x-webhook-signature|x-api-key|api_?key|webhook_?secret|signing_?secret|ai_api_key|secret|password|token|database_url|migration_database_url|connectionstring)$/i;

function redactValue(obj, depth = 0) {
  if (obj == null || depth > 4) return obj;
  if (typeof obj === 'string') {
    return obj
      .replace(/(postgres(?:ql)?:\/\/[^:\s]+:)[^@\s]+(@)/gi, '$1[REDACTED]$2')
      .replace(/(Bearer\s+)[A-Za-z0-9._~+/=-]+/gi, '$1[REDACTED]')
      .replace(/([?&](?:key|api_?key|token|secret)=)[^&\s]+/gi, '$1[REDACTED]');
  }
  if (Array.isArray(obj)) return obj.map(v => redactValue(v, depth + 1));
  if (typeof obj !== 'object') return obj;
  const out = {};
  for (const [k, v] of Object.entries(obj)) {
    if (SENSITIVE_KEY_RE.test(k)) {
      out[k] = '[REDACTED]';
    } else {
      out[k] = redactValue(v, depth + 1);
    }
  }
  return out;
}

class Telemetry {
  constructor(opts = {}) {
    this.replicaId = opts.replicaId || process.env.REPLICA_ID || `replica_${process.pid}_${crypto.randomBytes(2).toString('hex')}`;
    this.silent = opts.silent ?? (process.env.LOG_FORMAT === 'silent' || process.env.NODE_ENV === 'test');
    this.counters = {
      http_requests_total: 0,
      http_errors_total: 0,
      state_transitions_total: 0,
      version_conflicts_total: 0,
      idempotent_replays_total: 0,
      provider_submissions_total: 0,
      provider_deduplications_total: 0,
      reconciliation_outcomes_total: 0,
      recovery_attempts_total: 0,
      db_errors_total: 0,
      stale_lease_rejections_total: 0
    };
    this.byCategory = {
      http_status_bucket: { '2xx': 0, '4xx': 0, '5xx': 0 },
      reconciliation: { succeeded: 0, failed: 0, refunded: 0, unknown: 0 },
      recovery: { completed: 0, rescheduled: 0, manual_review: 0, stale_fence: 0 }
    };
    this.recoveryLatencyMs = { count: 0, sum: 0, max: 0, last: 0 };
    this.recoveryBacklog = 0;
  }

  inc(name, delta = 1) {
    if (Object.prototype.hasOwnProperty.call(this.counters, name)) {
      this.counters[name] += delta;
    }
  }

  recordHttpStatus(statusCode) {
    this.counters.http_requests_total++;
    if (statusCode >= 500) {
      this.counters.http_errors_total++;
      this.byCategory.http_status_bucket['5xx']++;
    } else if (statusCode >= 400) {
      this.counters.http_errors_total++;
      this.byCategory.http_status_bucket['4xx']++;
    } else {
      this.byCategory.http_status_bucket['2xx']++;
    }
  }

  recordRecoveryLatency(ms) {
    const val = Math.max(0, Number(ms) || 0);
    this.recoveryLatencyMs.count++;
    this.recoveryLatencyMs.sum += val;
    this.recoveryLatencyMs.last = val;
    if (val > this.recoveryLatencyMs.max) this.recoveryLatencyMs.max = val;
  }

  log(level, event, fields = {}) {
    if (this.silent) return;
    const entry = redactValue({
      ts: new Date().toISOString(),
      level,
      replicaId: this.replicaId,
      event,
      ...fields
    });
    const line = JSON.stringify(entry);
    if (level === 'error') console.error(line);
    else console.log(line);
  }

  snapshot() {
    return {
      replicaId: this.replicaId,
      counters: { ...this.counters },
      categories: {
        http_status_bucket: { ...this.byCategory.http_status_bucket },
        reconciliation: { ...this.byCategory.reconciliation },
        recovery: { ...this.byCategory.recovery }
      },
      recoveryLatencyMs: { ...this.recoveryLatencyMs },
      recoveryBacklog: this.recoveryBacklog
    };
  }

  toPrometheusText() {
    const lines = [];
    for (const [k, v] of Object.entries(this.counters)) {
      lines.push(`# TYPE saga_${k} counter`);
      lines.push(`saga_${k}{replica="${this.replicaId}"} ${v}`);
    }
    lines.push('# TYPE saga_recovery_backlog gauge');
    lines.push(`saga_recovery_backlog{replica="${this.replicaId}"} ${this.recoveryBacklog}`);
    lines.push('# TYPE saga_recovery_latency_ms_sum counter');
    lines.push(`saga_recovery_latency_ms_sum{replica="${this.replicaId}"} ${this.recoveryLatencyMs.sum}`);
    lines.push('# TYPE saga_recovery_latency_ms_count counter');
    lines.push(`saga_recovery_latency_ms_count{replica="${this.replicaId}"} ${this.recoveryLatencyMs.count}`);
    lines.push('# TYPE saga_recovery_latency_ms_max gauge');
    lines.push(`saga_recovery_latency_ms_max{replica="${this.replicaId}"} ${this.recoveryLatencyMs.max}`);
    return lines.join('\n') + '\n';
  }
}

module.exports = { Telemetry, redactValue };
