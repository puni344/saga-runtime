// Reproducible PostgreSQL & Distributed Targeted Mutation Harness (S3.6).
// Runs in an isolated temporary directory without modifying the working repo.
// Usage: TEST_DATABASE_URL=postgres://... node scripts/mutate-pg.js

const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFileSync } = require('child_process');

const REPO = path.join(__dirname, '..');
if (!process.env.TEST_DATABASE_URL) {
  console.error('TEST_DATABASE_URL must be set to run PostgreSQL targeted mutation verification.');
  process.exit(1);
}

const WORK = fs.mkdtempSync(path.join(os.tmpdir(), 'saga-pg-mut-'));

function copyDir(src, dst) {
  fs.mkdirSync(dst, { recursive: true });
  for (const entry of fs.readdirSync(src, { withFileTypes: true })) {
    const s = path.join(src, entry.name);
    const d = path.join(dst, entry.name);
    if (entry.isDirectory()) copyDir(s, d);
    else fs.copyFileSync(s, d);
  }
}

for (const dir of ['src', 'tests', 'migrations', 'static']) copyDir(path.join(REPO, dir), path.join(WORK, dir));
fs.copyFileSync(path.join(REPO, 'package.json'), path.join(WORK, 'package.json'));
fs.symlinkSync(path.join(REPO, 'node_modules'), path.join(WORK, 'node_modules'), 'junction');

const MUTATIONS = [
  {
    id: 'PG_M01_VERSION_CAS',
    file: 'src/persistence/postgres-store.js',
    find: 'if (expectedVersion == null || currentVersion !== Number(expectedVersion)) {',
    replace: 'if (false && (expectedVersion == null || currentVersion !== Number(expectedVersion))) {',
    tests: ['tests/store-contract.test.js'],
    desc: 'Bypass optimistic version CAS check in PostgresStore.save()'
  },
  {
    id: 'PG_M02_CONCURRENT_CREATE_CONFLICT',
    file: 'src/persistence/postgres-store.js',
    find: 'ON CONFLICT (idempotency_key) DO NOTHING',
    replace: '/* MUTATED: drop ON CONFLICT (idempotency_key) DO NOTHING */',
    tests: ['tests/postgres-integration.test.js', 'tests/store-contract.test.js', 'tests/s4-reliability-and-gates.test.js'],
    desc: 'Remove ON CONFLICT DO NOTHING on sagas.idempotency_key in PostgresStore.begin()'
  },
  {
    id: 'PG_M03_TX_ROLLBACK',
    file: 'src/persistence/postgres-store.js',
    find: 'try { await client.query(\'ROLLBACK\'); } catch {}',
    replace: '/* MUTATED: omit ROLLBACK in save() */',
    tests: ['tests/postgres-integration.test.js'],
    desc: 'Omit explicit ROLLBACK in PostgresStore.save() error handler'
  },
  {
    id: 'PG_M04_PROVIDER_IDEMPOTENCY',
    file: 'src/rail-durable.js',
    find: 'ON CONFLICT (idempotency_key) DO NOTHING\n           RETURNING *',
    replace: '/* MUTATED: no idempotency conflict handler */\n           RETURNING *',
    tests: ['tests/postgres-integration.test.js', 'tests/postgres-edge-branches.test.js'],
    desc: 'Remove provider_sim.payments ON CONFLICT (idempotency_key) handling'
  },
  {
    id: 'PG_M05_REFUND_DEDUP',
    file: 'src/rail-durable.js',
    find: 'if (p.refunded) {',
    replace: 'if (false && p.refunded) {',
    tests: ['tests/postgres-edge-branches.test.js', 'tests/s3-recovery-and-concurrency.test.js'],
    desc: 'Bypass already-refunded check in PostgresProviderRail.refundPaymentAsync()'
  },
  {
    id: 'PG_M06_EVENT_DEDUP',
    file: 'src/recovery/operations.js',
    find: 'if (dupCheck.duplicate) {',
    replace: 'if (false && dupCheck.duplicate) {',
    tests: ['tests/s3-recovery-and-concurrency.test.js', 'tests/s3-distributed-concurrency.test.js'],
    desc: 'Bypass webhook duplicate/conflict gate in applyWebhookTransaction()'
  },
  {
    id: 'PG_M07_OP_CLAIM_LEASE',
    file: 'src/recovery/operations.js',
    find: 'AND (po.lease_expires_at IS NULL OR po.lease_expires_at <= NOW())',
    replace: '/* MUTATED: allow claiming active non-expired leases */',
    tests: ['tests/s3-recovery-and-concurrency.test.js'],
    desc: 'Ignore lease_expires_at during recovery batch claim'
  },
  {
    id: 'PG_M08_STALE_WORKER_FENCE',
    file: 'src/recovery/operations.js',
    find: 'if (Number(op.fencing_token) !== Number(fencingToken) || op.lease_owner !== leaseOwner) {',
    replace: 'if (false && (Number(op.fencing_token) !== Number(fencingToken) || op.lease_owner !== leaseOwner)) {',
    tests: ['tests/s3-recovery-and-concurrency.test.js'],
    desc: 'Disable fencing_token & lease_owner check in finalizeWithFence()'
  },
  {
    id: 'PG_M09_RECOVERY_ELIGIBILITY_REVIEW',
    file: 'src/recovery/operations.js',
    find: "AND (po.operation_type = 'REFUND' OR COALESCE(s.snapshot->'review'->>'status', 'NONE') NOT IN ('PENDING', 'DENIED'))",
    replace: 'AND TRUE /* MUTATED: include PENDING/DENIED review sagas in recovery */',
    tests: ['tests/s3-recovery-and-concurrency.test.js'],
    desc: 'Drop review PENDING/DENIED exclusion from claimRecoveryBatch SQL filter'
  },
  {
    id: 'PG_M10_HUMAN_REVIEW_ENFORCEMENT',
    file: 'src/recovery/operations.js',
    find: "if (operationType === 'PAYMENT_SUBMIT' && (reviewStatus === 'PENDING' || reviewStatus === 'DENIED')) {",
    replace: 'if (false) {',
    tests: ['tests/s3-recovery-and-concurrency.test.js', 'tests/s3-distributed-concurrency.test.js'],
    desc: 'Bypass human review gate in authorizeAndClaim()'
  },
  {
    id: 'PG_M11_MONETARY_VALIDATION',
    file: 'src/money.js',
    find: "if (fracPart.length > 4) {",
    replace: 'if (false && fracPart.length > 4) {',
    tests: ['tests/s3-audit-regressions.test.js'],
    desc: 'Allow >4 fractional decimal places in parseMoneyScaled()'
  },
  {
    id: 'PG_M12_UNKNOWN_OUTCOME_RECONCILE',
    file: 'src/saga.js',
    find: "if (result.status === 'REFUNDED' && hasDebit && !hasRefund) {",
    replace: "if (false && result.status === 'REFUNDED' && hasDebit && !hasRefund) {",
    tests: ['tests/s3-audit-regressions.test.js'],
    desc: 'Ignore external REFUNDED status during reconciliation of refund_unknown'
  },
  {
    id: 'PG_M13_REVIEW_DURING_FINALIZE',
    file: 'src/recovery/operations.js',
    find: "if (op.operation_type !== 'REFUND' && engine.review && engine.review.status === 'DENIED') {",
    replace: "if (false && op.operation_type !== 'REFUND' && engine.review && engine.review.status === 'DENIED') {",
    tests: ['tests/s3-recovery-and-concurrency.test.js'],
    desc: 'Allow finalization even if review transitioned to DENIED during flight'
  },
  {
    id: 'PG_M14_PROVIDER_TX_INDEPENDENCE',
    file: 'src/rail-durable.js',
    find: "await client.query('COMMIT');\n      } catch (e) {",
    replace: "await client.query('ROLLBACK'); /* MUTATED: roll back provider tx */\n      } catch (e) {",
    tests: ['tests/postgres-integration.test.js'],
    desc: 'Break independent provider transaction durability in submitPaymentAsync()'
  },
  {
    id: 'PG_M15_ORACLE_LEDGER_AMOUNT',
    file: 'src/recovery/oracle.js',
    find: "if (!parsed.ok || (rowAmt.ok && parsed.value !== expectedScaled)) {",
    replace: 'if (false && !parsed.ok && rowAmt.ok && parsed.value !== expectedScaled) {',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Disable ledger DEBIT amount verification in independent oracle'
  },
  {
    id: 'PG_M16_ORACLE_MISSING_PROVIDER',
    file: 'src/recovery/oracle.js',
    find: "if (!provPay || provPay.status !== 'SUCCEEDED') {\n      violations.push('SUCCEEDED_PROVIDER_NOT_SUCCEEDED');",
    replace: "if (false && (!provPay || provPay.status !== 'SUCCEEDED')) {\n      violations.push('SUCCEEDED_PROVIDER_NOT_SUCCEEDED');",
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Disable provider-settled check on SUCCEEDED sagas in oracle'
  },
  {
    id: 'PG_M17_ORACLE_ORPHAN_PAYMENTS',
    file: 'src/recovery/oracle.js',
    find: 'orphanPaymentCount === 0 &&',
    replace: 'true &&',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Ignore orphaned provider_sim.payments rows in verifyGlobalDatabaseInvariants()'
  },
  {
    id: 'PG_M18_RECOVERY_ELIGIBILITY_UNKNOWN',
    file: 'src/recovery/operations.js',
    find: "WHERE po.status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED', 'EXTERNAL_UNKNOWN')",
    replace: "WHERE po.status IN ('AUTHORIZED', 'CLAIMED', 'SUBMITTED')",
    tests: ['tests/s3-recovery-and-concurrency.test.js', 'tests/s31-verification-hardening.test.js'],
    desc: 'Exclude EXTERNAL_UNKNOWN operations from recovery worker eligibility filter'
  },
  {
    id: 'PG_M19_RETRY_EXHAUSTION_ESCALATION',
    file: 'src/recovery/operations.js',
    find: "const effectiveStatus = exhausted ? 'MANUAL_REVIEW' : nextStatus;",
    replace: 'const effectiveStatus = nextStatus;',
    tests: ['tests/s3-recovery-and-concurrency.test.js', 'tests/s31-verification-hardening.test.js'],
    desc: 'Bypass max_attempts -> MANUAL_REVIEW escalation in scheduleRetryOrEscalate()'
  },
  {
    id: 'PG_M20_LEASE_EXPIRATION_CHECK',
    file: 'src/recovery/operations.js',
    find: "new Date(opRow.lease_expires_at).getTime() > Date.now();",
    replace: 'false;',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Disable active lease_expires_at guard in authorizeAndClaim()'
  },
  {
    id: 'PG_M21_STALE_SAGA_FENCE',
    file: 'src/recovery/operations.js',
    find: 'if (Number(sRow.fencing_token) > Number(fencingToken)) {',
    replace: 'if (false && Number(sRow.fencing_token) > Number(fencingToken)) {',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Disable monotonic saga.fencing_token check in finalizeWithFence()'
  },
  {
    id: 'PG_M22_POST_COMMIT_DENIAL_COMPENSATE',
    file: 'src/recovery/operations.js',
    find: "if (!provPay || provPay.status !== 'SUCCEEDED') {\n            await client.query('ROLLBACK');\n            throw reviewGateError('DENIED', 'REVIEW_DENIED_BLOCKS_FINALIZATION');\n          }",
    replace: "await client.query('ROLLBACK'); throw reviewGateError('DENIED', 'REVIEW_DENIED_BLOCKS_FINALIZATION');",
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Strand committed provider charge on post-commit DENIED instead of compensating'
  },
  {
    id: 'PG_M23_LOCK_ORDER_REGRESSION',
    file: 'src/recovery/operations.js',
    find: "const sagaRes = await client.query('SELECT idempotency_key, snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE', [targetSagaId]);\n        if (sagaRes.rows.length === 0) {\n          await client.query('ROLLBACK');\n          throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'Saga missing during finalization');\n        }\n\n        const opRes = await client.query('SELECT * FROM payment_operations WHERE operation_id = $1 FOR UPDATE', [operationId]);",
    replace: "const opRes = await client.query('SELECT * FROM payment_operations WHERE operation_id = $1 FOR UPDATE', [operationId]);\n        const sagaRes = await client.query('SELECT idempotency_key, snapshot, version, fencing_token FROM sagas WHERE saga_id = $1 FOR UPDATE', [targetSagaId]);\n        if (sagaRes.rows.length === 0) {\n          await client.query('ROLLBACK');\n          throw createPersistenceError(PERSISTENCE_ERRORS.CONCURRENT_ACCESS, 'Saga missing during finalization');\n        }",
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Revert canonical lock order (sagas -> payment_operations) back to AB-BA order in finalizeWithFence()'
  },
  {
    id: 'PG_M24_MONEY_BOUND_MAX',
    file: 'src/money.js',
    find: 'if (scaled > BigInt(MAX_AMOUNT_DECIMAL) * SCALE) {',
    replace: 'if (false && scaled > BigInt(MAX_AMOUNT_DECIMAL) * SCALE) {',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Disable upper safe monetary bound check in parseMoneyScaled()'
  },
  {
    id: 'PG_M25_AMBIGUOUS_COMMIT_FLAG',
    file: 'src/recovery/operations.js',
    find: 'mapped.commitAmbiguous = true;',
    replace: 'mapped.commitAmbiguous = false;',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Drop commitAmbiguous error annotation on COMMIT failure in finalizeWithFence()'
  },
  {
    id: 'PG_M26_REVIEW_DENY_IN_FLIGHT_GUARD',
    file: 'src/recovery/operations.js',
    find: 'if (hasActiveSubmitLease || hasExternalCharge || pastAuthorization) {',
    replace: 'if (false && (hasActiveSubmitLease || hasExternalCharge || pastAuthorization)) {',
    tests: ['tests/s31-verification-hardening.test.js'],
    desc: 'Allow /api/review deny even while PAYMENT_SUBMIT holds an active claim or settled charge'
  }
];

function runTestFiles(files) {
  try {
    const out = execFileSync(process.execPath, ['--test', ...files], {
      cwd: WORK,
      env: process.env,
      encoding: 'utf8',
      stdio: 'pipe'
    });
    return { ok: true, out };
  } catch (e) {
    return { ok: false, out: (e.stdout || '') + '\n' + (e.stderr || '') };
  }
}

const onlyArg = process.argv.find(a => a.startsWith('--only='));
const onlySet = onlyArg ? new Set(onlyArg.slice(7).split(',')) : null;
const results = [];
try {
  for (const m of MUTATIONS) {
    if (onlySet && !onlySet.has(m.id)) continue;
    const fullPath = path.join(WORK, m.file);
    const orig = fs.readFileSync(fullPath, 'utf8');
    const norm = orig.replace(/\r\n/g, '\n');
    if (!norm.includes(m.find)) {
      results.push({ id: m.id, file: m.file, desc: m.desc, status: 'INVALID_TARGET', detectedBy: [] });
      continue;
    }
    fs.writeFileSync(fullPath, norm.replace(m.find, m.replace), 'utf8');
    const res = runTestFiles(m.tests);
    fs.writeFileSync(fullPath, orig, 'utf8');

    const fails = res.out
      .split(/\r?\n/)
      .filter(l => l.trim().startsWith('✖') && !l.includes('failing tests'))
      .slice(0, 4)
      .map(l => l.trim());
    results.push({
      id: m.id,
      file: m.file,
      desc: m.desc,
      status: res.ok ? 'SURVIVED' : 'KILLED',
      testsUsed: m.tests,
      detectedBy: fails
    });
  }
} finally {
  fs.rmSync(WORK, { recursive: true, force: true });
}

console.log(JSON.stringify(results, null, 2));
