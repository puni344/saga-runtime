# Saga Runtime S1 — Verification & Invariant Traceability Matrix

## 1. Invariant-to-Test Traceability Matrix

| Invariant | Source Enforcement | Verification Suites |
|---|---|---|
| Unique idempotency keys & conflicting amount rejection | `sagas.idempotency_key UNIQUE`, `SqliteStore.begin()`, `PaymentRailSimulator._findPayment()` | `tests/saga.test.js`, `tests/payment-domain.test.js`, `tests/characterization.test.js`, `tests/store-contract.test.js`, `tests/properties.test.js` |
| Non-empty idempotency key required (`IDEMPOTENCY_KEY_REQUIRED`) | `SqliteStore.begin()` validation | `tests/store-contract.test.js` |
| Valid state transitions only | `SagaEngine._transition()`, `src/verifier.js` (`VALID_TRANSITIONS`) | `tests/saga.test.js`, `tests/verifier.test.js`, `tests/properties.test.js` |
| No duplicate ledger debit | `SagaEngine.commitLedger()` paymentId check | `tests/saga.test.js`, `tests/payment-domain.test.js`, `tests/properties.test.js` |
| No duplicate successful refund | `SagaEngine._runCompensation()` (`compensationCount === 0`), `PaymentRailSimulator.refundPayment()` | `tests/saga.test.js`, `tests/rail-contract.test.js`, `tests/characterization.test.js` |
| No retry while external state unresolved | `SagaEngine.retry()` (`EXTERNAL_STATE_UNRESOLVED`) | `tests/saga.test.js`, `tests/http-coverage.test.js`, `tests/properties.test.js` |
| Stale-version writes rejected (`CONCURRENT_ACCESS`) | `SqliteStore.save()` (`BEGIN IMMEDIATE` + `version` check) | `tests/saga.test.js`, `tests/process-restart.test.js`, `tests/store-contract.test.js` |
| Transaction rollback & fail-loud corruption | `SqliteStore._open()`, `_hydrate()`, `save()`, `delete()` | `tests/security-hardening.test.js`, `tests/characterization.test.js` |
| `delete(sagaId)` removes only target saga's rail row | `SqliteStore.delete()` (`WHERE payment_id = ?`) | `tests/store-contract.test.js`, `tests/properties.test.js` (`regression [D1]`) |
| Duplicate / mismatched / stale webhooks safe | `src/webhook.js` (`verify`), `src/server.js`, `SagaEngine._applyEventFact()` | `tests/webhook.test.js`, `tests/characterization.test.js`, `tests/store-contract.test.js` |
| Crash recovery (`SIGKILL`) & process restart | `SqliteStore.save()`, `_hydrate()`, `SagaEngine.reconcile()` | `tests/process-restart.test.js`, `tests/webhook.test.js`, `tests/properties.test.js` |
| AI hard rules & human review gates (`PENDING` and `DENIED` block money/retry) | `src/ai/policy.js`, `SagaEngine.attempt()`, `SagaEngine.retry()`, `resolveReview()` | `tests/ai.test.js`, `tests/adversarial-benchmark.test.js`, `tests/dashboard-flow.test.js`, `tests/properties.test.js` (`regression [D3]`), `tests/http-coverage.test.js` |
| Timeout retry resilience in `LLMRiskAnalyzer` | `src/ai/risk-analyzer.js` (`err.name = 'AbortError'`) | `tests/characterization.test.js` (mocked `fetch`) |

## 2. Reproducible Commands

```powershell
npm ci
npm test
npm run coverage
```

## 3. Coverage Limitations & Exclusions

- `tests/process-restart.test.js` and `tests/webhook.test.js` intentionally send `SIGKILL` to prove crash recovery; `SIGKILL` terminates Node before exit-time `NODE_V8_COVERAGE` flushing. `tests/http-coverage.test.js` covers all HTTP endpoints using graceful IPC/`SIGTERM` shutdown so `c8` captures `src/server.js` accurately without weakening `SIGKILL` tests.
- `src/ai/evaluate.js` and live `LLMRiskAnalyzer` network execution against real paid APIs remain excluded from CI; `LLMRiskAnalyzer` HTTP paths are covered via mocked `global.fetch` in `tests/characterization.test.js`.
