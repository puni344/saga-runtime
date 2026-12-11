# Saga Runtime — Supply Chain & Security Audit

## 1. Dependency Inventory & Lockfile Reproducibility
- Runtime direct dependency (`package.json`, exact pinned lockfile, reproducible `npm ci --omit=dev`):
  - `pg@8.23.1` (MIT) — official PostgreSQL client (`pg` + transitive runtime packages = **14 runtime packages** total)
- Development dependencies:
  - `c8@12.0.0` (ISC) — V8 code coverage CLI
  - `fast-check@4.11.0` (MIT) — seeded property-based fuzzing
  - Total lockfile footprint: **71 packages** (`14` runtime, `57` development)
- Licenses (`npm run verify:sbom`): `48` MIT, `15` ISC, `5` BlueOak-1.0.0, `3` BSD-3-Clause.

## 2. Software Bill of Materials (SBOM)
Deterministic CycloneDX-Lite SBOM generated from `package-lock.json` via `npm run verify:sbom`:
- Output artifact: [`sbom.json`](sbom.json)

## 3. Audit Results & Risk Analysis
- **Production dependencies (`npm audit --omit=dev --audit-level=high`):** **`found 0 vulnerabilities`**. Zero runtime advisories shipped inside the Docker runtime image (`npm ci --omit=dev`).
- **Full dependency tree (`npm audit --audit-level=high`):** **4 moderate severity vulnerabilities** inside development-only coverage transitive dependencies (`c8@12.0.0 -> test-exclude -> glob <=14.0.5 / minimatch 7.0.0 - 11.0.7` ReDoS and brace-expansion advisories).
  - **Assessment & Mitigation Decision:** Because `c8` is strictly a local/CI dev coverage runner (`npm ci --omit=dev` omits it completely from Docker production images) and resolving it via `npm audit fix --force` downgrades `c8` to breaking `10.1.3`, we keep `c8@12.0.0` pinned for S5/CI stability, pass zero untrusted input to `c8` CLI globs, and exclude all `devDependencies` from production containers.
- **Explicit non-claim:** Clean audit status reflects known published advisories at measurement time only; it never guarantees immunity against undiscovered defects or future CVEs.

## 4. Container & CI Release Posture
- **Base images:** `node:24.19.0-alpine` (`USER node`, `read_only: true`, `noexec,nosuid` `/tmp`, `cap_drop: ALL`, `no-new-privileges`, bounded `pids_limit: 128`, `mem_limit: 256m`), `postgres:16.16-alpine`, `nginx:1.27-alpine`.
- **PostgreSQL roles:** Separate `saga` migrator container (`pg-migrate`) vs DML-only `saga_app` role (`PG_AUTO_MIGRATE=false`) with zero DDL/`DELETE` privileges.
- **GitHub Actions CI (`.github/workflows/ci.yml`):** Least-privilege `permissions: contents: read`, `npm ci`, SQLite & security suites, mandatory PostgreSQL 16 distributed/coverage/mutation suites, production `npm audit`, SBOM generation, and Docker build verification. Hosted CI execution remains **pending** until authorized push.
