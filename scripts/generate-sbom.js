// Deterministic Software Bill of Materials (SBOM) generator from package-lock.json.
// Writes docs/security/sbom.json without network calls or paid tools.

const fs = require('fs');
const path = require('path');

const ROOT = path.join(__dirname, '..');
const lock = JSON.parse(fs.readFileSync(path.join(ROOT, 'package-lock.json'), 'utf8'));
const pkg = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));

const components = [];
for (const [pkgPath, meta] of Object.entries(lock.packages || {})) {
  if (!pkgPath) continue;
  const name = meta.name || pkgPath.replace(/^node_modules\//, '');
  components.push({
    name,
    version: meta.version || null,
    scope: meta.dev ? 'development' : 'runtime',
    license: meta.license || 'UNKNOWN',
    integrity: meta.integrity || null,
    resolved: meta.resolved || null
  });
}

const sbom = {
  bomFormat: 'CycloneDX-Lite',
  specVersion: '1.0',
  generatedAt: new Date().toISOString(),
  application: {
    name: pkg.name,
    version: pkg.version,
    runtimeDependencies: Object.entries(pkg.dependencies || {}),
    devDependencies: Object.entries(pkg.devDependencies || {})
  },
  counts: {
    totalPackages: components.length,
    runtimePackages: components.filter(c => c.scope === 'runtime').length,
    devPackages: components.filter(c => c.scope === 'development').length
  },
  licenses: components.reduce((acc, c) => {
    acc[c.license] = (acc[c.license] || 0) + 1;
    return acc;
  }, {}),
  components
};

const outPath = path.join(ROOT, 'docs', 'security', 'sbom.json');
fs.mkdirSync(path.dirname(outPath), { recursive: true });
fs.writeFileSync(outPath, JSON.stringify(sbom, null, 2));
console.log(JSON.stringify({ ok: true, outPath: 'docs/security/sbom.json', counts: sbom.counts, licenses: sbom.licenses }, null, 2));
