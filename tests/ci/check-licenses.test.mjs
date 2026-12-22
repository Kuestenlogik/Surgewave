import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { check } from '../../scripts/check-licenses.mjs';

const props = '<Project><PropertyGroup><PackageLicenseExpression>Apache-2.0</PackageLicenseExpression></PropertyGroup></Project>';
const project = (body = '') => `<Project Sdk="Microsoft.NET.Sdk">${body}</Project>`;
const bsl = '<PropertyGroup><PackageLicenseExpression>BUSL-1.1</PackageLicenseExpression></PropertyGroup>';

function findings(t, rows, files) {
  const root = mkdtempSync(join(tmpdir(), 'licenses-'));
  t.after(() => rmSync(root, { recursive: true }));
  const all = {
    'Directory.Build.props': props,
    'MODULE_LICENSES.md': '| Project | Class | Licence | Why |\n|---|---|---|---|\n'
      + rows.map(([path, kind, licence]) => `| \`${path}\` | ${kind} | ${licence} | A reason |\n`).join(''),
    ...files,
  };
  for (const [path, text] of Object.entries(all)) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), text);
  }
  return check(root);
}

test('a project with the licence of its row passes', t => {
  assert.deepEqual(findings(t,
    [['src/A/A.csproj', 'client', 'Apache-2.0'], ['src/B/B.csproj', 'product', 'BUSL-1.1']],
    { 'src/A/A.csproj': project(), 'src/B/B.csproj': project(bsl), 'src/B/plugin.json': '{"license":"BUSL-1.1"}' }), []);
});

test('a project without a row and a row without a project are found', t => {
  const errors = findings(t, [['src/Gone/Gone.csproj', 'product', 'Apache-2.0']], { 'src/New/New.csproj': project() });
  assert.equal(errors.length, 2);
  assert.match(errors[0], /^src\/New\/New\.csproj: no row/);
  assert.match(errors[1], /^src\/Gone\/Gone\.csproj: .*does not exist/);
});

test('a project with another licence than its row is found', t => {
  assert.match(findings(t, [['src/A/A.csproj', 'product', 'Apache-2.0']], { 'src/A/A.csproj': project(bsl) }).join(),
    /is under BUSL-1\.1, the table says Apache-2\.0/);
});

test('a client library is not moved away from Apache', t => {
  assert.match(findings(t, [['src/A/A.csproj', 'client', 'BUSL-1.1']], { 'src/A/A.csproj': project(bsl) }).join(),
    /a client is under Apache-2\.0/);
});

test('an open project that references one under another licence is found', t => {
  const reference = '<ItemGroup><ProjectReference Include="..\\B\\B.csproj" /></ItemGroup>';
  assert.match(findings(t,
    [['src/A/A.csproj', 'client', 'Apache-2.0'], ['src/B/B.csproj', 'product', 'BUSL-1.1']],
    { 'src/A/A.csproj': project(reference), 'src/B/B.csproj': project(bsl) }).join(),
    /src\/A\/A\.csproj: .*references src\/B\/B\.csproj/);
});

test('a plugin manifest with another licence is found', t => {
  assert.match(findings(t, [['src/A/A.csproj', 'product', 'Apache-2.0']],
    { 'src/A/A.csproj': project(), 'src/A/plugin.json': '\uFEFF{"license":"MIT"}' }).join(), /its plugin\.json says MIT/);
});
