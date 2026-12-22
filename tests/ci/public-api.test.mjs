import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { check, merge, ship } from '../../scripts/public-api.mjs';

function repository(t, files) {
  const root = mkdtempSync(join(tmpdir(), 'public-api-'));
  t.after(() => rmSync(root, { recursive: true }));
  const rows = '| `src/A/A.csproj` | contract | Apache-2.0 | A reason |\n| `src/B/B.csproj` | product | Apache-2.0 | A reason |\n';
  for (const [path, text] of Object.entries({ 'MODULE_LICENSES.md': rows, ...files })) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), text);
  }
  return root;
}

test('the contract projects of this repository declare their surface', () => {
  assert.deepEqual(check(join(import.meta.dirname, '..', '..')), []);
});

test('a contract without the files is found, a product without them is fine', t => {
  const errors = check(repository(t, { 'src/A/PublicAPI.Shipped.txt': '#nullable enable\n' }));
  assert.equal(errors.length, 1);
  assert.match(errors[0], /^src[\\/]A[\\/]PublicAPI\.Unshipped\.txt: missing/);
});

test('shipping adds what is new, takes out what was removed and empties the unshipped file', t => {
  const root = repository(t, {
    'src/A/PublicAPI.Shipped.txt': '#nullable enable\nB\nC\n',
    'src/A/PublicAPI.Unshipped.txt': '#nullable enable\r\n*REMOVED*C\r\nA\r\n',
  });

  assert.deepEqual(ship(root), ['src/A']);
  assert.equal(readFileSync(join(root, 'src/A/PublicAPI.Shipped.txt'), 'utf8'), '#nullable enable\nA\nB\n');
  assert.equal(readFileSync(join(root, 'src/A/PublicAPI.Unshipped.txt'), 'utf8'), '#nullable enable\n');
  assert.deepEqual(ship(root), []);
});

test('removing what was never shipped is refused', () => {
  assert.throws(() => merge(['A'], ['*REMOVED*B']), /not in the shipped surface/);
});
