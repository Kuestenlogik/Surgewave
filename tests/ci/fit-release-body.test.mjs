import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fit, LIMIT } from '../../scripts/ci/fit-release-body.mjs';
import { compose } from '../../scripts/ci/release-body.mjs';

const url = 'https://example.org/notes.md';
const body = [
  '# A title', '', '## Highlights', '', '### One', '', 'Text of one.', '',
  '## Fixes', '', '### Two (#2)', '', 'Text of two. '.repeat(40), '```bash', '# not a heading', '```', '', '### Three', '', 'Text of three.', '',
  '## Breaking changes', '', '### Four', '', 'Text of four.', '',
  '<details>', 'install', '</details>', '', '### Features', '- a commit', '',
].join('\n');

test('a body that fits is left as it is', () => {
  assert.equal(fit(body, url), body);
});

test('the fixes are reduced to their headlines, and everything else stays', () => {
  const short = fit(body, url, body.length - 1);
  assert.match(short, /## Fixes\n\nWhat each of them is about: \[the full release notes\]\(https:\/\/example\.org\/notes\.md\)\.\n\n- Two \(#2\)\n- Three\n\n## Breaking changes/);
  for (const kept of ['Text of one.', 'Text of four.', 'install', '### Features\n- a commit']) assert.ok(short.includes(kept), kept);
  for (const gone of ['Text of two.', '# not a heading', 'Text of three.']) assert.ok(!short.includes(gone), gone);
});

test('the fixes end where the notes end', () => {
  const last = body.replace(/## Breaking changes[^<]*/, '');
  assert.ok(fit(last, url, last.length - 1).includes('install\n</details>\n\n### Features\n- a commit'));
});

test('what does not fit even then is cut at a line, and says so', () => {
  const short = fit(body, url, 250);
  assert.ok(short.length <= 250);
  assert.match(short, /\n\n_Cut here: .*full release notes.*_\n$/);
});

test('the notes in the tree make a body that fits, with room for the change list', () => {
  const notes = compose(readFileSync(new URL('../../docs/release-notes/upcoming.md', import.meta.url), 'utf8'));
  const short = fit(notes, url, LIMIT - 30_000);
  assert.ok(!short.includes('_Cut here:'), `${notes.length} characters, and too many of them outside of the fixes`);
});
