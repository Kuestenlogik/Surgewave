import test from 'node:test';
import assert from 'node:assert/strict';
import { COMMENT_LIMIT, toComment } from '../../scripts/coverage-comment.mjs';

const table = (assembly, line, branch, classes) => [
  `<details><summary>${assembly} - ${line}</summary>`, '',
  '|**Name**|**Line**|**Branch**|', '|:---|---:|---:|',
  `|**${assembly}**|**${line}**|${branch ? `**${branch}**` : ''}|`,
  ...classes.map(name => `|${assembly}.${name}|100%||`),
  '', '</details>',
].join('\n');

const report = (...tables) => [
  '# Summary', '<details open><summary>Summary</summary>', '', '|||', '|:---|:---|',
  '| **Line coverage:** | 57.6% (87420 of 151557) |', '', '</details>', '', '## Coverage', ...tables, '',
].join('\n');

test('the comment keeps the summary and every assembly, not the classes', () => {
  const comment = toComment(report(
    table('Surgewave.Core', '80.1%', '70.2%', ['Topic', 'Batch<T>']),
    table('Surgewave.Contracts', '100%', '', ['Marker'])));

  assert.match(comment, /\| \*\*Line coverage:\*\* \| 57\.6% \(87420 of 151557\) \|/);
  assert.match(comment, /<summary>2 assemblies<\/summary>/);
  assert.match(comment, /^\|Surgewave\.Core\|80\.1%\|70\.2%\|$/m);
  assert.match(comment, /^\|Surgewave\.Contracts\|100%\|\|$/m);
  assert.doesNotMatch(comment, /Surgewave\.Core\.Topic|Surgewave\.Contracts\.Marker/);
});

test('a report far over the limit of a comment still fits', () => {
  const classes = Array.from({ length: 100 }, (_, i) => `SomeNamespace.SomeClassWithALongName${i}`);
  const large = report(...Array.from({ length: 90 }, (_, i) => table(`Kuestenlogik.Surgewave.Assembly${i}`, '50%', '40%', classes)));

  assert.ok(large.length > 4 * COMMENT_LIMIT);
  assert.ok(toComment(large).length < COMMENT_LIMIT / 4);
});

test('a report in another form is an error, not an empty comment', () => {
  assert.throws(() => toComment('# Summary\n'), /no "## Coverage" section/);
  assert.throws(() => toComment(report('nothing here')), /names no assembly/);
});
