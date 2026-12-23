// The coverage comment on a pull request: the summary and one row for every assembly.
//
// ReportGenerator's SummaryGithub.md lists every class as well. That grows with the code, and past GitHub's limit for
// a comment the coverage job fails although the coverage is fine. The classes are in the uploaded report.
//
//   node scripts/coverage-comment.mjs <SummaryGithub.md> <comment.md>

import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

/** Characters GitHub takes for the body of a comment. */
export const COMMENT_LIMIT = 65536;

/** Turns ReportGenerator's summary into the comment. */
export function toComment(summary) {
  const lines = summary.split(/\r?\n/);
  const coverage = lines.indexOf('## Coverage');
  if (coverage < 0) throw new Error('The summary has no "## Coverage" section: did ReportGenerator change its form?');

  // An assembly's own row is the bold one: |**Name**|**57.6%**|**53.2%**|. The header of each table is bold as well.
  const assemblies = lines.slice(coverage)
    .map(line => /^\|\*\*(.+?)\*\*\|(?:\*\*(.*?)\*\*)?\|(?:\*\*(.*?)\*\*)?\|$/.exec(line))
    .filter(row => row && row[1] !== 'Name')
    .map(([, name, line = '', branch = '']) => `|${name}|${line}|${branch}|`);
  if (assemblies.length === 0) throw new Error('The summary names no assembly: did ReportGenerator change its form?');

  const comment = [
    ...lines.slice(0, coverage),
    '## Coverage',
    `<details><summary>${assemblies.length} assemblies</summary>`,
    '',
    '|**Name**|**Line**|**Branch**|',
    '|:---|---:|---:|',
    ...assemblies,
    '',
    '</details>',
    '',
    'The coverage of every class is in the `coverage-report` artifact of the run.',
    '',
  ].join('\n');
  if (comment.length > COMMENT_LIMIT) throw new Error(`The comment has ${comment.length} characters, GitHub takes ${COMMENT_LIMIT}.`);
  return comment;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [, , from, to] = process.argv;
  if (!from || !to) {
    console.error('usage: node scripts/coverage-comment.mjs <SummaryGithub.md> <comment.md>');
    process.exit(2);
  }
  writeFileSync(to, toComment(readFileSync(from, 'utf8')));
}
