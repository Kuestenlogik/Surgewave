#!/usr/bin/env node
// Licence guard: MODULE_LICENSES.md names the licence of every project, and the projects carry the one it names.
//
// Usage: node scripts/check-licenses.mjs [<repository root>]
//   Fails for a project without a row, a row without a project, a project or plugin manifest with another licence than
//   its row, an open class (contract, client, sdk, format, example) that is not under Apache-2.0, and an Apache-2.0
//   project that references one under another licence: who takes the first gets the second with it.
//
// Test projects have no rows. They are not shipped and are under the repository's LICENSE.

import { readdirSync, readFileSync, existsSync, statSync } from 'node:fs';
import { dirname, join, posix, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export const openClasses = new Set(['contract', 'client', 'sdk', 'format', 'example']);
const classes = new Set([...openClasses, 'product']);
const roots = ['src', 'samples', 'templates', 'benchmarks'];
const open = 'Apache-2.0';

const toPosix = path => path.replaceAll('\\', '/');

function projectsUnder(root, directory) {
  if (!existsSync(join(root, directory)))
    return [];
  return readdirSync(join(root, directory)).flatMap(name => {
    const path = posix.join(directory, name);
    if (name === 'bin' || name === 'obj' || name === 'tests' || name === 'node_modules')
      return [];
    if (statSync(join(root, path)).isDirectory())
      return projectsUnder(root, path);
    return name.endsWith('.csproj') ? [path] : [];
  });
}

const licenceIn = text => /<PackageLicenseExpression>\s*([^<]+?)\s*<\/PackageLicenseExpression>/.exec(text)?.[1];

/** The rows of the table: project, class, licence and reason. */
export function readAssignment(markdown) {
  return markdown.split(/\r?\n/)
    .map(line => /^\|\s*`([^`]+\.csproj)`\s*\|([^|]*)\|([^|]*)\|([^|]*)\|\s*$/.exec(line))
    .filter(Boolean)
    .map(([, project, kind, licence, reason]) =>
      ({ project, kind: kind.trim(), licence: licence.trim(), reason: reason.trim() }));
}

/** What is wrong with the licences of the repository at <root>, one line each. */
export function check(root) {
  const errors = [];
  const fallback = licenceIn(readFileSync(join(root, 'Directory.Build.props'), 'utf8'));
  if (!fallback)
    return ['Directory.Build.props names no PackageLicenseExpression'];

  const rows = new Map();
  for (const row of readAssignment(readFileSync(join(root, 'MODULE_LICENSES.md'), 'utf8'))) {
    if (rows.has(row.project))
      errors.push(`${row.project}: two rows`);
    rows.set(row.project, row);
    if (!classes.has(row.kind))
      errors.push(`${row.project}: unknown class '${row.kind}'`);
    if (!row.reason)
      errors.push(`${row.project}: no reason`);
    if (openClasses.has(row.kind) && row.licence !== open)
      errors.push(`${row.project}: a ${row.kind} is under ${open}, the table says ${row.licence}`);
  }

  const projects = roots.flatMap(directory => projectsUnder(root, directory));
  for (const project of projects) {
    const row = rows.get(project);
    if (!row) {
      errors.push(`${project}: no row in MODULE_LICENSES.md`);
      continue;
    }

    const text = readFileSync(join(root, project), 'utf8');
    const licence = licenceIn(text) ?? fallback;
    if (licence !== row.licence)
      errors.push(`${project}: is under ${licence}, the table says ${row.licence}`);

    const manifest = join(root, dirname(project), 'plugin.json');
    if (existsSync(manifest)) {
      const declared = JSON.parse(readFileSync(manifest, 'utf8').replace(/^\uFEFF/, '')).license;
      if (declared && declared !== row.licence)
        errors.push(`${project}: its plugin.json says ${declared}, the table says ${row.licence}`);
    }

    if (row.licence !== open)
      continue;
    for (const [, include] of text.matchAll(/<ProjectReference\s+Include="([^"$]+)"/g)) {
      const target = toPosix(relative(root, resolve(root, dirname(project), toPosix(include))));
      const other = rows.get(target);
      if (other && other.licence !== open)
        errors.push(`${project}: is under ${open} and references ${target}, which is under ${other.licence}`);
    }
  }

  for (const project of rows.keys())
    if (!projects.includes(project))
      errors.push(`${project}: has a row in MODULE_LICENSES.md and does not exist`);
  return errors;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const root = resolve(process.argv[2] ?? join(dirname(fileURLToPath(import.meta.url)), '..'));
  const errors = check(root);
  for (const error of errors)
    console.error(error);
  console.log(errors.length ? `Licence guard: ${errors.length} finding(s).` : 'Licence guard: every project carries the licence MODULE_LICENSES.md names.');
  process.exitCode = errors.length ? 1 : 0;
}
