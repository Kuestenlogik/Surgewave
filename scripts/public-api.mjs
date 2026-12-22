#!/usr/bin/env node
// The public API files of the contract projects (#130), see docs/contributing/public-api.md.
//
// Usage: node scripts/public-api.mjs check|ship [<repository root>]
//   check  Fails for a contract project in MODULE_LICENSES.md that has no PublicAPI.Shipped.txt and
//          PublicAPI.Unshipped.txt. What is in them is checked by the compiler.
//   ship   After a release: moves what is in PublicAPI.Unshipped.txt to PublicAPI.Shipped.txt.

import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { readAssignment } from './check-licenses.mjs';

const header = '#nullable enable';
const removed = '*REMOVED*';

// Its public surface is generated from the .proto files, which are the contract.
const generated = new Set(['src/Kuestenlogik.Surgewave.Api.Grpc/Kuestenlogik.Surgewave.Api.Grpc.csproj']);

const contracts = root => readAssignment(readFileSync(join(root, 'MODULE_LICENSES.md'), 'utf8'))
  .filter(row => row.kind === 'contract' && !generated.has(row.project))
  .map(row => dirname(row.project));

const files = directory => ({
  shipped: join(directory, 'PublicAPI.Shipped.txt'),
  unshipped: join(directory, 'PublicAPI.Unshipped.txt'),
});

const linesOf = path => readFileSync(path, 'utf8').split(/\r?\n/).filter(line => line && line !== header);
const textOf = lines => [header, ...lines].join('\n') + '\n';

/** The files that contract projects of the repository at <root> are missing, one line each. */
export function check(root) {
  return contracts(root).flatMap(project => Object.values(files(project)))
    .filter(path => !existsSync(join(root, path)))
    .map(path => `${path}: missing, and the project is a contract in MODULE_LICENSES.md`);
}

/** The shipped surface once the unshipped lines have been released. */
export function merge(shipped, unshipped) {
  const surface = new Set(shipped);
  for (const line of unshipped.filter(line => line.startsWith(removed)))
    if (!surface.delete(line.slice(removed.length)))
      throw new Error(`not in the shipped surface: ${line}`);
  for (const line of unshipped.filter(line => !line.startsWith(removed)))
    surface.add(line);
  return [...surface].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
}

/** Moves the unshipped surface of every contract project to the shipped one; the projects that had any. */
export function ship(root) {
  return contracts(root).filter(project => {
    const { shipped, unshipped } = files(join(root, project));
    const changes = linesOf(unshipped);
    if (changes.length === 0)
      return false;
    writeFileSync(shipped, textOf(merge(linesOf(shipped), changes)));
    writeFileSync(unshipped, textOf([]));
    return true;
  });
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [command, root = join(dirname(fileURLToPath(import.meta.url)), '..')] = process.argv.slice(2);
  const missing = command === 'check' || command === 'ship' ? check(root) : ['Usage: node scripts/public-api.mjs check|ship [<repository root>]'];
  if (missing.length > 0) {
    missing.forEach(line => console.error(line));
    process.exit(1);
  }
  if (command === 'check')
    console.log('Public API: every contract project declares its surface.');
  else
    ship(root).forEach(project => console.log(`shipped ${project}`));
}
