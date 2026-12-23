#!/usr/bin/env node
// Makes a release body fit into a GitHub release, which takes 125,000 characters. A longer one is refused at the
// very end of the release, when the packages are published already.
//
// A body that fits is left as it is. In one that does not, the entries under `## Fixes` are reduced to their
// headlines, with a link to the notes that have all of it; highlights, breaking changes, installation and the change
// list stay. What does not fit even then is cut at the end of a line, and says so.
//
// Usage: node scripts/ci/fit-release-body.mjs <body-file> <url-of-the-full-notes>     rewrites the file
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

/** GitHub's limit, less some room: it counts a line break as it is sent. */
export const LIMIT = 120_000;

export function fit(body, url, limit = LIMIT) {
  if (body.length <= limit) return body;

  const lines = body.split('\n');
  const out = [];
  let fixes = false;
  let fence = false;
  for (const line of lines) {
    if (line.startsWith('```')) fence = !fence;
    const heading = !fence && /^(#{1,3}) (.*)$/.exec(line);
    // The end of the notes ends the fixes as a next section does: <details> opens what the release appends.
    if ((heading && heading[1].length < 3) || (!fence && line.startsWith('<details>'))) {
      if (fixes) out.push('');
      fixes = line.trim() === '## Fixes';
      out.push(line);
      if (fixes) out.push('', `What each of them is about: [the full release notes](${url}).`, '');
    } else if (!fixes) {
      out.push(line);
    } else if (heading) {
      out.push(`- ${heading[2]}`);
    }
  }

  const short = out.join('\n');
  if (short.length <= limit) return short;

  const rest = `\n\n_Cut here: a GitHub release takes no more. The rest: [the full release notes](${url})._\n`;
  const end = short.lastIndexOf('\n', limit - rest.length);
  return short.slice(0, end) + rest;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const [file, url] = process.argv.slice(2);
  if (!file || !url) {
    console.error('usage: fit-release-body.mjs <body-file> <url-of-the-full-notes>');
    process.exit(2);
  }
  const body = readFileSync(file, 'utf8');
  const fitted = fit(body, url);
  if (fitted !== body) {
    writeFileSync(file, fitted);
    console.log(`Reduced the release body from ${body.length} to ${fitted.length} characters.`);
  }
}
