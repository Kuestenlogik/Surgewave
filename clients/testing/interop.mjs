#!/usr/bin/env node
// Has the clients of all languages write to one topic and read it as members of one group:
//
//   node clients/testing/with-brokers.mjs -- node clients/testing/interop.mjs
//
// It uses the examples of the clients, which have to be there built:
//
//   python on the path (or PYTHON) with clients/python installed
//   clients/go$   go build -o ../../artifacts/clients/pipe-go ./examples/pipe
//   clients/rust$ cargo build --example pipe

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const clients = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const pipes = {
  python: [process.env.PYTHON ?? "python3", join(clients, "python/examples/pipe.py")],
  go: [join(clients, "../artifacts/clients/pipe-go")],
  rust: [join(clients, "rust/target/debug/examples/pipe")],
};
const topic = `interop-${Date.now()}`;
const keys = Array.from({ length: 100 }, (_, i) => `key ${i}`);
const TIMEOUT_MS = 90_000;

function start(language, ...args) {
  const [program, ...before] = pipes[language];
  const child = spawn(program, [...before, ...args], { stdio: ["pipe", "pipe", "inherit"] });
  const ended = new Promise((done, failed) => {
    child.once("error", failed);
    child.once("close", (code, signal) => done({ code, signal }));
  });
  return { child, ended, lines: createInterface({ input: child.stdout }) };
}

/** Writes a record for every key and returns the partition each went to. */
async function produce(language, round) {
  const { child, ended, lines } = start(language, "produce", topic);
  const written = [];
  lines.on("line", (line) => written.push(Number(line.split(" ")[0])));
  child.stdin.end(keys.map((key) => `${key}\t${language} ${round}\n`).join(""));
  assert.deepEqual(await ended, { code: 0, signal: null }, `${language} produce`);
  assert.equal(written.length, keys.length, `${language} wrote ${written.length} records`);
  return written;
}

const languages = Object.keys(pipes);
const expected = new Set();
const seen = new Set();
const readBy = Object.fromEntries(languages.map((language) => [language, 0]));

async function round(number) {
  const partitions = [];
  for (const language of languages) {
    partitions.push(await produce(language, number));
    for (const key of keys) expected.add(`${key}\t${language} ${number}`);
  }
  assert.deepEqual(partitions[1], partitions[0], `${languages[1]} chooses other partitions than ${languages[0]}`);
  assert.deepEqual(partitions[2], partitions[0], `${languages[2]} chooses other partitions than ${languages[0]}`);
  assert.equal(new Set(partitions[0]).size, languages.length, "a partition for each member");
}

await round(0);
const consumers = languages.map((language) => {
  const consumer = start(language, "consume", topic, `${topic}-group`);
  consumer.lines.on("line", (line) => {
    readBy[language] += 1;
    seen.add(line.split("\t").slice(2).join("\t"));
  });
  return consumer;
});
try {
  // Once all have joined, each has a partition and reads some of every round.
  const until = Date.now() + TIMEOUT_MS;
  for (let number = 1; Object.values(readBy).includes(0) || seen.size < expected.size; number++) {
    assert.ok(Date.now() < until, `${seen.size} of ${expected.size} records are read, ${JSON.stringify(readBy)}`);
    if (Object.values(readBy).includes(0)) await round(number);
    await new Promise((done) => setTimeout(done, 500));
  }
  assert.deepEqual([...seen].sort(), [...expected].sort());
  console.log(`${expected.size} records of ${languages.join(", ")} are read by one group: ${JSON.stringify(readBy)}`);
} finally {
  for (const { child } of consumers) child.kill("SIGTERM");
  await Promise.all(consumers.map(({ ended }) => ended));
}
