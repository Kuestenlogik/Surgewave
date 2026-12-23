#!/usr/bin/env node
// Starts the brokers the client tests need, runs a command, and stops them again:
//
//   node clients/testing/with-brokers.mjs [--broker <surgewave-broker.dll>] -- <command> [argument…]
//
// The command finds them in its environment:
//
//   SURGEWAVE_BOOTSTRAP   one broker that creates topics on demand
//   SURGEWAVE_CLUSTER     three brokers of a cluster, which do not
//   SURGEWAVE_TLS         one broker with TLS
//   SURGEWAVE_TLS_CA      the certificate it is to be trusted by, a PEM
//
// Everything is on 127.0.0.1, on ports that were free, with data in a temporary directory that is deleted.

import { spawn, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const READY = "Surgewave broker ready to accept connections";
const START_TIMEOUT_MS = 120_000;
const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");

const separator = process.argv.indexOf("--");
const options = process.argv.slice(2, separator < 0 ? undefined : separator);
const command = separator < 0 ? [] : process.argv.slice(separator + 1);
if (command.length === 0) {
  console.error("usage: with-brokers.mjs [--broker <dll>] -- <command> [argument…]");
  process.exit(2);
}
const named = options.indexOf("--broker");
const dll = resolve(named >= 0
  ? options[named + 1]
  : join(root, "artifacts/bin/Kuestenlogik.Surgewave.Broker.App/Release/surgewave-broker.dll"));
if (!existsSync(dll)) {
  console.error(`There is no broker at ${dll}. Build it with: dotnet build -c Release src/Kuestenlogik.Surgewave.Broker.App`);
  process.exit(2);
}

const data = mkdtempSync(join(tmpdir(), "surgewave-clients-"));
const brokers = [];

// All are held open until each has its own.
async function freePorts(count) {
  const servers = await Promise.all(Array.from({ length: count }, () => new Promise((done, failed) => {
    const server = createServer();
    server.once("error", failed);
    server.listen(0, "127.0.0.1", () => done(server));
  })));
  const ports = servers.map((server) => server.address().port);
  await Promise.all(servers.map((server) => new Promise((done) => server.close(done))));
  return ports;
}

function startBroker(name, [port, grpc, http3, replication], settings) {
  const directory = join(data, name);
  mkdirSync(directory);
  const child = spawn("dotnet", [
    dll,
    "--Surgewave:Host=127.0.0.1",
    `--Surgewave:Port=${port}`,
    `--Surgewave:GrpcPort=${grpc}`,
    `--Surgewave:ReplicationPort=${replication}`,
    "--Surgewave:ReplicationBindAddress=127.0.0.1",
    `--Kestrel:Endpoints:Grpc:Url=http://127.0.0.1:${grpc}`,
    `--Kestrel:Endpoints:GrpcHttp3:Url=http://127.0.0.1:${http3}`,
    `--Surgewave:DataDirectory=${directory}`,
    `--Surgewave:LogDirectory=${join(directory, "logs")}`,
    "--Surgewave:Connect:Enabled=false",
    ...settings,
  ], {
    cwd: dirname(dll),
    env: { ...process.env, NO_COLOR: "1", DOTNET_ENVIRONMENT: "Production" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const broker = { name, child, log: "" };
  brokers.push(broker);
  broker.ready = new Promise((done, failed) => {
    const timer = setTimeout(() => failed(new Error(`${name} is not ready after ${START_TIMEOUT_MS / 1000} s`)), START_TIMEOUT_MS);
    const read = (text) => {
      broker.log += text;
      if (broker.log.includes(READY)) {
        clearTimeout(timer);
        done();
      }
    };
    child.stdout.setEncoding("utf8").on("data", read);
    child.stderr.setEncoding("utf8").on("data", read);
    child.once("error", failed);
    child.once("exit", (code) => failed(new Error(`${name} ended with code ${code} before it was ready`)));
  });
  return broker.ready;
}

async function stopBrokers() {
  await Promise.all(brokers.map(({ child }) => new Promise((done) => {
    if (child.exitCode !== null || child.signalCode !== null || child.pid === undefined) return done();
    const timer = setTimeout(() => child.kill("SIGKILL"), 15_000);
    child.once("exit", () => {
      clearTimeout(timer);
      done();
    });
    child.kill("SIGTERM");
  })));
  rmSync(data, { recursive: true, force: true });
}

function makeCertificate() {
  const [certificate, key] = [join(data, "tls.crt"), join(data, "tls.key")];
  const made = spawnSync("openssl", [
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost",
    "-addext", "basicConstraints=critical,CA:FALSE", // a client may refuse one that is of an authority
    "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost", "-keyout", key, "-out", certificate,
  ], { encoding: "utf8" });
  if (made.status !== 0) throw new Error(`openssl made no certificate: ${made.stderr ?? made.error}`);
  return { certificate, key };
}

let exitCode = 1;
try {
  const { certificate, key } = makeCertificate();
  const ports = await freePorts(20);
  const [one, tls, ...cluster] = Array.from({ length: 5 }, (_, i) => ports.slice(i * 4, i * 4 + 4));
  const nodes = cluster.map((p, i) => `${i + 1}:127.0.0.1:${p[0]}:${p[3]}`).join(",");
  const voters = cluster.map((p, i) => `${i + 1}@127.0.0.1:${p[3]}`).join(",");

  await Promise.all([
    startBroker("one", one, ["--Surgewave:AutoCreateTopics=true", "--Surgewave:DefaultNumPartitions=3"]),
    startBroker("tls", tls, [
      "--Surgewave:Security:TlsEnabled=true",
      `--Surgewave:Security:CertificatePath=${certificate}`,
      `--Surgewave:Security:CertificateKeyPath=${key}`,
    ]),
    ...cluster.map((p, i) => startBroker(`cluster-${i + 1}`, p, [
      `--Surgewave:BrokerId=${i + 1}`,
      `--Surgewave:ClusterNodes=${nodes}`,
      `--Surgewave:ControllerQuorumVoters=${voters}`,
      "--Surgewave:AutoCreateTopics=false",
    ])),
  ]);

  const child = spawn(command[0], command.slice(1), {
    stdio: "inherit",
    env: {
      ...process.env,
      SURGEWAVE_BOOTSTRAP: `127.0.0.1:${one[0]}`,
      SURGEWAVE_CLUSTER: cluster.map((p) => `127.0.0.1:${p[0]}`).join(","),
      SURGEWAVE_TLS: `127.0.0.1:${tls[0]}`,
      SURGEWAVE_TLS_CA: certificate,
    },
  });
  for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => child.kill(signal));
  exitCode = await new Promise((done, failed) => {
    child.once("error", failed);
    child.once("exit", (code) => done(code ?? 1));
  });
} catch (error) {
  console.error(error.message);
} finally {
  if (exitCode !== 0) {
    for (const { name, log } of brokers) {
      console.error(`--- the end of what broker ${name} said ---\n${log.split("\n").slice(-40).join("\n")}`);
    }
  }
  await stopBrokers();
}
process.exit(exitCode);
