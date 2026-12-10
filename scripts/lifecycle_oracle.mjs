#!/usr/bin/env node
/**
 * W3.4 isolated differential oracle. Only imports pure v0.18.2 helpers.
 * Never starts a Node daemon, opens a TCP port, or reads the real Paseo home.
 * Usage: node scripts/lifecycle_oracle.mjs [--rust-probe /path] [--report /path]
 *        [--server-package /path/to/@getpaseo/server]
 */
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, stat, writeFile, mkdir } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";

const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
// Keep the oracle on this task's disk target, including when the caller has
// inherited a different CARGO_TARGET_DIR from an older parallel-development run.
const cargoTargetDir = "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3d-daemon-lifecycle-supervisor";
const options = new Map();
for (let i = 2; i < process.argv.length; i += 2) {
  const key = process.argv[i];
  if (!["--rust-probe", "--report", "--server-package"].includes(key) || !process.argv[i + 1]) {
    throw new Error("Expected --rust-probe, --report or --server-package followed by a path");
  }
  options.set(key, path.resolve(process.argv[i + 1]));
}
const baseline = options.get("--server-package") ??
  "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server";
const packageInfo = JSON.parse(await readFile(path.join(baseline, "package.json"), "utf8"));
assert.equal(packageInfo.version, "0.18.2", "The frozen oracle requires Node server 0.18.2");
const pid = await import(pathToFileURL(path.join(baseline, "dist/src/server/pid-lock.js")));
const log = await import(pathToFileURL(path.join(baseline, "dist/scripts/supervisor-log-config.js")));

function buildProbe() {
  const result = spawnSync("cargo", ["build", "--offline", "-p", "paseo-daemon", "--example", "lifecycle_oracle", "--message-format=json"], {
    cwd: repo,
    env: { ...process.env, CARGO_INCREMENTAL: "0", CARGO_TARGET_DIR: cargoTargetDir },
    encoding: "utf8", timeout: 120000, maxBuffer: 4 * 1024 * 1024,
  });
  if (result.status !== 0) throw new Error(`Probe build failed: ${result.stderr}`);
  const artifacts = result.stdout.split("\n").filter(Boolean).map(line => JSON.parse(line));
  const artifact = artifacts.find(item => item.reason === "compiler-artifact" && item.target?.name === "lifecycle_oracle" && item.executable);
  assert.ok(artifact, "cargo did not report probe executable");
  return artifact.executable;
}
const executable = options.get("--rust-probe") ?? buildProbe();
const scratch = await mkdtemp(path.join(os.tmpdir(), "rust-paseo-lifecycle-oracle-"));
const probes = new Set();
const results = [];

async function startProbe(home) {
  const child = spawn(executable, ["--home", home], { cwd: repo, stdio: ["pipe", "pipe", "pipe"] });
  probes.add(child);
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
  const exited = new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", (code, signal) => { probes.delete(child); resolve({ code, signal }); });
  });
  const lines = createInterface({ input: child.stdout });
  let timer;
  const output = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error("probe startup timeout")), 10000);
    lines.once("line", line => {
      clearTimeout(timer);
      try { resolve(JSON.parse(line)); } catch (error) { reject(error); }
    });
    child.once("error", reject);
    child.once("exit", code => { clearTimeout(timer); reject(new Error(`probe exited ${code}: ${stderr}`)); });
  }).finally(() => clearTimeout(timer));
  try {
    const value = await output;
    return { child, exited, value };
  } catch (error) {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exited;
    throw error;
  }
}

async function finish(probe, signal) {
  if (signal) probe.child.kill(signal); // Only a child created by this script.
  else probe.child.stdin.end("release\n");
  const result = await probe.exited;
  if (!signal) assert.equal(result.code, 0);
  else assert.equal(result.signal, signal);
}

async function expectProbeRefusal(home) {
  const child = spawn(executable, ["--home", home], { cwd: repo, stdio: ["ignore", "pipe", "pipe"] });
  probes.add(child);
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
  const code = await new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", code => { probes.delete(child); resolve(code); });
  });
  assert.equal(code, 2);
  assert.equal(JSON.parse(stderr.trim()).errorKind, "AlreadyExists");
}

try {
  const home = path.join(scratch, "rust-home");
  const first = await startProbe(home);
  const info = await pid.getPidLockInfo(home);
  for (const key of ["pid", "startedAt", "hostname", "uid", "listen", "bootId"]) {
    assert.deepEqual(info[key], first.value.lock[key]);
  }
  assert.equal((await pid.isLocked(home)).locked, true);
  assert.equal(pid.isPidLockOwnerRunning(info), true);
  assert.ok(Number.isFinite(Date.parse(info.startedAt)));
  assert.equal((await stat(path.join(home, "paseo.pid"))).mode & 0o777, 0o600);
  assert.equal((await stat(home)).mode & 0o777, 0o700);
  results.push({ case: "node_reads_live_rust_lock", passed: true });

  const before = await readFile(path.join(home, "paseo.pid"), "utf8");
  await assert.rejects(pid.acquirePidLock(home, null), error => error.name === "PidLockError");
  assert.equal(await readFile(path.join(home, "paseo.pid"), "utf8"), before);
  await expectProbeRefusal(home);
  results.push({ case: "live_rust_owner_rejects_node_and_rust_contenders", passed: true });

  const rotation = log.resolveSupervisorLogFile(home, {}, {});
  assert.equal(rotation.path, path.join(home, "daemon.log"));
  assert.equal(rotation.rotate.maxSize, "10m");
  assert.equal(first.value.rotation.maxBytes, 10 * 1024 * 1024);
  assert.equal(first.value.rotation.maxFiles, rotation.rotate.maxFiles);
  assert.equal(rotation.rotate.maxFiles, 3);
  results.push({ case: "default_log_path_ten_mib_three_archives", passed: true });

  const record = first.value.logRecord;
  for (const key of ["time", "level", "pid", "hostname", "msg"]) assert.ok(Object.hasOwn(record, key));
  assert.equal(record.time, 1000);
  assert.equal(record.level, 30);
  assert.equal(record.pid, info.pid);
  assert.equal(record.msg, "Daemon started");
  results.push({ case: "pino_json_record_contract", passed: true });

  await finish(first);
  assert.equal(await pid.getPidLockInfo(home), null);
  const gracefulRestart = await startProbe(home);
  assert.equal((await pid.isLocked(home)).locked, true);
  await finish(gracefulRestart);
  results.push({ case: "graceful_release_and_restart", passed: true });

  const crashed = await startProbe(home);
  await finish(crashed, "SIGKILL");
  const stale = await pid.getPidLockInfo(home);
  assert.ok(stale);
  assert.equal(pid.isPidLockOwnerRunning(stale), false);
  const recovered = await startProbe(home);
  assert.notEqual(recovered.value.lock.pid, stale.pid);
  assert.equal((await pid.isLocked(home)).locked, true);
  await finish(recovered);
  results.push({ case: "isolated_process_crash_lock_recovery", passed: true });

  const nodeHome = path.join(scratch, "node-home");
  await pid.acquirePidLock(nodeHome, null);
  const nodeInfo = await pid.getPidLockInfo(nodeHome);
  const nodeBytes = await readFile(path.join(nodeHome, "paseo.pid"), "utf8");
  await expectProbeRefusal(nodeHome);
  assert.equal(await readFile(path.join(nodeHome, "paseo.pid"), "utf8"), nodeBytes);
  await pid.releasePidLock(nodeHome, { ownerPid: process.pid, startedAt: nodeInfo.startedAt });
  results.push({ case: "rust_refuses_live_node_owner_without_start_ticks", passed: true });

  // Both implementations reject an old-boot owner even when that numeric PID is live.
  const oldBoot = { ...nodeInfo, bootId: "isolated-old-boot-fixture" };
  await writeFile(path.join(nodeHome, "paseo.pid"), JSON.stringify(oldBoot), { mode: 0o600 });
  assert.equal(pid.isPidLockOwnerRunning(await pid.getPidLockInfo(nodeHome)), false);
  const reclaimed = await startProbe(nodeHome);
  await finish(reclaimed);
  results.push({ case: "rust_and_node_agree_on_previous_boot", passed: true });

  const report = {
    schemaVersion: 1,
    prd: "docs/prd/rp-3d-daemon-lifecycle-supervisor.md",
    stage: "pre_research",
    baseline: { package: packageInfo.name, version: packageInfo.version },
    checksPassed: results.length,
    results,
    limitations: [
      "Probe uses stdio and an explicit temporary home; daemon/CLI service entry points are not integrated.",
      "SIGKILL recovery covers the isolated PID lock only, not persisted Agent records or orphan cleanup.",
      "Pino field checks are schema assertions; no claim of complete log byte equality or rotation filename equivalence.",
      "No health HTTP route, scheduled storage GC, performance or memory benchmark was exercised."
    ]
  };
  if (options.has("--report")) {
    const destination = options.get("--report");
    // Report contains no dynamic home paths, hostnames, PIDs, boot IDs or credentials.
    await mkdir(path.dirname(destination), { recursive: true });
    await writeFile(destination, `${JSON.stringify(report, null, 2)}\n`);
  }
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
} finally {
  for (const child of probes) child.kill("SIGKILL");
  await rm(scratch, { recursive: true, force: true });
}
