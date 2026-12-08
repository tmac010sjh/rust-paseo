#!/usr/bin/env node
// Read-only v0.18.2 schema + unified-patch oracle against isolated real WS.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, mkdir, readFile, writeFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const oracle = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2];
assert.ok(binary, "daemon binary argument required");
const home = await mkdtemp(join(tmpdir(), "rp-3a-git-oracle-"));
const repo = join(home, "repository");
const clients = [];
let child, exited, stage = "setup", frames = 0, comparisons = 0;
const started = performance.now();
function deadline(work, ms = 10000) {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
}
async function git(args) {
  const process = spawn("/usr/bin/git", ["--no-optional-locks", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", ...args], {
    cwd: repo, env: { ...globalThis.process.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" }, stdio: ["ignore", "pipe", "pipe"],
  });
  const output = [];
  process.stdout.on("data", (data) => output.push(data));
  process.stderr.resume();
  const [code] = await deadline(once(process, "exit"));
  assert.equal(code, 0);
  return Buffer.concat(output);
}
async function fingerprint() {
  return {
    head: (await git(["rev-parse", "HEAD"])).toString(),
    index: (await readFile(join(repo, ".git/index"))).toString("base64"),
    status: (await git(["status", "--porcelain=v2", "-z"])).toString("base64"),
    diff: (await git(["diff", "--binary", "HEAD"])).toString("base64"),
  };
}
try {
  for (const name of ["protocol", "client", "server"]) assert.equal(JSON.parse(await readFile(join(oracle, name, "package.json"))).version, "0.18.2");
  const schemas = await import(pathToFileURL(join(oracle, "protocol/dist/messages.js")).href);
  const { parseDiff } = await import(pathToFileURL(join(oracle, "server/dist/server/server/utils/diff-highlighter.js")).href);
  const { DaemonClient } = await import(pathToFileURL(join(oracle, "client/dist/daemon-client.js")).href);
  const WebSocket = createRequire(join(oracle, "client/package.json"))("ws");
  await mkdir(repo);
  await git(["init", "--initial-branch=main"]);
  await writeFile(join(repo, "text.txt"), "one\ntwo\n");
  await writeFile(join(repo, "binary.bin"), Buffer.from([0, 1, 255]));
  await writeFile(join(repo, "space name.txt"), "same\n");
  await git(["add", "."]);
  await git(["commit", "-qm", "seed"]);
  await writeFile(join(repo, "text.txt"), "one\nsecond\n");
  await git(["commit", "-qam", "second"]);
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  child = spawn(binary, ["--home", home, "--listen", "127.0.0.1:0", "--worker-threads", "4"], { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home } });
  exited = once(child, "exit");
  const lines = createInterface({ input: child.stdout });
  const [line] = await deadline(Promise.race([once(lines, "line"), exited.then(() => { throw new Error("early exit"); }), once(child, "error").then(() => { throw new Error("spawn failed"); })]));
  const ready = JSON.parse(line);
  assert.equal(ready.event, "listening");
  assert.match(ready.address, /^127\.0\.0\.1:\d+$/);
  assert.notEqual(ready.address, "127.0.0.1:6767");
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  let wireFailure = false;
  async function client() {
    const client = new DaemonClient({ url: `ws://${ready.address}`, clientId: "git-oracle", clientType: "cli", localCredential: () => token,
      logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
        const ws = new WebSocket(url);
        ws.on("message", (data, binary) => {
          try { assert.equal(binary, false); schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString())); frames++; }
          catch { wireFailure = true; ws.terminate(); }
        });
        return ws;
      } });
    clients.push(client);
    await deadline(client.connect());
    return client;
  }
  const a = await client(), healthy = await client();
  const read = (mode = "uncommitted", baseRef) => deadline(a.getCheckoutDiff(repo, { mode, ...(baseRef ? { baseRef } : {}) }));
  stage = "empty-diff";
  const empty = await read();
  assert.equal(empty.error, null);
  assert.deepEqual(empty.files, []);
  await writeFile(join(repo, "text.txt"), "one\nindexed\n");
  await git(["add", "text.txt"]);
  // Each isolated daemon caches completed snapshots for 250ms.
  await new Promise((resolve) => setTimeout(resolve, 270));
  stage = "index";
  const index = await read();
  assert.equal(index.error, null);
  assert.equal(index.files[0].hunks[0].lines.at(-1).content, "indexed");
  await writeFile(join(repo, "text.txt"), "one\nworking\n");
  await writeFile(join(repo, "binary.bin"), Buffer.from([0, 2, 254]));
  await writeFile(join(repo, "space name.txt"), "changed\n");
  await writeFile(join(repo, "untracked.txt"), "new\n");
  await writeFile(join(repo, "invalid-utf8.txt"), Buffer.from([255, 254, 10]));
  await writeFile(join(repo, "quoted\t雪.txt"), "unicode\n");
  await new Promise((resolve) => setTimeout(resolve, 270));
  const before = await fingerprint();
  const options = ["--patch", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", "--src-prefix=a/", "--dst-prefix=b/", "--unified=3"];
  const normalize = (file) => { const { status, ...rest } = file; return rest; };
  stage = "working-tree-node-parser";
  const working = await read();
  assert.equal(working.error, null);
  for (const expected of parseDiff((await git(["diff", "HEAD", ...options, "--"])).toString())) {
    const actual = working.files.find((file) => file.path === expected.path);
    assert.ok(actual);
    if (actual.status === "binary") { assert.deepEqual(actual.hunks, []); continue; }
    assert.deepEqual(normalize(actual), expected);
    comparisons++;
  }
  assert.equal(working.files.find((file) => file.path === "binary.bin").status, "binary");
  assert.equal(working.files.find((file) => file.path === "invalid-utf8.txt").status, "binary");
  assert.equal(working.files.find((file) => file.path === "untracked.txt").isNew, true);
  assert.ok(working.files.find((file) => file.path === "quoted\t雪.txt"));
  stage = "specified-base";
  const base = await read("base", "HEAD~1");
  const expectedBase = parseDiff((await git(["diff", "HEAD~1", "HEAD", ...options, "--"])).toString());
  assert.deepEqual(base.files.map(normalize), expectedBase);
  comparisons += expectedBase.length;
  stage = "commit-file";
  const commit = await deadline(a.getCommitFileDiff(repo, "HEAD", "text.txt"));
  assert.equal(commit.error, null);
  assert.deepEqual(normalize(commit.file), expectedBase[0]);
  comparisons++;
  stage = "invalid-path-and-ref";
  await assert.rejects(a.getCommitFileDiff(repo, "HEAD", "../escape"), /Invalid diff path or comparison/);
  await assert.rejects(a.getCommitFileDiff(repo, "missing-reference", "text.txt"), /Diff reference not found/);
  stage = "concurrency-and-healthy-peer";
  const requests = Array.from({ length: 24 }, () => read("all", "HEAD~1"));
  const healthStart = performance.now();
  const projects = await deadline(healthy.listProjects(), 2000);
  const healthMs = performance.now() - healthStart;
  assert.ok(projects);
  for (const result of await Promise.all(requests)) assert.equal(result.error, null);
  assert.deepEqual(await fingerprint(), before);
  stage = "response-budget";
  await writeFile(join(repo, "large.txt"), "long line ".repeat(12000));
  await new Promise((resolve) => setTimeout(resolve, 270));
  const large = await read();
  assert.equal(large.diffTooLarge, true);
  assert.deepEqual(large.files, []);
  assert.equal(large.error.message, "Diff too large to display");
  assert.equal(wireFailure, false);
  for (const client of clients) await deadline(client.close());
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0); assert.equal(signal, null);
  const result = { passed: true, baseline: "0.18.2", schema_checked_frames: frames, node_patch_comparisons: comparisons,
    concurrent_diff_calls: 24, healthy_peer_ms: Math.round(healthMs * 100) / 100,
    elapsed_ms: Math.round(performance.now() - started), head_index_worktree_preserved: true,
    checks: ["empty", "staged", "worktree", "revision", "commit-file", "binary", "non-utf8", "untracked", "quoted-path", "invalid-path", "missing-ref", "structured-budget", "healthy-peer"] };
  await mkdir(join(root, "crates/paseo-daemon/fixtures/council-02-C"), { recursive: true });
  await writeFile(join(root, "crates/paseo-daemon/fixtures/council-02-C/node-oracle.json"), JSON.stringify(result, null, 2) + "\n");
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  const location = String(error?.stack ?? "").match(/rp-3a-git-diff-oracle\.mjs:(\d+):/);
  console.error(`Git diff oracle failed: stage=${stage}, line=${location?.[1] ?? "unknown"}, kind=${error?.name ?? "unknown"}`);
  process.exitCode = 1;
} finally {
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    try { await deadline(exited); } catch { child.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
