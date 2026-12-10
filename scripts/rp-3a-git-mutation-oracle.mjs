#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, round 50. Real v0.18.2
// rename helper/controller + strict SDK; all repositories and homes are temporary.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const oracle = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2] ?? "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon";
const resultPath = process.env.PASEO_ORACLE_RESULT ?? join(root, "crates/paseo-daemon/fixtures/git-mutation-oracle-result.json");
const home = await mkdtemp(join(tmpdir(), "rp-3a-git-mutation-"));
// The Node helper can consult Paseo metadata/config. Isolate before importing it.
process.env.HOME = home;
process.env.PASEO_HOME = join(home, "node-home");
for (const key of Object.keys(process.env)) if (key.startsWith("GIT_")) delete process.env[key];
process.env.GIT_CONFIG_GLOBAL = "/dev/null";
process.env.GIT_CONFIG_NOSYSTEM = "1";
process.env.GIT_TERMINAL_PROMPT = "0";
const clients = [], handles = [];
let daemon, exited, stage = "load-oracle", wireFailure = false;
let schemaFrames = 0, nodeFrames = 0, renameComparisons = 0, refreshComparisons = 0, updates = 0;
const deadline = (work, ms = 15000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const until = (predicate) => deadline((async () => { while (!await predicate()) await pause(10); })());
async function git(cwd, args, allowFailure = false) {
  const child = spawn("/usr/bin/git", ["--no-optional-locks", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", ...args],
    { cwd, env: process.env, stdio: ["ignore", "pipe", "ignore"] });
  const output = [];
  child.stdout.on("data", (data) => output.push(data));
  try {
    const [code] = await deadline(once(child, "close"));
    if (!allowFailure) assert.equal(code, 0, "fixture git failed");
    return { code, data: Buffer.concat(output) };
  } finally {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
  }
}
async function repository(cwd) {
  await mkdir(cwd, { recursive: true });
  await git(cwd, ["init", "-q", "--initial-branch=main"]);
  await writeFile(join(cwd, "file.txt"), "base\n");
  await git(cwd, ["add", "."]);
  await git(cwd, ["commit", "-qm", "base"]);
  await mkdir(join(cwd, "sub"));
}
async function dirty(cwd) {
  await writeFile(join(cwd, "file.txt"), "staged\n");
  await git(cwd, ["add", "file.txt"]);
  await writeFile(join(cwd, "file.txt"), "working\n");
  await writeFile(join(cwd, "untracked.txt"), "untracked\n");
}
async function fingerprint(cwd) {
  const gitdir = (await git(cwd, ["rev-parse", "--absolute-git-dir"])).data.toString().trim();
  return {
    head: (await git(cwd, ["rev-parse", "HEAD"])).data.toString(),
    index: (await readFile(join(gitdir, "index"))).toString("base64"),
    status: (await git(cwd, ["status", "--porcelain=v2", "-z"])).data.toString("base64"),
    diff: (await git(cwd, ["diff", "--binary", "HEAD"])).data.toString("base64"),
    file: (await readFile(join(cwd, "file.txt"))).toString("base64"),
    refs: (await git(cwd, ["show-ref", "--heads"])).data.toString(),
  };
}
function preserved(before, after, branchChanged = false) {
  const { refs: oldRefs, ...oldData } = before, { refs: newRefs, ...newData } = after;
  assert.deepEqual(newData, oldData, "HEAD/index/worktree must be preserved");
  if (!branchChanged) assert.equal(newRefs, oldRefs, "rejected or read-only request cannot change refs");
}
try {
  await mkdir(process.env.PASEO_HOME);
  for (const name of ["protocol", "client", "server"]) assert.equal(JSON.parse(await readFile(join(oracle, name, "package.json"))).version, "0.18.2");
  const load = (name, file) => import(pathToFileURL(join(oracle, name, "dist", file)).href);
  const [schemas, { validateBranchSlug }, { DaemonClient }, { CheckoutSession }, { renameCurrentBranch, NotGitRepoError }] = await Promise.all([
    load("protocol", "messages.js"), load("protocol", "branch-slug.js"), load("client", "daemon-client.js"),
    load("server", "server/server/session/checkout/checkout-session.js"), load("server", "server/utils/checkout-git.js"),
  ]);
  const WebSocket = createRequire(join(oracle, "client/package.json"))("ws");
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  let trace = [], nodeResponse;
  // Actual controller + actual Git rename helper. Collaborators are recorded
  // adapters: this does not exercise Node's forge network or watcher runtime.
  const checkout = new CheckoutSession({ logger, host: {
    async renameCurrentBranch(cwd, branch) { trace.push("rename"); return renameCurrentBranch(cwd, branch); },
    handleWorkspaceGitBranchSnapshot(_cwd, branch) { trace.push(`snapshot:${branch}`); },
    async emitWorkspaceUpdateForCwd() { trace.push("workspace"); },
    emit(message) { nodeResponse = schemas.SessionOutboundMessageSchema.parse(message).payload; nodeFrames++; },
  }, gitMutation: {
    async notifyGitMutation(_cwd, reason, options) { assert.equal(reason, "rename-branch"); assert.equal(options.invalidateForge, true); trace.push("notify"); },
  }, workspaceGitService: {
    async resolveForge() { trace.push("resolve-forge"); return { forge: "github", service: { invalidate() { trace.push("invalidate-forge"); } } }; },
    async getSnapshot(cwd, options) {
      assert.deepEqual(options, { force: true, includeForge: true, reason: "manual-refresh" });
      trace.push("status");
      if ((await git(cwd, ["rev-parse", "--is-inside-work-tree"], true)).code !== 0) throw new NotGitRepoError(cwd);
      await git(cwd, ["status", "--porcelain=v2", "-z"]);
      return {};
    },
  }, checkoutDiffManager: { async scheduleRefreshForCwd() { trace.push("diff"); } } });
  async function nodeCall(cwd, branch, requestId) {
    trace = []; nodeResponse = undefined;
    const message = schemas.SessionInboundMessageSchema.parse(branch === undefined
      ? { type: "checkout.refresh.request", cwd, requestId }
      : { type: "checkout.rename_branch.request", cwd, branch, requestId });
    if (branch === undefined) await checkout.handleRefreshRequest(message);
    else await checkout.handleCheckoutRenameBranchRequest(message);
    assert.ok(nodeResponse);
    if (nodeResponse.success) assert.deepEqual(trace, branch === undefined
      ? ["resolve-forge", "invalidate-forge", "status", "diff"]
      : ["rename", "notify", "diff", `snapshot:${branch}`, "workspace"]);
    return nodeResponse;
  }

  stage = "setup-twin-repositories-and-isolated-daemon";
  const rust = join(home, "rust-repo"), node = join(home, "node-repo");
  const rustLinked = join(home, "rust-linked"), nodeLinked = join(home, "node-linked");
  for (const [repo, linked] of [[rust, rustLinked], [node, nodeLinked]]) {
    await repository(repo);
    await git(repo, ["branch", "existing"]);
    await git(repo, ["worktree", "add", "-qb", "side", linked]);
    await dirty(repo);
  }
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  daemon = spawn(binary, ["--home", home, "--listen", "127.0.0.1:0", "--unix-socket", join(home, "local.sock"), "--worker-threads", "4"],
    { stdio: ["ignore", "pipe", "ignore"], env: process.env });
  exited = once(daemon, "exit");
  const lines = createInterface({ input: daemon.stdout });
  const ready = await deadline(Promise.race([
    once(lines, "line").then(([line]) => JSON.parse(line)),
    once(daemon, "error").then(() => { throw new Error("spawn failed"); }),
    exited.then(() => { throw new Error("early exit"); }),
  ]));
  assert.equal(ready.event, "listening"); assert.match(ready.address, /^127\.0\.0\.1:\d+$/); assert.notEqual(ready.address, "127.0.0.1:6767");
  async function sdk(unix = false) {
    const client = new DaemonClient({ url: `ws://${ready.address}`, clientId: "git-mutation-oracle", clientType: "cli", localCredential: () => token,
      logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
        const socket = new WebSocket(unix ? `ws+unix://${join(home, "local.sock")}:/` : url);
        socket.on("message", (data, binary) => {
          try {
            assert.equal(binary, false);
            const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString())); schemaFrames++;
            if (wrapped.type === "session" && wrapped.message.type === "checkout_diff_update") updates++;
          } catch { wireFailure = true; socket.terminate(); }
        });
        return socket;
      } });
    clients.push(client); await deadline(client.connect()); return client;
  }
  const a = await sdk(), b = await sdk(true), healthy = await sdk();
  let request = 0;
  async function compare(client, rustCwd, nodeCwd, branch) {
    const requestId = `mutation-${++request}`;
    const expected = await nodeCall(nodeCwd, branch, requestId);
    const actual = await deadline(branch === undefined ? client.checkoutRefresh(rustCwd, requestId) : client.renameBranch({ cwd: rustCwd, branch, requestId }));
    assert.equal(actual.requestId, requestId); assert.equal(actual.cwd, rustCwd);
    assert.equal(actual.success, expected.success);
    assert.equal(actual.error?.code, expected.error?.code);
    if (branch !== undefined) {
      renameComparisons++;
      assert.equal(actual.currentBranch, expected.currentBranch);
      if (!validateBranchSlug(branch).valid || expected.error?.message === "Cannot rename branch in detached HEAD state") assert.equal(actual.error?.message, expected.error?.message);
    } else refreshComparisons++;
    if (actual.error) assert.ok(!actual.error.message.includes(home), "raw path/stderr leaked");
    return actual;
  }

  stage = "dirty-tree-subdirectory-renames-and-linked-cache-invalidation";
  assert.equal((await a.getCheckoutStatus(rust)).currentBranch, "main");
  assert.equal((await b.getCheckoutStatus(rustLinked)).currentBranch, "side");
  await b.listCheckoutWorktrees(rustLinked); await b.getBranchSuggestions({ cwd: rustLinked });
  const rustBefore = await fingerprint(rust), nodeBefore = await fingerprint(node);
  for (const branch of ["topic/renamed", "topic/renamed", "main", "main/child"]) {
    assert.equal((await compare(a, join(rust, "sub"), join(node, "sub"), branch)).success, true);
    assert.equal((await b.getCheckoutStatus(rust)).currentBranch, branch);
    const trees = await b.listCheckoutWorktrees(rustLinked);
    assert.ok(trees.some((tree) => tree.branchName === branch));
    const branches = await b.getBranchSuggestions({ cwd: rustLinked });
    assert.ok(branches.branches.includes(branch));
    preserved(rustBefore, await fingerprint(rust), true); preserved(nodeBefore, await fingerprint(node), true);
  }
  const rustLinkedBefore = await fingerprint(rustLinked), nodeLinkedBefore = await fingerprint(nodeLinked);
  assert.equal((await compare(b, rustLinked, nodeLinked, "side-renamed")).success, true);
  preserved(rustLinkedBefore, await fingerprint(rustLinked), true); preserved(nodeLinkedBefore, await fingerprint(nodeLinked), true);

  stage = "slug-errors-ref-conflicts-detached-and-unborn";
  const failedRust = await fingerprint(rust), failedNode = await fingerprint(node);
  for (const branch of ["", "UPPER", "with space", "-bad", "bad-", "bad--name", "a..b", "a@{b", "/", "/bad", "bad/", "bad//name", "existing", "existing/child", "--help", "name\n", "é", "a".repeat(101), "🦀".repeat(51)]) {
    assert.equal((await compare(b, rust, node, branch)).success, false);
  }
  preserved(failedRust, await fingerprint(rust)); preserved(failedNode, await fingerprint(node));
  for (const repo of [rust, node]) await git(repo, ["checkout", "--detach", "-q"]);
  const detachedRust = await fingerprint(rust), detachedNode = await fingerprint(node);
  assert.equal((await compare(a, rust, node, "detached")).success, false);
  preserved(detachedRust, await fingerprint(rust)); preserved(detachedNode, await fingerprint(node));
  for (const repo of [rust, node]) await git(repo, ["checkout", "-q", "main/child"]);
  const unbornRust = join(home, "rust-unborn"), unbornNode = join(home, "node-unborn");
  for (const cwd of [unbornRust, unbornNode]) { await mkdir(cwd); await git(cwd, ["init", "-q", "--initial-branch=main"]); }
  const unbornHeads = await Promise.all([unbornRust, unbornNode].map((cwd) => readFile(join(cwd, ".git/HEAD"), "utf8")));
  assert.equal((await compare(b, unbornRust, unbornNode, "unborn")).success, false);
  assert.deepEqual(await Promise.all([unbornRust, unbornNode].map((cwd) => readFile(join(cwd, ".git/HEAD"), "utf8"))), unbornHeads);
  assert.equal((await compare(b, unbornRust, unbornNode)).success, true);
  const nonRust = join(home, "rust-nonrepo"), nonNode = join(home, "node-nonrepo");
  await mkdir(nonRust); await mkdir(nonNode);
  assert.equal((await compare(a, nonRust, nonNode, "non-git")).success, false);
  assert.equal((await compare(a, nonRust, nonNode)).success, false);

  stage = "manual-refresh-recovers-negative-probes-and-updates-live-diff";
  // Rust's 600-second negative-cache recovery has a deterministic unit test;
  // here the SDK exercises the same request sequence over a real socket.
  await repository(nonRust); await repository(nonNode);
  assert.equal((await compare(a, nonRust, nonNode)).success, true);
  const values = [], observation = a.observeCheckoutDiff(rust, { mode: "uncommitted" });
  handles.push(observation);
  observation.subscribe({ snapshot: (value) => values.push(value), update: (message) => values.push(message.payload) });
  await deadline(observation.ready);
  const beforeRefreshRust = await fingerprint(rust), beforeRefreshNode = await fingerprint(node);
  for (const repo of [rust, node]) await writeFile(join(repo, "file.txt"), "after-refresh\n");
  const editedRust = await fingerprint(rust), editedNode = await fingerprint(node);
  assert.equal((await compare(b, join(rust, "sub"), join(node, "sub"))).success, true);
  await until(() => values.at(-1)?.files.some((file) => file.hunks.some((hunk) => hunk.lines.some((line) => line.content === "after-refresh"))));
  const immediate = await a.getCheckoutDiff(rust, { mode: "uncommitted" });
  assert.deepEqual(immediate.files, values.at(-1).files);
  preserved(editedRust, await fingerprint(rust)); preserved(editedNode, await fingerprint(node));
  assert.equal(editedRust.head, beforeRefreshRust.head); assert.equal(editedNode.index, beforeRefreshNode.index);
  await deadline(observation.release());

  stage = "concurrent-refresh-and-network-disconnect";
  const burst = await deadline(Promise.all(Array.from({ length: 8 }, (_, index) => (index % 2 ? a : b).checkoutRefresh(rust))));
  assert.ok(burst.every((value) => value.success));
  assert.ok(await deadline(healthy.listProjects(), 2000));
  const abandoned = await sdk();
  // A later response confirms the mutation frame reached the dispatcher. The
  // subprocess-gate unit test separately proves cancellation while Git is busy.
  const pending = abandoned.renameBranch({ cwd: rust, branch: "after-disconnect" }).catch(() => null);
  await deadline(abandoned.listProjects()); await deadline(abandoned.close());
  await pending;
  await until(async () => (await git(rust, ["branch", "--show-current"])).data.toString().trim() === "after-disconnect");
  assert.equal((await healthy.getCheckoutStatus(rust)).currentBranch, "after-disconnect");
  assert.equal(wireFailure, false);
  for (const handle of handles) await deadline(handle.release());
  for (const client of clients) await deadline(client.close());
  daemon.kill("SIGTERM");
  const [code, signal] = await deadline(exited); assert.equal(code, 0); assert.equal(signal, null);
  const result = {
    baseline: "0.18.2", passed: true, clients: clients.length, tcp_clients: 3, unix_clients: 1,
    schema_checked_json_frames: schemaFrames, node_controller_frames: nodeFrames,
    node_rename_comparisons: renameComparisons, node_refresh_comparisons: refreshComparisons,
    concurrent_refresh_requests: burst.length, diff_update_frames: updates,
    checks: ["real-node-rename-helper-and-controller", "controller-collaborator-order", "strict-sdk-tcp-unix", "dirty-head-index-worktree-preserved", "linked-worktree-cache-invalidation", "subdir", "same-name-and-ref-prefix-rename", "slug-utf16-errors", "conflicts", "detached", "unborn", "not-git", "negative-probe-recovery", "refresh-live-diff", "concurrent-refresh", "disconnect", "healthy-peer", "clean-shutdown"],
    scope: "real Node v0.18.2 CheckoutSession/renameCurrentBranch against temporary twin Git repositories; refresh collaborators are recorded adapters doing real local Git status; strict SDK against isolated Rust TCP/Unix daemon; excludes Node watcher/forge runtime, workspace persistence and broadcasts, Paseo worktree hints, remaining Git writes, official UI/Relay, performance/RSS acceptance",
  };
  await writeFile(resultPath, JSON.stringify(result, null, 2) + "\n");
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  const line = String(error?.stack ?? "").match(/rp-3a-git-mutation-oracle\.mjs:(\d+):/)?.[1] ?? "unknown";
  // Raw SDK errors may contain auth or paths. Only emit the preset stage/line.
  console.error(`Git mutation oracle failed: stage=${stage}, line=${line}, kind=${error?.name ?? "unknown"}`);
  process.exitCode = 1;
} finally {
  for (const handle of handles) await deadline(handle.release(), 2000).catch(() => {});
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  if (daemon && daemon.exitCode === null && daemon.signalCode === null) {
    daemon.kill("SIGTERM");
    try { await deadline(exited); } catch { daemon.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
