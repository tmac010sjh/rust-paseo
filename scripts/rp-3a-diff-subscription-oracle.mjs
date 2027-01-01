#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, round 37. Read-only v0.18.2
// CheckoutSession/SessionDelivery probe + strict SDK over isolated TCP/Unix Git.
import { pollUntil } from "./rp-3a-poll.mjs";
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
const home = await mkdtemp(join(tmpdir(), "rp-3a-diff-subscription-"));
const clients = [], handles = [];
let daemon, exited, delivery, stage = "load-oracle", wireFailure = false;
let jsonFrames = 0, updateFrames = 0, patchComparisons = 0;
const deadline = (work, ms = 15000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const until = (predicate) => pollUntil(predicate, 15000);
async function git(cwd, args) {
  const child = spawn("/usr/bin/git", ["--no-optional-locks", "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", ...args],
    { cwd, env: { ...process.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" }, stdio: ["ignore", "pipe", "ignore"] });
  const output = [];
  child.stdout.on("data", (data) => output.push(data));
  assert.equal((await deadline(once(child, "exit")))[0], 0, "fixture git failed");
  return Buffer.concat(output);
}
async function repository(path) {
  await mkdir(path, { recursive: true });
  await git(path, ["init", "-q", "--initial-branch=main"]);
  await writeFile(join(path, "file.txt"), "base\n");
  await git(path, ["add", "file.txt"]);
  await git(path, ["commit", "-qm", "base"]);
}
try {
  for (const name of ["protocol", "client", "server"]) assert.equal(JSON.parse(await readFile(join(oracle, name, "package.json"))).version, "0.18.2");
  const load = (name, file) => import(pathToFileURL(join(oracle, name, "dist", file)).href);
  const [schemas, { DaemonClient }, { CheckoutSession }, { SessionDelivery }, { parseDiff }] = await Promise.all([
    load("protocol", "messages.js"), load("client", "daemon-client.js"),
    load("server", "server/server/session/checkout/checkout-session.js"),
    load("server", "server/server/session/owned-subscriptions/index.js"),
    load("server", "server/server/utils/diff-highlighter.js"),
  ]);
  const WebSocket = createRequire(join(oracle, "client/package.json"))("ws");
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };

  // Executes actual Node controller and ownership code with a memory-only diff
  // source. This probes lifecycle/ordering, not Node filesystem observation.
  stage = "node-controller-ownership-bootstrap-and-replacement";
  const probeFrames = [], entries = [], sourceA = {}, sourceB = {};
  let deferred = false, completeBootstrap;
  const initial = (cwd) => ({ cwd, files: [], error: null });
  const manager = { subscribe: async (params, listener) => {
    const entry = { params, listener, stopped: false };
    entries.push(entry);
    const subscription = { initial: initial(params.cwd), unsubscribe: () => { entry.stopped = true; } };
    if (deferred) await new Promise((resolve) => { completeBootstrap = resolve; });
    return subscription;
  } };
  delivery = new SessionDelivery((source, message) => {
    probeFrames.push({ source, message: schemas.SessionOutboundMessageSchema.parse(message) });
  });
  const checkout = new CheckoutSession({ host: { emit(message) { assert.equal(delivery.reply(message), true); } }, checkoutDiffManager: manager, logger });
  const nodeRequest = (source, request) => delivery.request(source, schemas.SessionInboundMessageSchema.parse(request), () =>
    request.type === "subscribe_checkout_diff_request" ? checkout.handleSubscribeDiffRequest(request, delivery) : checkout.handleUnsubscribeDiffRequest(request, delivery));
  const nodeSubscribe = (source, extra = {}) => nodeRequest(source, { type: "subscribe_checkout_diff_request", requestId: "node", subscriptionId: "same", cwd: home, compare: { mode: "uncommitted" }, ...extra });
  await nodeSubscribe(sourceA); await nodeSubscribe(sourceB); await nodeSubscribe(sourceA);
  assert.equal(entries[0].stopped, true);
  assert.equal(delivery.sourceRegistrationCount(sourceA), 1);
  assert.equal(delivery.sourceRegistrationCount(sourceB), 1);
  const count = probeFrames.length;
  entries[0].listener(initial(home));
  assert.equal(probeFrames.length, count, "replaced owner cannot emit");
  entries[2].listener(initial(home)); entries[1].listener(initial(home));
  assert.deepEqual(probeFrames.slice(-2).map((frame) => frame.source), [sourceA, sourceB]);
  assert.ok(probeFrames.slice(-2).every(({ message }) => message.type === "checkout_diff_update" && !("requestId" in message.payload)));
  await nodeRequest(sourceA, { type: "unsubscribe_checkout_diff_request", subscriptionId: "same" });
  assert.equal(entries[2].stopped, true); assert.equal(entries[1].stopped, false);
  await nodeSubscribe(sourceA, { subscriptionId: undefined });
  const generated = probeFrames.at(-1).message.payload.subscriptionId;
  assert.match(generated, /^[a-f\d-]{36}$/);
  await nodeSubscribe(sourceA, { subscriptionId: undefined });
  assert.equal(entries[3].stopped, true);
  const generatedReplacement = probeFrames.at(-1).message.payload.subscriptionId;
  assert.notEqual(generated, generatedReplacement);
  await nodeRequest(sourceA, { type: "unsubscribe_checkout_diff_request", subscriptionId: generatedReplacement });
  await nodeSubscribe(sourceA, { subscriptionId: "  trim-me  " });
  assert.equal(probeFrames.at(-1).message.payload.subscriptionId, "trim-me");
  await nodeRequest(sourceA, { type: "unsubscribe_checkout_diff_request", subscriptionId: "trim-me" });
  deferred = true;
  const bootstrap = nodeSubscribe(sourceA, { subscriptionId: "pending" });
  await until(() => completeBootstrap !== undefined);
  const beforeBootstrap = probeFrames.length;
  entries.at(-1).listener(initial(home));
  assert.equal(probeFrames.length, beforeBootstrap);
  completeBootstrap(); await bootstrap;
  assert.deepEqual(probeFrames.slice(-2).map(({ message }) => message.type), ["subscribe_checkout_diff_response", "checkout_diff_update"]);
  await delivery.close(); delivery = null;
  assert.ok(entries.every((entry) => entry.stopped));

  stage = "start-isolated-daemon";
  const repo = join(home, "repo"), other = join(home, "other"), nonrepo = join(home, "not-yet-git");
  await repository(repo); await repository(other); await mkdir(nonrepo);
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  daemon = spawn(binary, ["--home", home, "--listen", "127.0.0.1:0", "--unix-socket", join(home, "local.sock"), "--worker-threads", "4"],
    { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home } });
  exited = once(daemon, "exit");
  const lines = createInterface({ input: daemon.stdout });
  const ready = await deadline(Promise.race([
    once(lines, "line").then(([line]) => JSON.parse(line)),
    once(daemon, "error").then(() => { throw new Error("spawn failed"); }),
    exited.then(() => { throw new Error("early exit"); }),
  ]));
  assert.equal(ready.event, "listening"); assert.match(ready.address, /^127\.0\.0\.1:\d+$/); assert.notEqual(ready.address, "127.0.0.1:6767");
  const outgoing = [], received = [];
  async function sdk(unix = false) {
    // Keep the legacy subscription and release protocol under test even
    // when the server advertises the owned SDK implementation.
    let legacyHello = false;
    const client = new DaemonClient({ capabilities: { owned_subscriptions: false }, url: `ws://${ready.address}`, clientId: "diff-subscription-oracle", clientType: "cli", localCredential: () => token,
      logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
        const socket = new WebSocket(unix ? `ws+unix://${join(home, "local.sock")}:/` : url);
        const send = socket.send.bind(socket);
        socket.send = (data, ...options) => {
          if (typeof data === "string") {
            const wrapped = JSON.parse(data);
            if (wrapped.type === "hello") legacyHello = wrapped.capabilities?.owned_subscriptions === false;
            if (wrapped.type === "session") outgoing.push({ client, message: wrapped.message });
          }
          return send(data, ...options);
        };
        socket.on("message", (data, binary) => {
          try {
            assert.equal(binary, false);
            const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString())); jsonFrames++;
            if (wrapped.type === "session") {
              received.push({ client, message: wrapped.message });
              if (wrapped.message.type === "checkout_diff_update") updateFrames++;
            }
          } catch { wireFailure = true; socket.terminate(); }
        });
        return socket;
      } });
    clients.push(client); await deadline(client.connect());
    assert.equal(client.getLastServerInfoMessage().features.ownedSubscriptions, true);
    assert.equal(legacyHello, true);
    return client;
  }
  async function observe(client, cwd, compare = { mode: "uncommitted" }) {
    const abort = new AbortController(), values = [];
    const handle = client.observeCheckoutDiff(cwd, compare, { signal: abort.signal });
    handle.subscribe({ snapshot: (value) => values.push(value), update: (message) => { assert.equal(message.type, "checkout_diff_update"); values.push(message.payload); } });
    handles.push(handle);
    const first = await deadline(handle.ready);
    return { client, cwd, compare, abort, handle, values, first, last: () => values.at(-1) };
  }
  async function matches(observation, predicate) { await until(() => predicate(observation.last())); }
  const content = (snapshot, text) => snapshot?.files.some((file) => file.hunks.some((hunk) => hunk.lines.some((line) => line.type === "add" && line.content === text)));
  async function nodePatch(observation, args = ["HEAD"]) {
    const raw = await git(observation.cwd, ["diff", ...args, "--patch", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", "--src-prefix=a/", "--dst-prefix=b/", "--unified=3", "--"]);
    const expected = parseDiff(raw.toString());
    const actual = observation.last().files.map(({ status, ...file }) => file);
    assert.deepEqual(actual, expected); patchComparisons++;
  }
  const a = await sdk(), b = await sdk(true);
  stage = "sdk-tcp-unix-observe-and-deduplicate";
  const left = await observe(a, repo), right = await observe(b, repo);
  assert.deepEqual(left.first.files, []); assert.deepEqual(right.first.files, []);
  await writeFile(join(repo, "file.txt"), "first\n");
  await Promise.all([matches(left, (value) => content(value, "first")), matches(right, (value) => content(value, "first"))]);
  await nodePatch(left); await nodePatch(right);
  const stable = [left.values.length, right.values.length];
  await pause(1200);
  assert.deepEqual([left.values.length, right.values.length], stable, "unchanged polls must not duplicate snapshots");

  stage = "sdk-release-one-owner-and-reconnect-unix";
  const leftId = left.first.subscriptionId;
  left.abort.abort(); await deadline(left.handle.release());
  await until(() => outgoing.some((entry) => entry.client === a && entry.message.type === "unsubscribe_checkout_diff_request" && entry.message.subscriptionId === leftId));
  const frozen = left.values.length;
  await writeFile(join(repo, "file.txt"), "second\n");
  await matches(right, (value) => content(value, "second"));
  assert.equal(left.values.length, frozen);
  await deadline(b.close());
  const c = await sdk(true), reconnected = await observe(c, repo);
  assert.equal(content(reconnected.first, "second"), true);
  await git(repo, ["add", "file.txt"]);
  await git(repo, ["commit", "-qm", "second"]);
  await matches(reconnected, (value) => value?.files.length === 0 && value.error === null);
  const second = await observe(a, other);
  await writeFile(join(other, "file.txt"), "different repo\n");
  await matches(second, (value) => content(value, "different repo"));
  assert.deepEqual(reconnected.last().files, []);

  stage = "sdk-modes-whitespace-head-and-index-updates";
  const base = await observe(c, repo, { mode: "base", baseRef: "HEAD~1" });
  assert.equal(content(base.first, "second"), true);
  await nodePatch(base, ["HEAD~1", "HEAD"]);
  const all = await observe(c, repo, { mode: "all", baseRef: "HEAD~1" });
  const whitespace = await observe(c, repo, { mode: "uncommitted", ignoreWhitespace: true });
  await writeFile(join(repo, "file.txt"), " second \n");
  await matches(reconnected, (value) => content(value, " second "));
  await matches(all, (value) => content(value, " second "));
  await pause(800); assert.deepEqual(whitespace.last().files, []);
  await git(repo, ["add", "file.txt"]);
  await writeFile(join(repo, "file.txt"), "working\n");
  await Promise.all([matches(reconnected, (value) => content(value, "working")), matches(whitespace, (value) => content(value, "working"))]);
  await nodePatch(reconnected); await nodePatch(whitespace, ["HEAD", "--ignore-all-space"]);
  assert.equal(content(base.last(), "second"), true, "worktree edits must not change base-only snapshot");
  await git(repo, ["add", "file.txt"]); await git(repo, ["commit", "-qm", "working"]);
  await Promise.all([matches(base, (value) => content(value, "working")), matches(reconnected, (value) => value?.files.length === 0)]);
  await nodePatch(base, ["HEAD~1", "HEAD"]);
  for (const observation of [base, all, whitespace, second]) { observation.abort.abort(); await deadline(observation.handle.release()); }

  stage = "sdk-error-recovery-and-structured-budget";
  const recovery = await observe(a, nonrepo);
  assert.equal(recovery.first.error.code, "NOT_GIT_REPO");
  await repository(nonrepo);
  await matches(recovery, (value) => value?.error === null && value.files.length === 0);
  await writeFile(join(repo, "large.txt"), "long line ".repeat(12000));
  await matches(reconnected, (value) => value?.diffTooLarge === true);
  assert.deepEqual(reconnected.last().files, []);
  assert.equal(reconnected.last().error.message, "Diff too large to display");
  assert.ok(await deadline(a.listProjects()), "peer remains responsive during a diff budget error");
  await rm(join(repo, "large.txt"));
  await matches(reconnected, (value) => value?.error === null && value.files.length === 0 && !value.diffTooLarge);
  for (const entry of received.filter((entry) => entry.message.type === "checkout_diff_update")) assert.ok(!("requestId" in entry.message.payload));
  assert.equal(wireFailure, false);
  for (const handle of handles) await deadline(handle.release());
  for (const client of clients) await deadline(client.close());
  daemon.kill("SIGTERM");
  const [code, signal] = await deadline(exited); assert.equal(code, 0); assert.equal(signal, null);
  const result = { baseline: "0.18.2", passed: true, clients: clients.length, tcp_clients: 1, unix_clients: 2,
    schema_checked_json_frames: jsonFrames, diff_update_frames: updateFrames, node_patch_comparisons: patchComparisons,
    node_controller_subscriptions: entries.length, node_controller_frames: probeFrames.length,
    checks: ["connection-local-ownership", "replacement-fence", "generated-trimmed-ids", "bootstrap-before-update", "release", "tcp-unix", "reconnect", "deduplication", "head-index-worktree", "uncommitted-base-all", "ignore-whitespace", "error-recovery", "structured-budget-recovery", "healthy-peer"],
    scope: "read-only Node CheckoutSession + SessionDelivery using a memory-only diff manager; strict v0.18.2 DaemonClient observing real Git via isolated Rust daemon over TCP/Unix, with Node patch parser comparisons; excludes Node watcher runtime, modern ownedSubscriptions, Git writes, official UI/Relay and performance/RSS acceptance" };
  await writeFile(join(root, "crates/paseo-daemon/fixtures/diff-subscription-oracle-result.json"), JSON.stringify(result, null, 2) + "\n");
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  const line = String(error?.stack ?? "").match(/rp-3a-diff-subscription-oracle\.mjs:(\d+):/)?.[1] ?? "unknown";
  // Do not print raw SDK errors, wire hello, environment, tokens or cookies.
  console.error(`Diff subscription oracle failed: stage=${stage}, line=${line}, kind=${error?.name ?? "unknown"}`);
  process.exitCode = 1;
} finally {
  if (delivery) await deadline(delivery.close()).catch(() => {});
  for (const handle of handles) await deadline(handle.release(), 2000).catch(() => {});
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  if (daemon && daemon.exitCode === null && daemon.signalCode === null) {
    daemon.kill("SIGTERM");
    try { await deadline(exited); } catch { daemon.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
