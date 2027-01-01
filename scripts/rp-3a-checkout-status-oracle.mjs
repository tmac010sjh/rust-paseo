#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md round 54. Read-only v0.18.2
// Session event handler + CheckoutSession + SessionDelivery; strict SDK TCP/Unix.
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
const resultPath = process.env.PASEO_ORACLE_RESULT ?? join(root, "crates/paseo-daemon/fixtures/checkout-status-round54-oracle-result.json");
const home = await mkdtemp(join(tmpdir(), "rp-3a-checkout-status-"));
// Isolate any metadata/config lookup performed during Node module imports.
process.env.HOME = home;
process.env.PASEO_HOME = join(home, "node-home");
for (const key of Object.keys(process.env)) if (key.startsWith("GIT_")) delete process.env[key];
const clients = [], handles = [];
let daemon, exited, delivery, stage = "load-oracle", wireFailure = false;
let schemaFrames = 0, statusFrames = 0, comparisons = 0, controllerFrames = 0;
const deadline = (work, ms = 15000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const until = (predicate) => pollUntil(predicate, 15000);
async function git(cwd, args) {
  const child = spawn("/usr/bin/git", ["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", ...args],
    { cwd, env: { ...process.env, HOME: home, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1", GIT_TERMINAL_PROMPT: "0" }, stdio: ["ignore", "pipe", "ignore"] });
  const bytes = [];
  child.stdout.on("data", (data) => bytes.push(data));
  try {
    const [code] = await deadline(once(child, "close"));
    assert.equal(code, 0, "fixture Git failed");
    return Buffer.concat(bytes).toString().trim();
  } finally {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
  }
}
try {
  for (const name of ["protocol", "client", "server"]) assert.equal(JSON.parse(await readFile(join(oracle, name, "package.json"))).version, "0.18.2");
  const load = (name, file) => import(pathToFileURL(join(oracle, name, "dist", file)).href);
  const [schemas, { CLIENT_CAPS }, { DaemonClient }, { Session }, { CheckoutSession }, { SessionDelivery }] = await Promise.all([
    load("protocol", "messages.js"), load("protocol", "client-capabilities.js"), load("client", "daemon-client.js"),
    load("server", "server/server/session.js"), load("server", "server/server/session/checkout/checkout-session.js"),
    load("server", "server/server/session/owned-subscriptions/index.js"),
  ]);
  assert.equal(CLIENT_CAPS.ownedSubscriptions, "owned_subscriptions");
  const WebSocket = createRequire(join(oracle, "client/package.json"))("ws");
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  const repo = join(home, "repo"), sub = join(repo, "sub"), linked = join(home, "linked");
  await mkdir(sub, { recursive: true });
  await git(repo, ["init", "-q", "-b", "main"]);
  await writeFile(join(repo, "file.txt"), "base\n");
  await git(repo, ["add", "."]); await git(repo, ["commit", "-qm", "base"]);
  await git(repo, ["worktree", "add", "-qb", "side", linked]);

  stage = "node-event-ownership-and-real-checkout-controller";
  const nodeFrames = [], modern = {}, legacy = {}, stranger = {};
  delivery = new SessionDelivery((source, message) => {
    schemas.SessionOutboundMessageSchema.parse(message);
    nodeFrames.push({ source, message }); controllerFrames++;
  });
  delivery.attach(modern, true); delivery.attach(stranger, true); delivery.attach(legacy, false);
  const session = {
    delivery, eventSubscriptions: new Map(), clientSources: new Map([[modern, { capabilities: new Set() }], [legacy, { capabilities: new Set() }]]),
    authorization: { allowsOutbound: () => true }, refreshObservationProducers() {}, async reconcileWorkspaceGitObservers() {},
    supportsForSource: () => false, workspaceSetupMessageForClient: (message) => message,
    emitForSource(message) { assert.equal(delivery.reply(message), true); },
    onMessageToSource(source, message) { nodeFrames.push({ source, message }); controllerFrames++; },
    wantsEvent: Session.prototype.wantsEvent,
    emitSubscribedEvent: Session.prototype.emitSubscribedEvent,
    emitEventToOwner: Session.prototype.emitEventToOwner,
  };
  async function nodeObserve(source, requestId, events = ["checkout_status_update"]) {
    const message = schemas.SessionInboundMessageSchema.parse({ type: "session.events.set_subscription.request", requestId, events });
    await delivery.request(source, message, () => Session.prototype.dispatchAgentTimelineMessage.call(session, message, source));
    return nodeFrames.at(-1).message.payload.subscriptionId;
  }
  const nodeA = await nodeObserve(modern, "node-a"), nodeB = await nodeObserve(modern, "node-b");
  assert.equal(delivery.sourceRegistrationCount(modern), 2);
  const nodeLegacy = await nodeObserve(legacy, "node-legacy");
  await nodeObserve(legacy, "node-empty", []);
  assert.equal(delivery.sourceRegistrationCount(legacy), 1, "legacy events share a replacement slot");
  async function nodeRelease(source, id) {
    const request = { type: "subscription.release.request", requestId: "release", subscriptionId: id };
    await delivery.request(source, request, () => delivery.release(id));
  }
  await nodeRelease(stranger, nodeA); assert.equal(delivery.sourceRegistrationCount(modern), 2);
  const checkout = new CheckoutSession({ logger, host: { emit: (message) => session.emitSubscribedEvent(message) } });
  async function snapshot(cwd) {
    const currentBranch = await git(cwd, ["branch", "--show-current"]);
    return { git: { isGit: true, repoRoot: cwd, mainRepoRoot: cwd === linked ? repo : null,
      currentBranch, isDirty: (await git(cwd, ["status", "--porcelain"])).length > 0,
      baseRef: null, aheadBehind: null, upstreamRef: null, upstreamState: "none", hasRemote: false, remoteUrl: null, isPaseoOwnedWorktree: false },
    forge: { forge: "github", featuresEnabled: false, authState: "no_remote", pullRequest: null, error: null } };
  }
  const mainSnapshot = await snapshot(repo);
  nodeFrames.length = 0;
  checkout.emitStatusUpdate(repo, mainSnapshot);
  assert.equal(nodeFrames.length, 3); // both modern owners, one legacy implicit event
  assert.deepEqual(nodeFrames.filter((f) => f.source === modern).map((f) => f.message.payload.subscriptionId).sort(), [nodeA, nodeB].sort());
  assert.equal(nodeFrames.find((f) => f.source === legacy).message.payload.subscriptionId, undefined);
  checkout.emitStatusUpdate(repo, mainSnapshot); assert.equal(nodeFrames.length, 3, "unchanged status is deduplicated");
  await nodeRelease(modern, nodeA); await nodeRelease(legacy, nodeLegacy);
  nodeFrames.length = 0;
  checkout.emitStatusUpdate(repo, { ...mainSnapshot, git: { ...mainSnapshot.git, currentBranch: "updated" } });
  assert.equal(nodeFrames.length, 2);
  assert.equal(nodeFrames.find((f) => f.source === modern).message.payload.subscriptionId, nodeB);
  await delivery.close(); delivery = null;

  stage = "isolated-daemon-and-strict-sdk";
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  daemon = spawn(binary, ["--home", home, "--listen", "127.0.0.1:0", "--unix-socket", join(home, "local.sock"), "--worker-threads", "4"],
    { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home } });
  exited = once(daemon, "exit");
  const lines = createInterface({ input: daemon.stdout });
  const ready = await deadline(Promise.race([once(lines, "line").then(([line]) => JSON.parse(line)), exited.then(() => { throw new Error("early exit"); })]));
  assert.equal(ready.event, "listening"); assert.match(ready.address, /^127\.0\.0\.1:\d+$/); assert.notEqual(ready.address, "127.0.0.1:6767");
  async function sdk(unix = false, modern = true) {
    const raw = [], listeners = new Set();
    let transport, helloOwned;
    const client = new DaemonClient({ url: `ws://${ready.address}`, clientId: "checkout-status-oracle", clientType: "cli", localCredential: () => token,
      capabilities: { [CLIENT_CAPS.ownedSubscriptions]: modern }, logger, reconnect: { enabled: false }, livenessHeartbeat: false,
      webSocketFactory: (url) => {
        const socket = new WebSocket(unix ? `ws+unix://${join(home, "local.sock")}:/` : url);
        transport = socket;
        const send = socket.send.bind(socket);
        socket.send = (data, ...options) => {
          if (typeof data === "string") {
            const wrapped = JSON.parse(data);
            if (wrapped.type === "hello") helloOwned = wrapped.capabilities?.owned_subscriptions;
          }
          return send(data, ...options);
        };
        socket.on("message", (data, binary) => {
          try {
            assert.equal(binary, false);
            const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString())); schemaFrames++;
            if (wrapped.type === "session") {
              raw.push(wrapped.message);
              if (wrapped.message.type === "checkout_status_update") statusFrames++;
              for (const listener of listeners) listener(wrapped.message);
            }
          } catch { wireFailure = true; socket.terminate(); }
        });
        return socket;
      } });
    clients.push(client); await deadline(client.connect());
    assert.equal(helloOwned, modern);
    assert.equal(client.getLastServerInfoMessage().features.ownedSubscriptions, true);
    return { client, raw, listeners, send: (message) => {
      transport.send(JSON.stringify({ type: "session", message: schemas.SessionInboundMessageSchema.parse(message) }));
    } };
  }
  stage = "sdk-connect-tcp-unix";
  const a = await sdk(), b = await sdk(true), healthy = await sdk();
  stage = "create-workspaces";
  const workspaces = [];
  for (const cwd of [repo, sub, linked]) {
    const result = await deadline(healthy.client.createWorkspace({ source: { kind: "directory", path: cwd } }));
    assert.equal(result.error, null); workspaces.push(result.workspace.id);
  }
  assert.equal(a.raw.filter((f) => f.type === "checkout_status_update").length, 0);
  async function observe(peer, requestId) {
    // Check acknowledgements and replay over schema-validated frames.
    // The legacy client below uses observeEvents with the capability off.
    const values = [];
    peer.send({ type: "session.events.set_subscription.request", requestId, events: ["checkout_status_update"] });
    stage = `subscribe-${requestId}-ack`;
    await until(() => peer.raw.some((m) => m.type === "session.events.set_subscription.response" && m.payload.requestId === requestId));
    const ack = peer.raw.find((m) => m.type === "session.events.set_subscription.response" && m.payload.requestId === requestId).payload;
    const listener = (message) => {
      if (message.type === "checkout_status_update" && message.payload.subscriptionId === ack.subscriptionId) values.push(message.payload);
    };
    // Replay may already have arrived in the same websocket batch as the ACK.
    for (const message of peer.raw) listener(message);
    peer.listeners.add(listener);
    let released = false;
    const handle = { release: async () => {
      if (released) return;
      released = true;
      const releaseId = `release-${requestId}`;
      peer.send({ type: "subscription.release.request", requestId: releaseId, subscriptionId: ack.subscriptionId });
      await until(() => peer.raw.some((m) => m.type === "subscription.release.response" && m.payload.requestId === releaseId));
      peer.listeners.delete(listener);
    } };
    handles.push(handle);
    stage = `subscribe-${requestId}-replay`;
    await until(() => values.length >= 3);
    const ackIndex = peer.raw.findIndex((f) => f.type === "session.events.set_subscription.response" && f.payload.subscriptionId === ack.subscriptionId);
    const firstIndex = peer.raw.findIndex((f) => f.type === "checkout_status_update" && f.payload.subscriptionId === ack.subscriptionId);
    assert.ok(ackIndex >= 0 && ackIndex < firstIndex, "owner ACK must precede replay");
    assert.ok(values.every((v) => v.subscriptionId === ack.subscriptionId));
    return { handle, values, id: ack.subscriptionId };
  }
  stage = "subscribe-initial-replay";
  const one = await observe(a, "a"), two = await observe(a, "a-second"), three = await observe(b, "unix");
  assert.equal(one.values.length, 3);
  assert.equal(two.values.length, 3);
  assert.equal(three.values.length, 3);
  async function compare(values) {
    for (const actual of values) {
      const snap = await snapshot(actual.cwd === sub ? repo : actual.cwd);
      let expected;
      const controller = new CheckoutSession({ logger, host: { emit: (message) => { expected = schemas.SessionOutboundMessageSchema.parse(message).payload; } } });
      controller.emitStatusUpdate(actual.cwd, snap);
      // Rust status is local-only: compare the common non-remote status fields.
      for (const key of ["cwd", "requestId", "isGit", "repoRoot", "mainRepoRoot", "currentBranch", "isDirty", "baseRef", "aheadBehind", "upstreamRef", "upstreamState", "aheadOfOrigin", "behindOfOrigin", "hasRemote", "remoteUrl", "isPaseoOwnedWorktree", "error"])
        assert.deepEqual(actual[key], expected[key], `status field ${key}`);
      comparisons++;
    }
  }
  stage = "status-projection-compare";
  await compare(one.values);
  stage = "release-and-rename-live";
  await deadline(one.handle.release());
  const oldOne = one.values.length;
  assert.equal((await healthy.client.renameBranch({ cwd: sub, branch: "renamed" })).success, true);
  await until(() => two.values.filter((v) => v.currentBranch === "renamed").length === 2 && three.values.filter((v) => v.currentBranch === "renamed").length === 2);
  assert.equal(one.values.length, oldOne);
  await compare(two.values.filter((v) => v.currentBranch === "renamed"));
  stage = "verify-durable-alias-branches";
  await until(async () => {
    const records = JSON.parse(await readFile(join(home, "projects/workspaces.json"), "utf8"));
    return records.filter((r) => r.cwd === repo || r.cwd === sub).every((r) => r.branch === "renamed");
  });
  stage = "linked-worktree-update";
  assert.equal((await healthy.client.renameBranch({ cwd: linked, branch: "side-renamed" })).success, true);
  await until(() => two.values.some((v) => v.currentBranch === "side-renamed") && three.values.some((v) => v.currentBranch === "side-renamed"));
  await compare(two.values.filter((v) => v.currentBranch === "side-renamed"));
  stage = "last-release-and-no-demand";
  await deadline(two.handle.release()); await deadline(three.handle.release());
  const counts = [two.values.length, three.values.length];
  assert.equal((await healthy.client.renameBranch({ cwd: repo, branch: "offline" })).success, true);
  await pause(700); assert.deepEqual([two.values.length, three.values.length], counts);
  const persisted = JSON.parse(await readFile(join(home, "projects/workspaces.json"), "utf8"));
  assert.ok(persisted.filter((r) => r.cwd === repo || r.cwd === sub).every((r) => r.branch === "renamed"), "zero demand retires branch sink too");
  await deadline(b.client.close());
  stage = "unix-reconnect";
  const reconnect = await sdk(true);
  const resumed = await observe(reconnect, "reconnect");
  assert.equal(resumed.values.filter((v) => v.currentBranch === "offline").length, 2);
  await compare(resumed.values);
  await deadline(resumed.handle.release());
  stage = "legacy-implicit-update";
  const legacyPeer = await sdk(false, false);
  const legacyValues = [];
  const legacyHandle = legacyPeer.client.observeEvents(["checkout_status_update"], { requestId: "legacy-sdk" });
  handles.push(legacyHandle);
  legacyHandle.subscribe({ update: (message) => legacyValues.push(message.payload) });
  await deadline(legacyHandle.ready);
  await until(() => legacyValues.length === 3);
  assert.ok(legacyPeer.raw.filter((f) => f.type === "checkout_status_update").every((f) => !f.payload.subscriptionId));
  await deadline(legacyHandle.release());
  stage = "shutdown";
  assert.equal(wireFailure, false);
  for (const handle of handles) await deadline(handle.release());
  for (const client of clients) await deadline(client.close());
  daemon.kill("SIGTERM"); const [code, signal] = await deadline(exited); assert.equal(code, 0); assert.equal(signal, null);
  const result = { baseline: "0.18.2", passed: true, full_owned_subscriptions_advertised: true, sdk_modern_observe_events_auto_negotiation_verified: false, clients: clients.length, tcp_clients: 3, unix_clients: 2,
    schema_checked_json_frames: schemaFrames, status_update_frames: statusFrames, node_controller_frames: controllerFrames, status_comparisons: comparisons,
    checks: ["actual-session-event-handler", "actual-session-delivery", "actual-checkout-controller", "wire-snake-case-capability", "strict-sdk-legacy-observe-events", "schema-modern-controls-on-sdk-transport", "owner-tags", "ack-before-replay", "multiple-modern-owners", "legacy-replacement-and-implicit-events", "wrong-source-release-isolation", "unchanged-dedup", "canonical-aliases", "linked-worktree-independence", "mutation-live-update", "durable-branch-convergence", "zero-demand-retirement", "unix-reconnect", "clean-shutdown"],
    scope: "Node real event-handler/SessionDelivery/CheckoutSession with adapter snapshots from temporary local Git; strict v0.18.2 SDK legacy observeEvents plus RPCs; modern controls use official schemas over SDK-authenticated TCP/Unix transports with ownedSubscriptions enabled. Verifies durable branch files. Excludes Node watcher/forge runtime, directory wire deltas, SDK modern observeEvents auto-negotiation, other modern subscription families, official UI/Relay, long-load/performance/RSS acceptance." };
  await writeFile(resultPath, JSON.stringify(result, null, 2) + "\n");
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  const line = String(error?.stack ?? "").match(/rp-3a-checkout-status-oracle\.mjs:(\d+):/)?.[1] ?? "unknown";
  console.error(`Checkout status oracle failed: stage=${stage}, line=${line}, kind=${error?.name ?? "unknown"}`);
  process.exitCode = 1;
} finally {
  for (const handle of handles) await deadline(handle.release(), 2000).catch(() => {});
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  await delivery?.close().catch(() => {});
  if (daemon && daemon.exitCode === null && daemon.signalCode === null) {
    daemon.kill("SIGTERM"); try { await deadline(exited); } catch { daemon.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
