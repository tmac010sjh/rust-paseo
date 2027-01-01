#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, round 32. Temporary home/port only.
// The installed v0.18.2 SDK, controller and ownership code remain read-only.
import { pollUntil } from "./rp-3a-poll.mjs";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join, relative, isAbsolute } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const oracleRoot = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2] ?? "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon";
const deadline = (work, ms = 20000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const until = (predicate) => pollUntil(predicate, 20000);
const exists = async (path) => { try { await access(path); return true; } catch { return false; } };
const within = (parent, path) => {
  const rest = relative(parent, path);
  return rest === "" || (!isAbsolute(rest) && rest !== ".." && !rest.startsWith("../"));
};
const home = await mkdtemp(join(tmpdir(), "rp-3a-terminal-collection-"));
const clients = [], observations = [], trees = [];
let child, exited, stage = "load-oracle", wireFailure = false;
let controller, delivery;
try {
  for (const name of ["protocol", "client", "server"]) {
    assert.equal(JSON.parse(await readFile(join(oracleRoot, name, "package.json"), "utf8")).version, "0.18.2");
  }
  const load = (name, file) => import(pathToFileURL(join(oracleRoot, name, "dist", file)).href);
  const [schemas, { DaemonClient }, { TerminalSessionController }, { SessionDelivery }] = await Promise.all([
    load("protocol", "messages.js"), load("client", "daemon-client.js"),
    load("server", "server/terminal/terminal-session-controller.js"),
    load("server", "server/server/session/owned-subscriptions/index.js"),
  ]);
  const require = createRequire(join(oracleRoot, "client/package.json"));
  const WebSocket = require("ws");
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  const cwd = join(home, "workspace"), nested = join(cwd, "nested");
  await mkdir(nested, { recursive: true });

  // Independent Node controller probes use a memory-only manager fixture. This
  // executes the actual v0.18.2 filter/ownership code without Node PTY workers.
  stage = "node-controller-filter-and-slot-oracle";
  let sessions = [], roots = [cwd], controllerFrames = [];
  const listeners = new Set();
  const source = {};
  const manager = {
    listDirectories: () => [...new Set(sessions.map((session) => session.cwd))],
    getTerminals: async (path, options) => sessions.filter((session) => within(path, session.cwd)
      && (options?.workspaceId === undefined || session.workspaceId === options.workspaceId)),
    subscribeTerminalsChanged: (listener) => { listeners.add(listener); return () => listeners.delete(listener); },
  };
  delivery = new SessionDelivery((_source, message) => { controllerFrames.push(schemas.SessionOutboundMessageSchema.parse(message)); });
  controller = new TerminalSessionController({ terminalManager: manager, emit: (message) => controllerFrames.push(message),
    hasBinaryChannel: () => false, isPathWithinRoot: within, sessionLogger: logger, listTerminalWorkspaceRoots: async () => roots });
  const dispatchNode = async (message) => {
    schemas.SessionInboundMessageSchema.parse(message);
    await delivery.request(source, message, () => controller.dispatch(message, delivery));
  };
  const nodeSnapshot = async (query) => {
    controllerFrames = [];
    await dispatchNode({ type: "subscribe_terminals_request", requestId: "node-probe", ...query });
    assert.equal(controllerFrames.length, 1);
    return controllerFrames[0].payload;
  };
  const nodeTerminal = (id, path, workspaceId) => ({ id, cwd: path, workspaceId, name: "PTY", getTitle: () => undefined, getActivity: () => null });
  sessions = [nodeTerminal("root", cwd, "root-workspace"), nodeTerminal("nested", nested, "root-workspace")];
  const nodeRootBefore = await nodeSnapshot({ cwd });
  assert.deepEqual(nodeRootBefore.terminals.map((terminal) => terminal.id), ["root", "nested"]);
  assert.ok(nodeRootBefore.terminals.every((terminal) => !("cwd" in terminal)));
  assert.equal((await nodeSnapshot({ cwd, workspaceId: "other" })).terminals.length, 0);
  roots = [cwd, nested];
  const nodeRootAfter = await nodeSnapshot({ cwd });
  assert.deepEqual(nodeRootAfter.terminals.map((terminal) => terminal.id), ["root"]);
  assert.deepEqual((await nodeSnapshot({ cwd: nested })).terminals.map((terminal) => terminal.id), ["nested"]);
  const nodeGlobal = await nodeSnapshot({});
  assert.deepEqual(nodeGlobal.terminals.map((terminal) => terminal.cwd), [cwd, nested]);
  // Four distinct queries survive same-query replacement; exact cancellation
  // leaves the other three registrations in the actual Node ownership manager.
  assert.equal(delivery.sourceRegistrationCount(source), 4);
  await dispatchNode({ type: "unsubscribe_terminals_request", cwd, workspaceId: "other" });
  assert.equal(delivery.sourceRegistrationCount(source), 3);
  sessions = [];
  controllerFrames = [];
  await controller.handleTerminalsChanged({ cwd: nested });
  assert.equal(controllerFrames.length, 3);
  assert.ok(controllerFrames.every((frame) => frame.payload.terminals.length === 0 && !("requestId" in frame.payload)));
  await delivery.close(); controller.dispose();
  delivery = null; controller = null;

  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  stage = "start-isolated-rust-daemon";
  child = spawn(binary, ["--home", home, "--listen", "127.0.0.1:0", "--unix-socket", join(home, "local.sock"), "--worker-threads", "4"],
    { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home } });
  exited = once(child, "exit");
  const lines = createInterface({ input: child.stdout });
  const ready = await deadline(Promise.race([
    once(lines, "line").then(([line]) => JSON.parse(line)),
    once(child, "error").then(() => { throw new Error("spawn failed"); }),
    exited.then(() => { throw new Error("early exit"); }),
  ]));
  assert.equal(ready.event, "listening");
  assert.match(ready.address, /^127\.0\.0\.1:\d+$/);
  assert.notEqual(ready.address, "127.0.0.1:6767");
  let jsonFrames = 0, collectionFrames = 0, binaryFrames = 0, lifecycleUpdates = 0;
  const outgoing = [];
  async function sdk(unix = false) {
    // Keep the legacy subscription and release protocol under test even
    // when the server advertises the owned SDK implementation.
    let legacyHello = false;
    const client = new DaemonClient({ capabilities: { owned_subscriptions: false }, url: `ws://${ready.address}`, clientId: "terminal-collection-oracle", clientType: "cli", localCredential: () => token,
      logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
        const socket = new WebSocket(unix ? `ws+unix://${join(home, "local.sock") }:/` : url);
        const send = socket.send.bind(socket);
        socket.send = (data, ...options) => {
          if (typeof data === "string") {
            const wrapped = JSON.parse(data);
            if (wrapped.type === "hello") legacyHello = wrapped.capabilities?.owned_subscriptions === false;
            if (wrapped.type === "session") outgoing.push(wrapped.message);
          }
          return send(data, ...options);
        };
        socket.on("message", (data, isBinary) => {
          try {
            if (isBinary) { binaryFrames++; return; }
            const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
            jsonFrames++;
            if (wrapped.message?.type === "terminals_changed") collectionFrames++;
          } catch { wireFailure = true; socket.terminate(); }
        });
        return socket;
      } });
    clients.push(client);
    await deadline(client.connect());
    assert.equal(client.getLastServerInfoMessage().features.terminalCollection, true);
    assert.equal(client.getLastServerInfoMessage().features.ownedSubscriptions, true);
    assert.equal(legacyHello, true);
    return client;
  }
  const a = await sdk(), b = await sdk(true);
  const createdWorkspace = await deadline(a.createWorkspace({ source: { kind: "directory", path: cwd } }));
  assert.equal(createdWorkspace.error, null);
  const workspaceId = createdWorkspace.workspace.id;
  async function observe(client, query) {
    const frames = [], abort = new AbortController();
    const handle = client.observeTerminals({ ...query, signal: abort.signal });
    handle.subscribe({ snapshot: (payload) => frames.push(payload), update: (message) => {
      assert.equal(message.type, "terminals_changed"); frames.push(message.payload); lifecycleUpdates++;
    } });
    observations.push(handle);
    const first = await deadline(handle.ready);
    return { handle, frames, abort, first, last: () => frames.at(-1) };
  }
  const ids = (observation) => observation.last()?.terminals.map((terminal) => terminal.id).sort() ?? [];
  const waitIds = (observation, expected) => until(() => JSON.stringify(ids(observation)) === JSON.stringify([...expected].sort()));
  async function peer(label, path = cwd) {
    const peerReady = join(home, `${label}-ready.json`);
    const created = await deadline(a.createTerminal(path, label, undefined, { workspaceId, command: "/usr/bin/python3",
      args: [join(root, "crates/paseo-daemon/tests/fixtures/terminal_peer.py"), peerReady], size: { rows: 24, cols: 80 } }));
    assert.equal(created.error, null);
    let pids;
    await until(async () => { try { pids = JSON.parse(await readFile(peerReady, "utf8")); return true; } catch { return false; } });
    assert.equal(pids.home, join(home, "terminal-home"));
    trees.push(pids);
    return created.terminal.id;
  }
  const reaped = (pids) => until(async () => !await exists(`/proc/${pids.pid}`) && !await exists(`/proc/${pids.child}`));

  stage = "sdk-global-cwd-and-workspace-snapshots";
  const global = await observe(a, {}), scoped = await observe(b, { cwd });
  assert.deepEqual(global.first.terminals, []); assert.deepEqual(scoped.first.terminals, []);
  const natural = await peer("natural");
  await Promise.all([waitIds(global, [natural]), waitIds(scoped, [natural])]);
  assert.equal(global.last().terminals[0].cwd, cwd);
  assert.ok(!("cwd" in scoped.last().terminals[0]));
  assert.equal((await deadline(a.renameTerminal({ terminalId: natural, title: "SDK collection title" }))).success, true);
  await until(() => global.last().terminals[0]?.title === "SDK collection title" && scoped.last().terminals[0]?.title === "SDK collection title");
  const output = [], exits = [];
  const stream = a.observeTerminal(natural, (event) => output.push(Buffer.from(event.data)), { restore: { mode: "live" } });
  observations.push(stream);
  stream.subscribe({ snapshot() {}, update(message) { if (message.type === "terminal_stream_exit") exits.push(message); } });
  assert.equal((await deadline(stream.ready)).error, null);
  stage = "sdk-natural-exit-removes-active-collection-but-retains-final-capture";
  a.sendTerminalInput(natural, { type: "input", data: "exit\n" });
  await until(() => Buffer.concat(output).includes(Buffer.from("FINAL\n")) && exits.length === 1);
  await Promise.all([waitIds(global, []), waitIds(scoped, []), reaped(trees.at(-1))]);
  assert.deepEqual((await deadline(a.listTerminals())).terminals, []);
  assert.ok((await deadline(a.captureTerminal(natural))).lines.some((line) => line.includes("FINAL")));

  stage = "sdk-cancel-reconnect-kill-and-batch-close";
  scoped.abort.abort(); await deadline(scoped.handle.release());
  await deadline(b.close());
  const c = await sdk(true), byWorkspace = await observe(c, { workspaceId });
  assert.deepEqual(byWorkspace.first.terminals, []);
  const killed = await peer("killed");
  await Promise.all([waitIds(global, [killed]), waitIds(byWorkspace, [killed])]);
  assert.equal((await deadline(a.killTerminal(killed))).success, true);
  await Promise.all([waitIds(global, []), waitIds(byWorkspace, []), reaped(trees.at(-1))]);
  const closed = await peer("closed");
  await Promise.all([waitIds(global, [closed]), waitIds(byWorkspace, [closed])]);
  const batch = await deadline(a.closeItems({ terminalIds: [closed], agentIds: [] }));
  assert.equal(batch.terminals[0].success, true);
  await Promise.all([waitIds(global, []), waitIds(byWorkspace, []), reaped(trees.at(-1))]);

  stage = "sdk-nested-directory-controller-differential";
  const parentTerminal = await peer("parent");
  const nestedTerminal = await peer("nested", nested);
  const rootObservation = await observe(c, { cwd });
  await waitIds(rootObservation, [parentTerminal, nestedTerminal]);
  assert.equal(rootObservation.last().terminals.length, nodeRootBefore.terminals.length);
  const nestedWorkspace = await deadline(a.createWorkspace({ source: { kind: "directory", path: nested } }));
  assert.equal(nestedWorkspace.error, null);
  await waitIds(rootObservation, [parentTerminal]);
  assert.equal(rootObservation.last().terminals.length, nodeRootAfter.terminals.length);
  const nestedObservation = await observe(c, { cwd: nested });
  assert.deepEqual(ids(nestedObservation), [nestedTerminal]);
  // Incompatible cwd/workspace intersection uses a separate client because
  // legacy SDK listeners dispatch by cwd only, whereas server slots use pairs.
  const d = await sdk(), intersection = await observe(d, { cwd, workspaceId: nestedWorkspace.workspace.id });
  assert.deepEqual(intersection.first.terminals, []);
  await deadline(a.archiveWorkspace(nestedWorkspace.workspace.id));
  await Promise.all([waitIds(rootObservation, [parentTerminal, nestedTerminal]), waitIds(nestedObservation, [])]);
  const scopedUnsubscribesBefore = outgoing.filter((message) => message.type === "unsubscribe_terminals_request" && message.cwd === cwd).length;
  rootObservation.abort.abort(); await deadline(rootObservation.handle.release());
  await until(() => outgoing.filter((message) => message.type === "unsubscribe_terminals_request" && message.cwd === cwd).length > scopedUnsubscribesBefore);
  assert.ok(outgoing.some((message) => message.type === "unsubscribe_terminals_request" && message.cwd === cwd && message.workspaceId === undefined));
  // Exact cancellation leaves c's workspace slot active.
  assert.equal((await deadline(a.renameTerminal({ terminalId: parentTerminal, title: "workspace slot survived" }))).success, true);
  await until(() => byWorkspace.last().terminals.some((terminal) => terminal.id === parentTerminal && terminal.title === "workspace slot survived"));
  await until(() => intersection.last().terminals.length === 0);

  stage = "sdk-project-archive-removes-all-active-terminals";
  await deadline(a.removeProject(createdWorkspace.workspace.projectId));
  await Promise.all([waitIds(global, []), waitIds(byWorkspace, []), ...trees.map(reaped)]);
  assert.equal(wireFailure, false);
  for (const handle of observations) await deadline(handle.release());
  for (const client of clients) await deadline(client.close());
  stage = "shutdown";
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0); assert.equal(signal, null);
  console.log(JSON.stringify({ baseline: "0.18.2", passed: true, clients: clients.length, tcp_clients: 2, unix_clients: 2,
    schema_checked_json_frames: jsonFrames, collection_frames: collectionFrames, sdk_lifecycle_updates: lifecycleUpdates, binary_output_frames: binaryFrames,
    node_controller_queries: 5, node_controller_final_live_snapshots: 3, rust_nested_filter_comparisons: 2,
    terminal_processes: trees.length, process_tree_members_reaped: trees.length * 2,
    scope: "read-only Node TerminalSessionController + SessionDelivery memory-manager oracle for query slots, filtering and teardown; strict v0.18.2 DaemonClient over isolated TCP/Unix Rust daemon with real offline PTYs: global/cwd/workspace observe, create/rename/natural-exit/final-capture/kill/batch-close/project-archive, cancellation, reconnect and nested workspace metadata refresh; excludes Node PTY runtime, terminal activity/palette, ownedSubscriptions, full UI, load and performance" }, null, 2));
} catch (error) {
  const kind = error?.message === "deadline" ? "deadline" : error instanceof assert.AssertionError ? "assertion" : "sdk-or-setup";
  const location = String(error?.stack ?? "").match(/rp-3a-terminal-collection-oracle\.mjs:(\d+):(\d+)/);
  console.error(`Terminal collection Oracle failed at ${stage} (${kind}, script-line=${location?.[1] ?? "unknown"}, wire-failure=${wireFailure})`);
  process.exitCode = 1;
} finally {
  await delivery?.close().catch(() => {}); controller?.dispose();
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    try { await deadline(exited); } catch { child.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
