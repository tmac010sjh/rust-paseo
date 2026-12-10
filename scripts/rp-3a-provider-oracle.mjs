#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md. Real SDK + real offline subprocesses only.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { chmod, mkdtemp, readFile, rm, writeFile, access } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";

const root = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2] ?? "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon";
function deadline(work, ms = 20000) {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
}
const home = await mkdtemp(join(tmpdir(), "rp-3a-provider-oracle-"));
const sockets = new Set();
let child, exited, client, stage = "load-oracle";
try {
  const pkg = JSON.parse(await readFile(join(root, "protocol/package.json"), "utf8"));
  assert.equal(pkg.version, "0.18.2");
  const schemas = await import(pathToFileURL(join(root, "protocol/dist/messages.js")).href);
  const { DaemonClient } = await import(pathToFileURL(join(root, "client/dist/daemon-client.js")).href);
  const require = createRequire(join(root, "client/package.json"));
  const WebSocket = require("ws");
  const peer = await readFile(new URL("../crates/paseo-daemon/tests/fixtures/provider_peer.py", import.meta.url));
  const providers = ["pi", "claude", "codex"];
  const args = ["--home", home, "--listen", "127.0.0.1:0", "--worker-threads", "4"];
  for (const provider of providers) {
    const executable = join(home, `${provider}-peer`);
    await writeFile(executable, peer, { mode: 0o700 });
    await chmod(executable, 0o700);
    args.push(`--${provider}-binary`, executable);
  }
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  const logPath = join(home, "peer.jsonl");
  stage = "start-isolated-daemon";
  child = spawn(binary, args, { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home, DAEMON_PEER_LOG: logPath } });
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
  const url = `ws://${ready.address}`;
  let schemaFrames = 0;
  function socket(address) {
    const ws = new WebSocket(address);
    sockets.add(ws);
    ws.on("message", (data) => {
      schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
      schemaFrames++;
    });
    return ws;
  }
  stage = "seed-agents";
  const seed = socket(url);
  await deadline(once(seed, "open"));
  let next = once(seed, "message");
  seed.send(JSON.stringify({ type: "hello", clientId: "provider-seed", clientType: "cli", protocolVersion: 1, auth: { kind: "localCredential", token } }));
  await deadline(next);
  const ids = {};
  for (const [index, provider] of providers.entries()) {
    const agentId = `00000000-0000-4000-8000-00000000050${index}`;
    ids[provider] = agentId;
    const message = { type: "agent.create.request", requestId: provider, agentId, config: { provider, cwd: home } };
    schemas.WSInboundMessageSchema.parse({ type: "session", message });
    next = once(seed, "message");
    seed.send(JSON.stringify({ type: "session", message }));
    const [data] = await deadline(next);
    assert.equal(JSON.parse(data.toString()).message.type, "agent.create.response");
  }
  seed.close();
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  client = new DaemonClient({ url, clientId: "provider-sdk", clientType: "cli", localCredential: () => token, webSocketFactory: socket, logger, reconnect: { enabled: false }, livenessHeartbeat: false });
  await deadline(client.connect());
  const observation = client.observeTimeline(Object.values(ids));
  await deadline(observation.ready);
  const events = [];
  const waiters = [];
  observation.subscribe({ snapshot() {}, update(message) {
    if (message.type !== "agent_stream") return;
    events.push(message.payload);
    for (const waiter of waiters) {
      if (waiter.matches(message.payload)) waiter.resolve(message.payload);
    }
  } });
  function waitFor(agentId, matches) {
    return deadline(new Promise((resolve) => { waiters.push({ matches: (row) => row.agentId === agentId && matches(row.event), resolve }); }));
  }
  let persistedRows = 0;
  for (const provider of providers) {
    const agentId = ids[provider];
    stage = `${provider}-sdk-send-and-complete`;
    const completed = waitFor(agentId, (event) => event.type === "turn_completed");
    await deadline(client.sendAgentMessage(agentId, "offline oracle echo", { messageId: "first" }));
    await completed;
    const before = (await readFile(logPath, "utf8")).trim().split("\n").map(JSON.parse).filter((row) => row.kind === "prompt").length;
    stage = `${provider}-sdk-deduplicate`;
    await deadline(client.sendAgentMessage(agentId, "offline oracle echo", { messageId: "first" }));
    assert.equal((await readFile(logPath, "utf8")).trim().split("\n").map(JSON.parse).filter((row) => row.kind === "prompt").length, before);
    const page = await deadline(client.fetchAgentTimeline(agentId, { projection: "canonical" }));
    assert.deepEqual(page.entries.map((entry) => entry.seqStart), [1, 2]);
    assert.deepEqual(page.entries.map((entry) => entry.item.type), ["user_message", "assistant_message"]);
    assert.equal(page.entries[1].item.text, "offline oracle echo");
    stage = `${provider}-sdk-cancel`;
    const running = waitFor(agentId, (event) => event.type === "timeline" && event.item.type === "assistant_message" && event.item.text === "ready");
    await deadline(client.sendAgentMessage(agentId, "hang", { messageId: "canceled" }));
    await running;
    const canceled = waitFor(agentId, (event) => event.type === "turn_canceled");
    await deadline(client.cancelAgent(agentId));
    await canceled;
    const snapshot = await deadline(client.fetchAgent(agentId));
    assert.equal(snapshot.agent.status, "idle");
    const rows = (await readFile(join(home, "timelines", `${agentId}.jsonl`), "utf8")).trim().split("\n").map(JSON.parse);
    assert.deepEqual(rows.map((row) => row.seq), [1, 2, 3, 4]);
    persistedRows += rows.length;
  }
  stage = "release-and-reap";
  await deadline(observation.release());
  await deadline(client.close());
  client = null;
  const processLog = (await readFile(logPath, "utf8")).trim().split("\n").map(JSON.parse);
  const pids = processLog.filter((row) => ["spawn", "descendant"].includes(row.kind));
  for (const row of pids) {
    const exists = await access(`/proc/${row.pid}`).then(() => true, () => false);
    assert.equal(exists, false);
  }
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0);
  assert.equal(signal, null);
  console.log(JSON.stringify({ baseline: pkg.version, passed: true, providers, schema_checked_frames: schemaFrames, sdk_completed_turns: events.filter((row) => row.event.type === "turn_completed").length, sdk_canceled_turns: events.filter((row) => row.event.type === "turn_canceled").length, persisted_rows: persistedRows, provider_processes: processLog.filter((row) => row.kind === "spawn").length, descendant_processes: processLog.filter((row) => row.kind === "descendant").length, all_logged_processes_reaped: true, scope: "real v0.18.2 strict DaemonClient and Rust daemon binary; pi/claude/codex adapters using real offline protocol peer processes; no online model, official UI, Node daemon benchmark, or production home" }, null, 2));
} catch {
  // SDK failures can include hello or environment data. Report only our stage.
  console.error(`Provider Oracle failed at ${stage}`);
  process.exitCode = 1;
} finally {
  for (const ws of sockets) ws.terminate();
  if (client) await deadline(client.close(), 2000).catch(() => {});
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    await deadline(exited, 5000).catch(async () => { child.kill("SIGKILL"); await deadline(exited, 2000).catch(() => {}); });
  }
  await rm(home, { recursive: true, force: true });
}
