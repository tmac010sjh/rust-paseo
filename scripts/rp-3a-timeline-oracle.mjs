#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md. Isolated temporary daemon only.
// Loads the installed v0.18.2 SDK/schema read-only. Never connects to port 6767.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";

const oracleRoot = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2] ?? "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon";
const deadline = (work, ms = 20000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const home = await mkdtemp(join(tmpdir(), "rp-3a-timeline-oracle-"));
const sockets = new Set();
const clients = new Set();
let child;
let exited;
let stage = "load-oracle";
try {
  const pkg = JSON.parse(await readFile(join(oracleRoot, "protocol/package.json"), "utf8"));
  assert.equal(pkg.version, "0.18.2");
  const schemas = await import(pathToFileURL(join(oracleRoot, "protocol/dist/messages.js")).href);
  const { DaemonClient } = await import(pathToFileURL(join(oracleRoot, "client/dist/daemon-client.js")).href);
  const require = createRequire(join(oracleRoot, "client/package.json"));
  const WebSocket = require("ws");
  // Synthetic, temporary credential; neither it nor the hello is ever logged.
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  stage = "start-isolated-daemon";
  child = spawn(binary, ["--home", home, "--listen", "127.0.0.1:0", "--worker-threads", "4"], { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home } });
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
  let validatedFrames = 0;
  function inbox(socket) {
    const pending = [];
    const queue = [];
    socket.on("message", (data) => {
      const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
      validatedFrames++;
      const message = wrapped.message;
      if (pending.length) pending.shift()(message);
      else queue.push(message);
    });
    return () => deadline(queue.length ? Promise.resolve(queue.shift()) : new Promise((resolve) => pending.push(resolve)));
  }
  async function rawClient() {
    const socket = new WebSocket(url);
    sockets.add(socket);
    const next = inbox(socket);
    await deadline(once(socket, "open"));
    socket.send(JSON.stringify({ type: "hello", clientId: "oracle-seed", clientType: "cli", protocolVersion: 1, auth: { kind: "localCredential", token } }));
    assert.equal((await next()).type, "status");
    return { socket, call: async (message) => {
      schemas.WSInboundMessageSchema.parse({ type: "session", message });
      socket.send(JSON.stringify({ type: "session", message }));
      const result = await next();
      assert.notEqual(result.type, "rpc_error");
      return result;
    } };
  }
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  const timelineRequests = [];
  let sdkValidatedFrames = 0;
  async function sdk() {
    const client = new DaemonClient({ url, clientId: "oracle-sdk", clientType: "cli", localCredential: () => token, webSocketFactory: (address) => {
      const socket = new WebSocket(address);
      socket.on("message", (data) => {
        schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
        sdkValidatedFrames++;
      });
      const send = socket.send.bind(socket);
      socket.send = (data, ...args) => {
        const wrapped = JSON.parse(data.toString());
        if (wrapped.type === "session" && wrapped.message.type === "fetch_agent_timeline_request") timelineRequests.push(wrapped.message);
        return send(data, ...args);
      };
      return socket;
    }, logger, reconnect: { enabled: false }, livenessHeartbeat: false });
    clients.add(client);
    await deadline(client.connect());
    return client;
  }
  stage = "schema-checked-agent-seed";
  const seed = await rawClient();
  const agentId = "00000000-0000-4000-8000-000000000321";
  const created = await seed.call({ type: "agent.create.request", requestId: "create", agentId, config: { provider: "pi", cwd: home } });
  assert.equal(created.type, "agent.create.response");
  const projectionAgent = "00000000-0000-4000-8000-000000000322";
  const turnAgent = "00000000-0000-4000-8000-000000000323";
  const fixtures = JSON.parse(await readFile(new URL("../crates/paseo-daemon/fixtures/projection-cases.json", import.meta.url), "utf8"));
  // Seed canonical provider history before its first read; the daemon owns all
  // subsequent reads/appends. Only the isolated temporary home is touched.
  for (const [id, fixture] of [[projectionAgent, fixtures[0]], [turnAgent, fixtures[2]]]) {
    await seed.call({ type: "agent.create.request", requestId: `create-${id}`, agentId: id, config: { provider: "pi", cwd: home } });
    const rows = fixture.rows.map((row, index) => ({ ...row, seq: index + 1, provider: "pi", timestamp: "2026-12-09T00:00:00Z" }));
    await mkdir(join(home, "timelines"), { recursive: true });
    await writeFile(join(home, "timelines", `${id}.jsonl`), rows.map((row) => JSON.stringify(row) + "\n").join(""));
  }
  seed.socket.close();
  stage = "sdk-subscribe-and-append";
  const client = await sdk();
  const stream = client.observeTimeline([agentId]);
  const ack = await deadline(stream.ready);
  assert.deepEqual(ack.agentIds, [agentId]);
  const received = [];
  let deliver;
  const delivered = new Promise((resolve) => { deliver = resolve; });
  stream.subscribe({ snapshot() {}, update(message) {
    if (message.type === "agent_stream") {
      received.push(message.payload);
      if (received.length === 8) deliver();
    }
  } });
  let last;
  for (let n = 1; n <= 8; n++) {
    last = await deadline(client.appendAgentTimelineItem(agentId, { type: "plugin", id: `row-${n}`, kind: "oracle", version: 1, data: { n } }));
    assert.equal(last.seq, n);
  }
  await deadline(delivered);
  assert.deepEqual(received.map((row) => row.seq), [1, 2, 3, 4, 5, 6, 7, 8]);
  assert.deepEqual(received.map((row) => row.event.item.data.n), [1, 2, 3, 4, 5, 6, 7, 8]);
  const page = await deadline(client.fetchAgentTimeline(agentId, { projection: "canonical", limit: 8 }));
  assert.deepEqual(page.entries.map((row) => row.seqStart), [1, 2, 3, 4, 5, 6, 7, 8]);
  stage = "sdk-default-projection-and-whole-turns";
  const defaultPage = await deadline(client.fetchAgentTimeline(projectionAgent));
  assert.equal(defaultPage.projection, "projected");
  assert.deepEqual(defaultPage.entries.map((row) => row.seqStart), [1, 2, 3, 4, 8]);
  assert.deepEqual(defaultPage.entries[1].sourceSeqRanges, [{ startSeq: 2, endSeq: 2 }, { startSeq: 5, endSeq: 5 }, { startSeq: 7, endSeq: 7 }]);
  const zeroPage = await deadline(client.fetchAgentTimeline(projectionAgent, { limit: 0 }));
  assert.deepEqual(zeroPage.entries, defaultPage.entries);
  assert.equal(timelineRequests.at(-1).limit, 0);
  const small = await deadline(client.fetchAgentTimeline(projectionAgent, { cursor: { epoch: defaultPage.epoch, seq: 1 }, limit: 1 }));
  assert.equal(small.entries[0].seqEnd, 7);
  assert.equal(small.endCursor.seq, 2);
  const whole = await deadline(client.fetchAgentTimeline(turnAgent, { limit: 1, wholeTurns: true, mergeWindow: true }));
  assert.deepEqual(whole.entries.map((row) => row.seqStart), [9, 10]);
  assert.equal(whole.mergeWindow, true);
  const before = await deadline(client.fetchAgentTimeline(turnAgent, { direction: "before", cursor: { epoch: whole.epoch, seq: 4 }, limit: 1, wholeTurns: true }));
  assert.deepEqual(before.entries.map((row) => row.seqStart), [1, 2, 3, 4, 5]);
  assert.equal(before.endCursor.seq, 5);
  assert.equal(timelineRequests.filter((request) => request.wholeTurns === true).length, 2);
  assert.equal(Object.hasOwn(timelineRequests.find((request) => request.agentId === projectionAgent), "projection"), false);
  await deadline(stream.release());
  await deadline(client.close());
  clients.delete(client);
  // Commit while the observer is disconnected, including an identity update
  // whose old anchor precedes the reconnect cursor.
  stage = "append-while-disconnected";
  const offline = await rawClient();
  const appended = await offline.call({ type: "agent.timeline.append.request", requestId: "offline-9", agentId, item: { type: "plugin", id: "row-1", kind: "oracle", version: 2, data: { n: 9 } } });
  assert.equal(appended.payload.seq, 9);
  offline.socket.close();
  stage = "sdk-reconnect-and-replay";
  const restarted = await sdk();
  const observation = restarted.observeTimeline([agentId], { cursors: { [agentId]: { epoch: last.epoch, seq: last.seq } } });
  stage = "sdk-reconnect-freshness-behind";
  const current = await deadline(observation.ready);
  assert.equal(current.timelines[agentId], "behind");
  stage = "sdk-reconnect-default-projected-replay";
  const replay = await deadline(restarted.fetchAgentTimeline(agentId, { cursor: { epoch: last.epoch, seq: last.seq }, limit: 1 }));
  assert.equal(replay.projection, "projected");
  assert.equal(replay.entries[0].provider, "plugin");
  assert.deepEqual(replay.entries.map((row) => row.seqStart), [1]);
  assert.equal(replay.entries[0].seqEnd, 9);
  assert.deepEqual(replay.entries[0].sourceSeqRanges, [{ startSeq: 1, endSeq: 1 }, { startSeq: 9, endSeq: 9 }]);
  assert.equal(replay.endCursor.seq, 9);
  assert.equal(replay.reset, false);
  stage = "sdk-reconnect-canonical-replay";
  const canonicalReplay = await deadline(restarted.fetchAgentTimeline(agentId, { projection: "canonical", cursor: last, limit: 1 }));
  assert.equal(canonicalReplay.entries[0].provider, "plugin");
  assert.deepEqual(canonicalReplay.entries.map((row) => row.seqStart), [9]);
  await deadline(observation.release());
  stage = "sdk-reconnect-freshness-current";
  const fresh = restarted.observeTimeline([agentId], { cursors: { [agentId]: replay.endCursor } });
  assert.equal((await deadline(fresh.ready)).timelines[agentId], "current");
  stage = "sdk-reconnect-live-delivery";
  let resolveLive;
  const nextLive = new Promise((resolve) => { resolveLive = resolve; });
  fresh.subscribe({ snapshot() {}, update(message) { if (message.type === "agent_stream") resolveLive(message.payload); } });
  const next = await deadline(restarted.appendAgentTimelineItem(agentId, { type: "plugin", id: "row-10", kind: "oracle", version: 1, data: { n: 10 } }));
  assert.equal(next.seq, 10);
  assert.equal((await deadline(nextLive)).seq, 10);
  await deadline(fresh.release());
  await deadline(restarted.close());
  clients.delete(restarted);
  stage = "verify-persistence-and-shutdown";
  const rows = (await readFile(join(home, "timelines", `${agentId}.jsonl`), "utf8")).trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(rows.map((row) => row.seq), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0);
  assert.equal(signal, null);
  console.log(JSON.stringify({ baseline: pkg.version, passed: true, schema_checked_seed_frames: validatedFrames, schema_checked_sdk_frames: sdkValidatedFrames, sdk_live_rows: received.length + 1, persisted_live_agent_rows: rows.length, seeded_projection_rows: fixtures[0].rows.length + fixtures[2].rows.length, sdk_default_projected_rows: defaultPage.entries.length, sdk_zero_limit_rows: zeroPage.entries.length, sdk_whole_turn_requests_on_wire: timelineRequests.filter((request) => request.wholeTurns === true).length, sdk_reconnect_replay_rows: replay.entries.length, scope: "real v0.18.2 strict DaemonClient; default projected, wholeTurns actually sent, mergeWindow, discontiguous lifecycle coverage, canonical extension, selective subscriptions, stale/current freshness, disconnected append, projected replay and reconnected live delivery; isolated Rust binary, no provider, official UI or Node daemon performance baseline" }, null, 2));
} catch {
  // Never print SDK exceptions: errors may include an outbound hello/config.
  console.error(`Timeline Oracle failed at ${stage}`);
  process.exitCode = 1;
} finally {
  for (const socket of sockets) socket.terminate();
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    await deadline(exited, 3000).catch(async () => { child.kill("SIGKILL"); await deadline(exited, 2000).catch(() => {}); });
  }
  await rm(home, { recursive: true, force: true });
}
