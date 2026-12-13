#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md. Explicit temporary home and port 0 only.
// The installed v0.18.2 SDK and binary codec are loaded read-only.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const oracleRoot = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2] ?? "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon";
const deadline = (work, ms = 20000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const until = (predicate) => deadline((async () => {
  while (!await predicate()) await new Promise((resolve) => setTimeout(resolve, 10));
})());
const exists = async (path) => { try { await access(path); return true; } catch { return false; } };
const home = await mkdtemp(join(tmpdir(), "rp-3a-terminal-oracle-"));
const clients = [];
let child, exited, stage = "load-oracle", wireFailureForReport = false;
try {
  for (const name of ["protocol", "client"]) {
    assert.equal(JSON.parse(await readFile(join(oracleRoot, name, "package.json"), "utf8")).version, "0.18.2");
  }
  const schemas = await import(pathToFileURL(join(oracleRoot, "protocol/dist/messages.js")).href);
  const wire = await import(pathToFileURL(join(oracleRoot, "protocol/dist/binary-frames/terminal.js")).href);
  const { DaemonClient } = await import(pathToFileURL(join(oracleRoot, "client/dist/daemon-client.js")).href);
  const require = createRequire(join(oracleRoot, "client/package.json"));
  const WebSocket = require("ws");
  const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
  const cwd = join(home, "workspace");
  await mkdir(cwd);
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
  const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
  let jsonFrames = 0, binaryFrames = 0, binaryInputFrames = 0, deliveredBytes = 0, wireFailure = false;
  async function sdk() {
    const client = new DaemonClient({ url: `ws://${ready.address}`, clientId: "terminal-oracle", clientType: "cli", localCredential: () => token,
      logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
        const socket = new WebSocket(url);
        const acknowledged = new Set();
        let wireStep = "none";
        socket.on("message", (data, isBinary) => {
          try {
            wireStep = isBinary ? "decode-binary" : "decode-json";
            if (isBinary) {
              const frame = wire.decodeTerminalStreamFrame(new Uint8Array(data));
              assert.ok(frame);
              wireStep = "check-output-opcode";
              assert.equal(frame.opcode, wire.TerminalStreamOpcode.Output);
              wireStep = "check-slot-ack";
              assert.ok(acknowledged.has(frame.slot), "acknowledgement precedes binary data");
              wireStep = "check-chunk-size";
              assert.ok(frame.payload.byteLength + 2 <= 16 * 1024 + 2);
              binaryFrames++;
            } else {
              const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
              wireStep = "record-json-ack";
              const message = wrapped.message;
              if (message?.type === "subscribe_terminal_response" && message.payload.error === null) acknowledged.add(message.payload.slot);
              jsonFrames++;
            }
          } catch {
            wireFailure = true;
            wireFailureForReport = wireStep;
            socket.terminate();
          }
        });
        return socket;
      } });
    clients.push(client);
    await deadline(client.connect());
    return client;
  }
  const a = await sdk(), b = await sdk();
  stage = "sdk-workspace-and-real-pty";
  const workspaceResult = await deadline(a.createWorkspace({ source: { kind: "directory", path: cwd } }));
  assert.equal(workspaceResult.error, null);
  const workspaceId = workspaceResult.workspace.id;
  const peerReady = join(cwd, "peer-ready.json");
  const created = await deadline(a.createTerminal(cwd, "Oracle PTY", undefined, { workspaceId, command: "/usr/bin/python3",
    args: [join(root, "crates/paseo-daemon/tests/fixtures/terminal_peer.py"), peerReady], size: { rows: 24, cols: 80 } }));
  assert.equal(created.error, null);
  const terminalId = created.terminal.id;
  let pids;
  await until(async () => { try { pids = JSON.parse(await readFile(peerReady, "utf8")); return true; } catch { return false; } });
  assert.equal(pids.home, join(home, "terminal-home"));
  const observations = [];
  async function observe(client) {
    const bytes = [], exits = [];
    const handle = client.observeTerminal(terminalId, (event) => {
      assert.equal(event.type, "output");
      bytes.push(Buffer.from(event.data));
      deliveredBytes += event.data.length;
    }, { restore: { mode: "live" } });
    handle.subscribe({ snapshot() {}, update(message) { if (message.type === "terminal_stream_exit") exits.push(message); } });
    const ack = await deadline(handle.ready);
    assert.equal(ack.error, null);
    observations.push(handle);
    return { handle, slot: ack.slot, bytes, exits, data: () => Buffer.concat(bytes) };
  }
  stage = "node-codec-binary-fanout";
  const first = await observe(a), second = await observe(b);
  const send = async (client, opcode, slot, payload) => {
    const frame = wire.encodeTerminalStreamFrame({ opcode, slot, payload });
    assert.equal(wire.decodeTerminalStreamFrame(frame).slot, slot);
    binaryInputFrames++;
    await deadline(client.sendBinaryFrame(frame));
  };
  await send(a, wire.TerminalStreamOpcode.Input, first.slot, Buffer.from("binary\n"));
  const expected = Buffer.from([82, 65, 87, 58, 0, 255, 195, 40, 58, 69, 78, 68, 10]);
  await until(() => first.data().length >= expected.length && second.data().length >= expected.length);
  assert.deepEqual(first.data(), expected);
  assert.deepEqual(second.data(), expected);
  stage = "node-codec-resize-payload";
  const resizePayload = wire.encodeTerminalResizePayload({ rows: 41, cols: 119, intent: "claim" });
  stage = "sdk-send-binary-resize";
  await send(a, wire.TerminalStreamOpcode.Resize, first.slot, resizePayload);
  stage = "sdk-send-binary-size-query";
  await send(a, wire.TerminalStreamOpcode.Input, first.slot, Buffer.from("size\n"));
  stage = "sdk-check-resize-output";
  await until(() => first.data().includes(Buffer.from("SIZE:41x119\n")) && second.data().includes(Buffer.from("SIZE:41x119\n")));
  stage = "sdk-json-input";
  b.sendTerminalInput(terminalId, { type: "input", data: "echo:JSON-SDK\n" });
  await until(() => first.data().includes(Buffer.from("JSON-SDK\n")) && second.data().includes(Buffer.from("JSON-SDK\n")));
  stage = "sdk-rename";
  const renamed = await deadline(b.renameTerminal({ terminalId, title: "Renamed PTY" }));
  assert.equal(renamed.success, true);
  stage = "sdk-list";
  const listed = await deadline(b.listTerminals(undefined, undefined, { workspaceId }));
  assert.equal(listed.terminals.length, 1);
  assert.equal(listed.terminals[0].title, "Renamed PTY");
  stage = "disconnect-and-live-reconnect";
  await deadline(first.handle.release());
  await deadline(a.close());
  b.sendTerminalInput(terminalId, { type: "input", data: "echo:OFFLINE\n" });
  await until(() => second.data().includes(Buffer.from("OFFLINE\n")));
  const c = await sdk(), third = await observe(c);
  await send(c, wire.TerminalStreamOpcode.Input, third.slot, Buffer.from("echo:RECONNECTED\n"));
  await until(() => third.data().includes(Buffer.from("RECONNECTED\n")));
  assert.deepEqual(third.data(), Buffer.from("RECONNECTED\n"));
  stage = "sdk-kill-and-tree-reaping";
  const killed = await deadline(b.killTerminal(terminalId));
  assert.equal(killed.success, true);
  await until(() => second.exits.length === 1 && third.exits.length === 1);
  await until(async () => !await exists(`/proc/${pids.pid}`) && !await exists(`/proc/${pids.child}`));
  assert.equal((await deadline(b.listTerminals())).terminals.length, 0);
  assert.equal(wireFailure, false);
  for (const handle of observations) await deadline(handle.release());
  for (const client of clients) await deadline(client.close());
  stage = "shutdown";
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0);
  assert.equal(signal, null);
  console.log(JSON.stringify({ baseline: "0.18.2", passed: true, clients: 3, schema_checked_json_frames: jsonFrames,
    node_decoded_binary_frames: binaryFrames, node_encoded_input_resize_frames: binaryInputFrames, delivered_bytes: deliveredBytes,
    process_tree_members_reaped: 2, scope: "real v0.18.2 low-level strict DaemonClient and Node binary codec vs isolated Rust daemon and offline real PTY; two-client binary fanout including non-UTF-8, ack order, resize, JSON input, rename/list, disconnect/live reconnect, kill/exit and escaped descendant reaping; excludes default/full screen restore, high-level workspace terminal API, official UI and performance" }, null, 2));
} catch (error) {
  // Never print SDK exceptions, authentication envelopes or host environment.
  const kind = error?.message === "deadline" ? "deadline" : error instanceof assert.AssertionError ? "assertion" : "sdk-or-setup";
  const location = String(error?.stack ?? "").match(/rp-3a-terminal-oracle\.mjs:(\d+):(\d+)/);
  const errorType = ["TypeError", "Error", "AssertionError"].includes(error?.name) ? error.name : "other";
  console.error(`Terminal Oracle failed at ${stage} (${kind}, ${errorType}, script-line=${location?.[1] ?? "unknown"}, wire-failure=${wireFailureForReport})`);
  process.exitCode = 1;
} finally {
  for (const client of clients) await deadline(client.close(), 2000).catch(() => {});
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    try { await deadline(exited); } catch { child.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
