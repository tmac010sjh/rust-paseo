#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md. Installed Node packages stay read-only.
// All PTYs, credentials and sockets belong to the temporary --home below.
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
const home = await mkdtemp(join(tmpdir(), "rp-3a-screen-oracle-"));
const clients = [], models = [], handles = [];
let child, exited, stage = "load-oracle", wireFailure = false, diagnostic;
let jsonFrames = 0, binaryFrames = 0, capturePages = 0, restores = 0, replayChunks = 0, processes = 0, completedVectors = 0;
const opcodes = {};
try {
  for (const name of ["protocol", "server", "client"]) {
    assert.equal(JSON.parse(await readFile(join(oracleRoot, name, "package.json"), "utf8")).version, "0.18.2");
  }
  const load = (pkg, path) => import(pathToFileURL(join(oracleRoot, pkg, "dist", path)).href);
  const schemas = await load("protocol", "messages.js");
  const wire = await load("protocol", "binary-frames/terminal.js");
  const { DaemonClient } = await load("client", "daemon-client.js");
  const { createHeadlessTerminal } = await load("server", "server/terminal/headless-terminal.js");
  const { captureTerminalLines } = await load("server", "server/terminal/terminal-capture.js");
  const { createTerminalSerializer } = await load("server", "server/terminal/terminal-serializer.js");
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
  async function sdk(chunked) {
    const client = new DaemonClient({ url: `ws://${ready.address}`, clientId: "screen-oracle", clientType: "cli", localCredential: () => token,
      capabilities: { terminal_chunked_replay: chunked }, logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
        const socket = new WebSocket(url);
        const acknowledged = new Set();
        socket.on("message", (data, isBinary) => {
          try {
            if (isBinary) {
              const frame = wire.decodeTerminalStreamFrame(new Uint8Array(data));
              assert.ok(frame);
              assert.ok(acknowledged.has(frame.slot), "ack precedes replay and live");
              assert.ok([1, 5, 6, 7, 8].includes(frame.opcode));
              if (frame.opcode === 6) wire.TerminalReplayMetadataSchema.parse(JSON.parse(Buffer.from(frame.payload).toString()));
              if (frame.opcode === 7) { assert.ok(frame.payload.length <= 16 * 1024); replayChunks++; }
              if (frame.opcode === 5) assert.ok(frame.payload.length <= 40 * 1024);
              opcodes[frame.opcode] = (opcodes[frame.opcode] ?? 0) + 1;
              binaryFrames++;
            } else {
              const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
              const message = wrapped.message;
              if (message?.type === "subscribe_terminal_response" && message.payload.error === null) acknowledged.add(message.payload.slot);
              jsonFrames++;
            }
          } catch {
            wireFailure = true;
            socket.terminate();
          }
        });
        return socket;
      } });
    clients.push(client);
    await deadline(client.connect());
    return client;
  }
  function terminal(rows, cols) {
    const model = createHeadlessTerminal({ rows, cols, scrollback: 256 });
    models.push(model);
    return model;
  }
  const write = (model, data) => deadline(new Promise((resolve) => model.write(data, resolve)));
  function state(model) {
    const active = model.buffer.active;
    const rows = [];
    for (let y = 0; y < active.length; y++) {
      const row = active.getLine(y);
      const cells = [];
      for (let x = 0; x < model.cols; x++) {
        const cell = row.getCell(x);
        // An empty cell and an explicitly drawn space render identically.
        cells.push([cell.getChars().trimEnd(), cell.getWidth(), cell.getFgColorMode(), cell.getFgColor(), cell.getBgColorMode(), cell.getBgColor(),
          !!cell.isBold(), !!cell.isDim(), !!cell.isItalic(), !!cell.isUnderline(), !!cell.isInverse()]);
      }
      rows.push({ wrapped: row.isWrapped, cells });
    }
    return { rows, cursorX: active.cursorX, cursorY: active.cursorY, baseY: active.baseY,
      alternate: active === model.buffer.alternate, modes: model.modes,
      hidden: model._core.coreService.isCursorHidden,
      cursorStyle: model._core.coreService.decPrivateModes.cursorStyle,
      cursorBlink: model._core.coreService.decPrivateModes.cursorBlink };
  }
  async function observe(client, id, restore) {
    const data = [], live = [];
    let begin, ended = false;
    const handle = client.observeTerminal(id, (event) => {
      if (event.type === "output") live.push(Buffer.from(event.data));
      else if (event.replay.type === "begin") { begin = event.replay; }
      else if (event.replay.type === "data") data.push(Buffer.from(event.replay.data));
      else if (event.replay.type === "end") ended = true;
    }, restore === undefined ? undefined : { restore });
    handles.push(handle);
    const ack = await deadline(handle.ready);
    return { handle, ack, replay: () => Buffer.concat(data), live: () => Buffer.concat(live), begin: () => begin, ended: () => ended };
  }
  const a = await sdk(true), b = await sdk(false), controlClient = await sdk(true);
  const workspaceResult = await deadline(a.createWorkspace({ source: { kind: "directory", path: cwd } }));
  assert.equal(workspaceResult.error, null);
  const workspaceId = workspaceResult.workspace.id;
  const vectors = [
    { name: "overwrite-sgr", rows: 4, cols: 20, input: "old\rNEW\x1b[31;1m red\x1b[0m\r\nline2\x1b[1A\x1b[2C!" },
    { name: "history-wide-combining", rows: 3, cols: 8, input: "one\r\ntwo\r\nthree\r\nfour\r\nfive\r\n六e\u0301" },
    { name: "pending-wrap", rows: 3, cols: 8, input: "12345678" },
    { name: "wide-wrap", rows: 3, cols: 8, input: "1234567六a" },
    { name: "wide-wrap-styles", rows: 3, cols: 8, input: "\x1b[31;44m1234567六a" },
    { name: "wide-wrap-overwrite", rows: 3, cols: 8, input: "12345678\r\x1b[7C\x1b[32m六a" },
    { name: "wide-wrap-history", rows: 2, cols: 8, input: "1234567六abcdef六abcdef六abcdef" },
    { name: "wide-hard-break", rows: 3, cols: 8, input: "1234567\r\n六a" },
    { name: "wrap-clear-modes", rows: 3, cols: 8, input: "123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[Kz\x1b[?25l\x1b[?2004h\x1b[?1h\x1b[5 q" },
    { name: "alternate", rows: 4, cols: 12, input: "normal\r\nretained\x1b[?1049h\x1b[2J\x1b[H\x1b[32mALT\x1b[2;2H!", suffix: "\x1b[?1049l" },
    { name: "styles", rows: 3, cols: 16, input: "\x1b[2;3;4;7;38;5;120;48;2;1;2;3mSTYLES\x1b[0m\r\nplain\x1b[95;104m bright" },
    { name: "colored-scroll-save", rows: 2, cols: 8, input: "\x1b[1;3H\x1b7\x1b[2;1H\x1b[1;3;31;44mA\r\nB\x1b8!" },
    { name: "colored-wrap-scroll", rows: 2, cols: 8, input: "\x1b[1;31;44m123456789abcdefghij" },
    { name: "erase-rgb", rows: 4, cols: 20, input: "\x1b[38;2;7;19;103mRGB\x1b[48;5;22m\x1b[K\x1b[0m\r\nspaces  \x1b[2D!\x1b[3;6Hend" },
    { name: "bounded-history", rows: 3, cols: 16, input: Array.from({ length: 280 }, (_, i) => `L${i}\r\n`).join("") + "tail" },
    { name: "chunked-styles", rows: 48, cols: 128, input: Array.from({ length: 48 }, () => "\x1b[31ma\x1b[32mb".repeat(64)).join("\r\n") },
  ];
  const selectedVectors = process.env.PASEO_SCREEN_ORACLE_VECTOR
    ? vectors.filter((vector) => vector.name === process.env.PASEO_SCREEN_ORACLE_VECTOR)
    : vectors;
  assert.ok(selectedVectors.length > 0, "selected terminal screen vector exists");
  const restoreCases = [
    { name: "default-chunked", client: a },
    { name: "full-zero-chunked", client: a, restore: { mode: "full-snapshot", scrollbackLines: 0 }, history: 0 },
    { name: "visible-one-chunked", client: a, restore: { mode: "visible-snapshot", scrollbackLines: 1 }, history: 1 },
    { name: "visible-default-chunked", client: a, restore: { mode: "visible-snapshot" }, history: 200 },
    { name: "full-zero-legacy", client: b, restore: { mode: "full-snapshot", scrollbackLines: 0 } },
    { name: "visible-zero-legacy", client: b, restore: { mode: "visible-snapshot", scrollbackLines: 0 }, history: 0 },
  ];
  for (const vector of selectedVectors) {
    stage = `${vector.name}:create`;
    const readyPath = join(cwd, `${vector.name}.json`);
    const created = await deadline(a.createTerminal(cwd, vector.name, undefined, { workspaceId, command: "/usr/bin/python3",
      args: [join(root, "crates/paseo-daemon/tests/fixtures/terminal_peer.py"), readyPath], size: { rows: vector.rows, cols: vector.cols } }));
    assert.equal(created.error, null);
    const id = created.terminal.id;
    let pids;
    await until(async () => { try { pids = JSON.parse(await readFile(readyPath, "utf8")); return true; } catch { return false; } });
    // A separate live connection provides a barrier after the screen actor has
    // committed each byte, with no assumption about RPC vs PTY scheduling.
    const control = await observe(controlClient, id, { mode: "live" });
    assert.equal(control.ack.error, null);
    const original = terminal(vector.rows, vector.cols);
    const serializeOriginal = createTerminalSerializer(original);
    const input = Buffer.from(vector.input);
    for (let offset = 0; offset < input.length; offset += 8 * 1024) {
      const part = input.subarray(offset, offset + 8 * 1024);
      a.sendTerminalInput(id, { type: "input", data: `emit:${part.toString("hex")}\n` });
      await until(() => control.live().length === offset + part.length);
    }
    assert.deepEqual(control.live(), input);
    await write(original, input);
    for (const options of [{}, { start: -2, end: -1 }, { start: -9999, end: 9999 }, { start: 2, end: 0 }, { start: 1, end: 2, stripAnsi: false }]) {
      stage = `${vector.name}:capture`;
      const actual = await deadline(a.captureTerminal(id, options));
      const expected = captureTerminalLines(original.buffer.active, options);
      assert.deepEqual(actual.lines, expected.lines);
      assert.equal(actual.totalLines, expected.totalLines);
      capturePages++;
    }
    for (const test of restoreCases) {
      stage = `${vector.name}:${test.name}:restore`;
      const observation = await observe(test.client, id, test.restore);
      if (vector.name === "chunked-styles" && test.client === b) {
        assert.match(observation.ack.error, /legacy frame budget/);
        await deadline(observation.handle.release());
        continue;
      }
      assert.equal(observation.ack.error, null);
      await until(observation.ended);
      if (test.client === a) {
        assert.equal(observation.begin().rows, vector.rows);
        assert.equal(observation.begin().cols, vector.cols);
        assert.equal(observation.begin().retainedHistoryLines, original.buffer.normal.baseY);
      }
      const expected = terminal(vector.rows, vector.cols), restored = terminal(vector.rows, vector.cols);
      await write(expected, serializeOriginal({ scrollbackLines: test.history }));
      await write(restored, "stale\r\nold\r\nbuffer\x1b[?1049h\x1b[?25l");
      await write(restored, observation.replay());
      stage = `${vector.name}:${test.name}:compare`;
      try {
        assert.deepEqual(state(restored), state(expected));
      } catch (error) {
        diagnostic = {
          replay_hex: observation.replay().toString("hex"),
          expected_hex: serializeOriginal({ scrollbackLines: test.history }).toString("hex"),
          source_rows: state(original).rows.map((row) => ({ wrapped: row.wrapped, backgrounds: row.cells.map((cell) => [cell[4], cell[5]]) })),
        };
        throw error;
      }
      // Exercise pending wrap and returning from alternate buffer after replay.
      const suffix = Buffer.from((original.buffer.active === original.buffer.alternate ? vector.suffix ?? "" : "") + "+\r\nLIVE");
      const previous = control.live().length;
      stage = `${vector.name}:${test.name}:await-live`;
      a.sendTerminalInput(id, { type: "input", data: `emit:${suffix.toString("hex")}\n` });
      try {
        await until(() => control.live().length === previous + suffix.length && observation.live().length === suffix.length);
      } catch (error) {
        diagnostic = { control_bytes: control.live().length, expected_control_bytes: previous + suffix.length, restored_live_bytes: observation.live().length, expected_live_bytes: suffix.length };
        throw error;
      }
      assert.deepEqual(observation.live(), suffix);
      await Promise.all([write(expected, suffix), write(restored, observation.live()), write(original, suffix)]);
      stage = `${vector.name}:${test.name}:compare-live`;
      assert.deepEqual(state(restored), state(expected));
      await deadline(observation.handle.release());
      restores++;
    }
    await deadline(control.handle.release());
    stage = `${vector.name}:kill`;
    assert.equal((await deadline(a.killTerminal(id))).success, true);
    await until(async () => !await exists(`/proc/${pids.pid}`) && !await exists(`/proc/${pids.child}`));
    processes += 2;
    completedVectors++;
  }
  stage = "missing-capture";
  const missing = await deadline(a.captureTerminal("missing-terminal"));
  assert.deepEqual(missing.lines, []);
  assert.equal(missing.totalLines, 0);
  assert.equal(wireFailure, false);
  for (const client of clients) await deadline(client.close());
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0);
  assert.equal(signal, null);
  console.log(JSON.stringify({ baseline: "0.18.2", passed: true, vectors: vectors.length, capture_pages: capturePages + 1, restore_live_roundtrips: restores,
    schema_checked_json_frames: jsonFrames, node_decoded_binary_frames: binaryFrames, replay_data_chunks: replayChunks, opcodes,
    process_tree_members_reaped: processes,
    scope: "isolated real PTY, strict SDK, Node codec, captureTerminalLines, Node headless xterm/grapheme addon and serializer; compares rendered cells/colors/styles/wrap/cursor/modes before and after live; default/full/visible, chunked/legacy, bounded history, alternate exit, wide/combining and pending wrap; excludes horizontal reflow, complex emoji clusters, saved VT states, palette/mouse ownership, official UI and performance" }, null, 2));
} catch (error) {
  // Raw SDK errors could contain auth envelopes. Report only fixed stage/line.
  const kind = error?.message === "deadline" ? "deadline" : error instanceof assert.AssertionError ? "assertion" : "sdk-or-setup";
  const location = String(error?.stack ?? "").match(/rp-3a-terminal-screen-oracle\.mjs:(\d+):(\d+)/);
  console.error(`Screen Oracle failed at ${stage} (${kind}, script-line=${location?.[1] ?? "unknown"}, wire-failure=${wireFailure})`);
  console.log(JSON.stringify({ baseline: "0.18.2", passed: false, failed_stage: stage, failure_kind: kind,
    completed_vectors: completedVectors, capture_pages: capturePages, restore_live_roundtrips: restores,
    schema_checked_json_frames: jsonFrames, node_decoded_binary_frames: binaryFrames, replay_data_chunks: replayChunks,
    opcodes, validated_process_tree_members_reaped: processes, wire_failure: wireFailure,
    scope: "partial isolated PTY/SDK/codec/xterm differential run; failed_stage is unresolved; counters describe only checks before failure, not full terminal compatibility or performance" }, null, 2));
  if (diagnostic) console.error(JSON.stringify(diagnostic));
  // Bounded synthetic comparisons contain no host or authentication data.
  if (error instanceof assert.AssertionError && (stage.endsWith(":compare") || stage.endsWith(":compare-live"))) {
    const a = JSON.stringify(error.actual), b = JSON.stringify(error.expected);
    let offset = 0;
    while (offset < a.length && a[offset] === b[offset]) offset++;
    console.error(JSON.stringify({ first_difference: offset, actual: a.slice(Math.max(0, offset - 60), offset + 120), expected: b.slice(Math.max(0, offset - 60), offset + 120) }));
    if (Array.isArray(error.actual?.rows) && Array.isArray(error.expected?.rows)) {
      console.error(JSON.stringify({ state_rows: {
        actual: error.actual.rows.map((row) => row.cells.map((cell) => cell[0]).join("")),
        expected: error.expected.rows.map((row) => row.cells.map((cell) => cell[0]).join("")),
      } }));
      for (let row = 0; row < Math.min(error.actual.rows.length, error.expected.rows.length); row++) {
        for (let col = 0; col < Math.min(error.actual.rows[row].cells.length, error.expected.rows[row].cells.length); col++) {
          const actualCell = error.actual.rows[row].cells[col], expectedCell = error.expected.rows[row].cells[col];
          if (JSON.stringify(actualCell) !== JSON.stringify(expectedCell)) {
            console.error(JSON.stringify({ first_cell_difference: { row, col, actual: actualCell, expected: expectedCell } }));
            row = error.actual.rows.length;
            break;
          }
        }
      }
    }
  }
  process.exitCode = 1;
} finally {
  await Promise.allSettled(handles.map((handle) => deadline(handle.release(), 2000)));
  await Promise.allSettled(clients.map((client) => deadline(client.close(), 2000)));
  for (const model of models) model.dispose();
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    try { await deadline(exited); } catch { child.kill("SIGKILL"); await deadline(exited).catch(() => {}); }
  }
  await rm(home, { recursive: true, force: true });
}
