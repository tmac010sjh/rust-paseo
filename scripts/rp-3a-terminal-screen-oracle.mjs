#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, council #2 dual-track oracle.
// Installed Node packages are read-only; every daemon/PTY uses a temporary home.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";
import { isDeepStrictEqual } from "node:util";

export const root = dirname(dirname(fileURLToPath(import.meta.url)));
export const oracleRoot = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
export const deadline = (work, ms = 20000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const until = (predicate) => deadline((async () => {
  while (!await predicate()) await new Promise((resolve) => setTimeout(resolve, 10));
})());
const exists = async (path) => { try { await access(path); return true; } catch { return false; } };
export const writeTerminal = (model, data) => deadline(new Promise((resolve) => model.write(data, resolve)));

export const vectors = [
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
export const restoreCases = [
  { name: "default-chunked", chunked: true },
  { name: "full-zero-chunked", chunked: true, restore: { mode: "full-snapshot", scrollbackLines: 0 }, history: 0 },
  { name: "visible-one-chunked", chunked: true, restore: { mode: "visible-snapshot", scrollbackLines: 1 }, history: 1 },
  { name: "visible-default-chunked", chunked: true, restore: { mode: "visible-snapshot" }, history: 200 },
  { name: "full-zero-legacy", chunked: false, restore: { mode: "full-snapshot", scrollbackLines: 0 } },
  { name: "visible-zero-legacy", chunked: false, restore: { mode: "visible-snapshot", scrollbackLines: 0 }, history: 0 },
];

export async function loadOracle() {
  for (const name of ["protocol", "server", "client"]) {
    assert.equal(JSON.parse(await readFile(join(oracleRoot, name, "package.json"), "utf8")).version, "0.18.2");
  }
  const load = (pkg, path) => import(pathToFileURL(join(oracleRoot, pkg, "dist", path)).href);
  const [schemas, wire, client, headless, capture, serializer] = await Promise.all([
    load("protocol", "messages.js"), load("protocol", "binary-frames/terminal.js"), load("client", "daemon-client.js"),
    load("server", "server/terminal/headless-terminal.js"), load("server", "server/terminal/terminal-capture.js"), load("server", "server/terminal/terminal-serializer.js"),
  ]);
  const require = createRequire(join(oracleRoot, "client/package.json"));
  return { schemas, wire, ...client, ...headless, ...capture, ...serializer, WebSocket: require("ws") };
}

const cellFields = ["chars", "width", "fgMode", "fg", "bgMode", "bg", "bold", "dim", "italic", "underline", "inverse", "blink", "invisible", "strikethrough", "overline"];
function cellState(cell, semantic) {
  const chars = cell.getChars();
  // Compatibility uses visual blanks, exactly as the original screen oracle.
  // The independent source-semantic track keeps empty/space/continuation distinct.
  return [semantic ? chars : chars === " " ? "" : chars, cell.getWidth(), cell.getFgColorMode(), cell.getFgColor(), cell.getBgColorMode(), cell.getBgColor(),
    !!cell.isBold(), !!cell.isDim(), !!cell.isItalic(), !!cell.isUnderline(), !!cell.isInverse(), !!cell.isBlink(), !!cell.isInvisible(), !!cell.isStrikethrough(), !!cell.isOverline()];
}
function bufferState(model, buffer, { semantic, viewport }) {
  const rows = [];
  const start = viewport ? buffer.baseY : 0;
  for (let y = start; y < buffer.length; y++) {
    const row = buffer.getLine(y);
    rows.push({ wrapped: row.isWrapped, cells: Array.from({ length: model.cols }, (_, x) => cellState(row.getCell(x), semantic)) });
  }
  return { rows, cursorX: buffer.cursorX, cursorY: buffer.cursorY, ...(!viewport && { baseY: buffer.baseY }) };
}
export function terminalState(model, { semantic = false, viewport = false, bothBuffers = false, hidden = false } = {}) {
  const active = model.buffer.active;
  const core = model._core;
  const state = { ...bufferState(model, active, { semantic, viewport }), alternate: active === model.buffer.alternate,
    modes: { ...model.modes }, hidden: core.coreService.isCursorHidden,
    cursorStyle: core.coreService.decPrivateModes.cursorStyle, cursorBlink: core.coreService.decPrivateModes.cursorBlink };
  if (bothBuffers) state.buffers = Object.fromEntries(["normal", "alternate"].map((name) => [name, bufferState(model, model.buffer[name], { semantic, viewport })]));
  if (hidden) {
    const attr = (data) => ({ fg: data.fg, bg: data.bg, extended: data.extended?._ext ?? 0 });
    state.internal = {
      rendition: attr(core._inputHandler._curAttrData), modes: { ...core.coreService.modes }, dec: { ...core.coreService.decPrivateModes },
      buffers: Object.fromEntries(["normal", "alt"].map((name) => {
        const b = core._bufferService.buffers[name];
        return [name, { savedX: b.savedX, savedY: Math.max(0, Math.min(model.rows - 1, b.savedY - b.ybase)), savedRendition: attr(b.savedCurAttrData),
          savedOriginMode: b.savedOriginMode, savedWraparoundMode: b.savedWraparoundMode,
          scrollTop: b.scrollTop, scrollBottom: b.scrollBottom, tabs: { ...b.tabs } }];
      })),
    };
  }
  return state;
}

export function firstDifference(actual, expected, path = "") {
  if (isDeepStrictEqual(actual, expected)) return null;
  if (actual === null || expected === null || typeof actual !== "object" || typeof expected !== "object") return { path, actual: actual ?? null, expected: expected ?? null };
  for (const key of new Set([...Object.keys(expected), ...Object.keys(actual)])) {
    const difference = firstDifference(actual[key], expected[key], path ? `${path}.${key}` : key);
    if (difference) return difference;
  }
  return { path, actual, expected };
}
export function compareStates(actual, expected) {
  const first = firstDifference(actual, expected);
  let firstCell = null;
  function cells(a, b, buffer) {
    for (let row = 0; row < Math.min(a?.rows?.length ?? 0, b?.rows?.length ?? 0); row++) {
      for (let col = 0; col < Math.min(a.rows[row].cells.length, b.rows[row].cells.length); col++) {
        const ac = a.rows[row].cells[col], ex = b.rows[row].cells[col];
        if (!isDeepStrictEqual(ac, ex)) return { buffer, row, col, fields: cellFields, actual: ac, expected: ex };
      }
    }
    return null;
  }
  firstCell = cells(actual, expected, "active");
  if (!firstCell && actual.buffers && expected.buffers) {
    for (const name of ["normal", "alternate"]) { firstCell = cells(actual.buffers[name], expected.buffers[name], name); if (firstCell) break; }
  }
  const hidden = firstDifference(actual.internal, expected.internal, "internal");
  return { passed: !first, first_difference: first, first_cell_difference: firstCell, first_hidden_difference: hidden };
}

export function selectVectors(all, selection) {
  if (!selection) return all;
  const names = [...new Set((Array.isArray(selection) ? selection : [selection]).flatMap((value) => value.split(",")).map((name) => name.trim()).filter(Boolean))];
  assert.ok(names.length, "empty vector selection");
  for (const name of names) assert.ok(all.some((vector) => vector.name === name), "unknown vector selection");
  return names.map((name) => all.find((vector) => vector.name === name));
}
export function parseArgs(argv) {
  const options = { selection: [], mode: "chain" };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (["--daemon", "--vectors", "--vector", "--mode", "--output"].includes(arg)) {
      assert.ok(argv[i + 1] && !argv[i + 1].startsWith("--"), "missing argument");
      const value = argv[++i];
      if (arg === "--vectors" || arg === "--vector") options.selection.push(value);
      else options[arg.slice(2)] = value;
    } else if (arg === "--self-test" || arg === "--help") options[arg.slice(2)] = true;
    else if (!arg.startsWith("-") && !options.daemon) options.daemon = arg;
    else throw new Error("unknown argument");
  }
  if (!options.selection.length) options.selection = process.env.PASEO_SCREEN_ORACLE_VECTOR || undefined;
  assert.ok(["chain", "independent"].includes(options.mode), "unknown mode");
  return options;
}
const stagePlan = (semantics) => ["restore", ...(semantics ? ["source-semantics"] : []), "compare", "await-live", "compare-live"].map((name) => ({ name, status: "not-run" }));
export function summarizeVectors(results) {
  const cases = results.flatMap((vector) => vector.cases);
  return {
    selected_vectors: results.length, attempted_vectors: results.filter((v) => v.status !== "not-run").length,
    completed_vectors: results.filter((v) => v.status === "passed").length, failed_vectors: results.filter((v) => v.status === "failed").length,
    not_run_vectors: results.filter((v) => v.status === "not-run").length,
    selected_restore_cases: cases.length, attempted_restore_cases: cases.filter((c) => c.status !== "not-run").length,
    successful_restores: cases.filter((c) => c.status === "passed").length, expected_rejections: cases.filter((c) => c.status === "expected-rejection").length,
    failed_restore_cases: cases.filter((c) => c.status === "failed").length, not_run_restore_cases: cases.filter((c) => c.status === "not-run").length,
    stages: Object.fromEntries(["passed", "failed", "not-run"].map((status) => [status, cases.flatMap((c) => c.stages).filter((s) => s.status === status).length])),
  };
}
export function safeFailure(error, stage) {
  return { stage, kind: error?.message === "deadline" ? "deadline" : error instanceof assert.AssertionError ? "assertion" : "sdk-or-setup" };
}

// Optional evaluator adds the source-semantic track without weakening compatibility.
export async function runScreenOracle({ daemon, selection, mode = "chain", allVectors = vectors, evaluate, tracks = "compatibility", restorePlan = restoreCases } = {}) {
  assert.ok(daemon, "--daemon is required (no production/default fallback)");
  assert.ok(restorePlan.length > 0, "at least one restore case is required");
  const selected = selectVectors(allVectors, selection);
  const results = selected.map((v) => ({ name: v.name, status: "not-run", captures: 0, cases: restorePlan.map((test) => ({ name: test.name, status: "not-run", stages: stagePlan(!!evaluate) })) }));
  const report = { baseline: "0.18.2", prd: "docs/prd/rp-3a-daemon-ws-core.md", daemon: resolve(daemon), mode, tracks, passed: false, results };
  const clients = new Set();
  let child, exited, home, stage = "load-oracle", wireFailure = false, oracle;
  const counters = { capture_pages: 0, restore_live_roundtrips: 0, schema_checked_json_frames: 0, node_decoded_binary_frames: 0, replay_data_chunks: 0, opcodes: {}, process_tree_members_reaped: 0 };
  let resourceSerial = 0;
  try {
    oracle = await loadOracle();
    const { schemas, wire, DaemonClient, WebSocket, createHeadlessTerminal, captureTerminalLines, createTerminalSerializer } = oracle;
    home = await mkdtemp(join(tmpdir(), "rp-3a-screen-oracle-"));
    const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    await writeFile(join(home, "local-credential"), token, { mode: 0o600 });
    const cwd = join(home, "workspace");
    await mkdir(cwd);
    stage = "start-isolated-daemon";
    child = spawn(resolve(daemon), ["--home", home, "--listen", "127.0.0.1:0", "--worker-threads", "4"], { stdio: ["ignore", "pipe", "ignore"], env: { ...process.env, HOME: home } });
    exited = once(child, "exit");
    // Both promises are observed even when spawn fails before an exit event.
    exited.catch(() => {});
    const lines = createInterface({ input: child.stdout });
    const ready = await deadline(Promise.race([
      once(lines, "line").then(([line]) => JSON.parse(line)), once(child, "error").then(() => { throw new Error("spawn failed"); }),
      exited.then(() => { throw new Error("early exit"); }),
    ]));
    assert.equal(ready.event, "listening");
    assert.match(ready.address, /^127\.0\.0\.1:\d+$/);
    assert.notEqual(ready.address, "127.0.0.1:6767");
    const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
    async function sdk(chunked) {
      const client = new DaemonClient({ url: `ws://${ready.address}`, clientId: "screen-oracle", clientType: "cli", localCredential: () => token,
        capabilities: { terminal_chunked_replay: chunked }, logger, reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: (url) => {
          const socket = new WebSocket(url), acknowledged = new Set();
          socket.on("message", (data, isBinary) => {
            try {
              if (isBinary) {
                const frame = wire.decodeTerminalStreamFrame(new Uint8Array(data));
                assert.ok(frame);
                assert.ok(acknowledged.has(frame.slot), "ack precedes replay and live");
                assert.ok([1, 5, 6, 7, 8].includes(frame.opcode));
                if (frame.opcode === 6) wire.TerminalReplayMetadataSchema.parse(JSON.parse(Buffer.from(frame.payload).toString()));
                if (frame.opcode === 7) { assert.ok(frame.payload.length <= 16 * 1024); counters.replay_data_chunks++; }
                if (frame.opcode === 5) assert.ok(frame.payload.length <= 40 * 1024);
                counters.opcodes[frame.opcode] = (counters.opcodes[frame.opcode] ?? 0) + 1;
                counters.node_decoded_binary_frames++;
              } else {
                const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
                const message = wrapped.message;
                if (message?.type === "subscribe_terminal_response" && message.payload.error === null) acknowledged.add(message.payload.slot);
                counters.schema_checked_json_frames++;
              }
            } catch { wireFailure = true; socket.terminate(); }
          });
          return socket;
        } });
      clients.add(client);
      await deadline(client.connect());
      return client;
    }
    const a = await sdk(true), b = await sdk(false), controlClient = await sdk(true);
    const workspaceResult = await deadline(a.createWorkspace({ source: { kind: "directory", path: cwd } }));
    assert.equal(workspaceResult.error, null);
    const workspaceId = workspaceResult.workspace.id;

    for (const [index, vector] of selected.entries()) {
      const result = results[index];
      if (wireFailure || child.exitCode !== null || child.signalCode !== null) { result.not_run_reason = "fatal-wire-or-daemon"; continue; }
      result.status = "running";
      const handles = new Set(), models = new Set(), resources = new Set();
      const terminal = (rows = vector.rows, cols = vector.cols) => {
        const model = createHeadlessTerminal({ rows, cols, scrollback: 256 }); models.add(model); return model;
      };
      const release = async (handle) => { await deadline(handle.release(), 2000); handles.delete(handle); };
      async function observe(client, id, restore) {
        const data = [], live = [];
        let begin, ended = false;
        const handle = client.observeTerminal(id, (event) => {
          if (event.type === "output") live.push(Buffer.from(event.data));
          else if (event.replay.type === "begin") begin = event.replay;
          else if (event.replay.type === "data") data.push(Buffer.from(event.replay.data));
          else if (event.replay.type === "end") ended = true;
        }, restore === undefined ? undefined : { restore });
        handles.add(handle);
        let ack;
        try { ack = await deadline(handle.ready); }
        catch (error) {
          // The strict SDK rejects ready for an error acknowledgement. Retain
          // only this known, schema-checked budget rejection as an ack result.
          if (error?.name !== "DaemonRpcError" || error.userMessage !== "Terminal replay exceeds legacy frame budget; use terminal_chunked_replay") throw error;
          ack = { error: "Terminal replay exceeds legacy frame budget; use terminal_chunked_replay" };
        }
        return { handle, ack, replay: () => Buffer.concat(data), live: () => Buffer.concat(live), begin: () => begin, ended: () => ended };
      }
      async function emit(resource, data, observation) {
        const input = Buffer.from(data), previous = resource.control.live().length;
        for (let offset = 0; offset < input.length; offset += 8 * 1024) {
          const part = input.subarray(offset, offset + 8 * 1024);
          a.sendTerminalInput(resource.id, { type: "input", data: `emit:${part.toString("hex")}\n` });
          await until(() => resource.control.live().length === previous + offset + part.length);
        }
        assert.deepEqual(resource.control.live().subarray(previous), input);
        if (observation) { await until(() => observation.live().length === input.length); assert.deepEqual(observation.live(), input); }
      }
      async function setup() {
        stage = `${vector.name}:create`;
        const readyPath = join(cwd, `${vector.name}-${resourceSerial++}.json`);
        const created = await deadline(a.createTerminal(cwd, vector.name, undefined, { workspaceId, command: "/usr/bin/python3",
          args: [join(root, "crates/paseo-daemon/tests/fixtures/terminal_peer.py"), readyPath], size: { rows: vector.rows, cols: vector.cols } }));
        assert.equal(created.error, null);
        const resource = { id: created.terminal.id }; resources.add(resource);
        await until(async () => { try { resource.pids = JSON.parse(await readFile(readyPath, "utf8")); return true; } catch { return false; } });
        resource.control = await observe(controlClient, resource.id, { mode: "live" });
        assert.equal(resource.control.ack.error, null);
        resource.source = terminal();
        resource.serialize = createTerminalSerializer(resource.source);
        await emit(resource, vector.input);
        await writeTerminal(resource.source, Buffer.from(vector.input));
        for (const options of [{}, { start: -2, end: -1 }, { start: -9999, end: 9999 }, { start: 2, end: 0 }, { start: 1, end: 2, stripAnsi: false }]) {
          stage = `${vector.name}:capture`;
          const actual = await deadline(a.captureTerminal(resource.id, options)), expected = captureTerminalLines(resource.source.buffer.active, options);
          assert.deepEqual(actual.lines, expected.lines); assert.equal(actual.totalLines, expected.totalLines);
          counters.capture_pages++; result.captures++;
        }
        return resource;
      }
      async function cleanupResource(resource) {
        if (resource.control) await release(resource.control.handle);
        assert.equal((await deadline(a.killTerminal(resource.id))).success, true);
        if (resource.pids) {
          await until(async () => !await exists(`/proc/${resource.pids.pid}`) && !await exists(`/proc/${resource.pids.child}`));
          counters.process_tree_members_reaped += 2;
        }
        resources.delete(resource);
      }
      let currentCase, currentStage;
      try {
        let resource;
        if (mode === "chain") resource = await setup();
        for (const [caseIndex, test] of restorePlan.entries()) {
          currentCase = result.cases[caseIndex];
          if (mode === "independent") resource = await setup();
          currentCase.status = "running";
          currentCase.cut = { restore_index: caseIndex + 1, input_bytes: resource.control.live().length, mode };
          async function check(name, work) {
            stage = `${vector.name}:${test.name}:${name}`;
            currentStage = currentCase.stages.find((s) => s.name === name);
            try { const value = await work(); currentStage.status = "passed"; return value; }
            catch (error) { currentStage.status = "failed"; throw error; }
          }
          const observation = await check("restore", async () => {
            const observed = await observe(test.chunked ? a : b, resource.id, test.restore);
            if (vector.name === "chunked-styles" && !test.chunked) {
              assert.match(observed.ack.error, /legacy frame budget/);
              currentCase.status = "expected-rejection";
              return observed;
            }
            assert.equal(observed.ack.error, null);
            await until(observed.ended);
            if (test.chunked) {
              assert.equal(observed.begin().rows, vector.rows); assert.equal(observed.begin().cols, vector.cols);
              assert.equal(observed.begin().retainedHistoryLines, resource.source.buffer.normal.baseY);
            }
            return observed;
          });
          if (currentCase.status === "expected-rejection") {
            for (const s of currentCase.stages.filter((s) => s.status === "not-run")) s.reason = "expected-rejection";
            await release(observation.handle);
            if (mode === "independent") await cleanupResource(resource);
            continue;
          }
          const expected = terminal(), restored = terminal();
          const expectedReplay = resource.serialize({ scrollbackLines: test.history });
          await writeTerminal(expected, expectedReplay);
          await writeTerminal(restored, "stale\r\nold\r\nbuffer\x1b[?1049h\x1b[?25l");
          await writeTerminal(restored, observation.replay());
          if (evaluate) {
            currentCase.semantic = await check("source-semantics", () => evaluate({ oracle, vector, test, terminal, sourceInput: resource.control.live(),
              replay: observation.replay(), expectedReplay, caseIndex }));
            if (!currentCase.semantic.passed) currentCase.stages.find((s) => s.name === "source-semantics").classification = "semantic-difference";
          }
          await check("compare", async () => {
            currentCase.compatibility = compareStates(terminalState(restored), terminalState(expected));
            if (!currentCase.compatibility.passed) {
              currentCase.replay_hex = observation.replay().toString("hex"); currentCase.expected_hex = expectedReplay.toString("hex");
            }
            assert.ok(currentCase.compatibility.passed, "replay compatibility");
          });
          const suffix = Buffer.from((resource.source.buffer.active === resource.source.buffer.alternate ? vector.suffix ?? "" : "") + "+\r\nLIVE");
          await check("await-live", () => emit(resource, suffix, observation));
          await Promise.all([writeTerminal(expected, suffix), writeTerminal(restored, observation.live()), writeTerminal(resource.source, suffix)]);
          await check("compare-live", async () => {
            currentCase.compatibility_live = compareStates(terminalState(restored), terminalState(expected));
            assert.ok(currentCase.compatibility_live.passed, "live compatibility");
          });
          await release(observation.handle);
          currentCase.status = "passed";
          counters.restore_live_roundtrips++;
          if (mode === "independent") await cleanupResource(resource);
          currentCase = undefined; currentStage = undefined;
        }
        result.status = "passed";
      } catch (error) {
        result.status = "failed"; result.failure = safeFailure(error, stage);
        if (currentCase && currentCase.status !== "not-run") { currentCase.status = "failed"; currentCase.failure = result.failure; }
        else if (currentCase) currentCase.not_run_reason = "setup-failure";
      } finally {
        // Reap this vector before attempting the next one, including assertion paths.
        const cleanup = [];
        for (const handle of [...handles]) { try { await release(handle); } catch (error) { cleanup.push(safeFailure(error, "release")); } }
        for (const resource of [...resources]) {
          // A handle already released above must not unsubscribe a reused slot.
          resource.control = undefined;
          try { await cleanupResource(resource); } catch (error) { cleanup.push(safeFailure(error, "kill-and-reap")); }
        }
        for (const model of models) model.dispose();
        result.cleanup = { passed: cleanup.length === 0, failures: cleanup };
        if (cleanup.length) { result.status = "failed"; report.resource_failure = true; }
        for (const c of result.cases) {
          if (c.status === "not-run") c.not_run_reason = "prior-vector-stage-failure";
          for (const s of c.stages) if (s.status === "not-run" && !s.reason) s.reason = "prior-vector-stage-failure";
        }
      }
      if (report.resource_failure) {
        for (const pending of results.slice(index + 1)) pending.not_run_reason = "resource-cleanup-failure";
        break;
      }
    }
    stage = "missing-capture";
    const missing = await deadline(a.captureTerminal("missing-terminal"));
    assert.deepEqual(missing.lines, []); assert.equal(missing.totalLines, 0); counters.capture_pages++;
    assert.equal(wireFailure, false);
    for (const client of [...clients]) { await deadline(client.close()); clients.delete(client); }
    child.kill("SIGTERM");
    const [code, signal] = await deadline(exited);
    assert.equal(code, 0); assert.equal(signal, null);
    report.shutdown_passed = true;
  } catch (error) {
    report.fatal = safeFailure(error, stage);
  } finally {
    await Promise.allSettled([...clients].map((client) => deadline(client.close(), 2000)));
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
      try { await deadline(exited, 3000); } catch { child.kill("SIGKILL"); await deadline(exited, 3000).catch(() => {}); }
    }
    if (home) await rm(home, { recursive: true, force: true });
  }
  for (const result of results) if (result.status === "not-run" && !result.not_run_reason) result.not_run_reason = "fatal-setup";
  Object.assign(report, summarizeVectors(results), counters, { wire_failure: wireFailure });
  report.passed = !report.fatal && !report.resource_failure && !wireFailure && report.completed_vectors === report.selected_vectors;
  report.vectors = report.selected_vectors; // Keep old consumers accurate when filtering.
  return report;
}

export async function emitReport(report, output) {
  const json = JSON.stringify(report, null, 2) + "\n";
  if (output) { await mkdir(dirname(resolve(output)), { recursive: true }); await writeFile(output, json); }
  process.stdout.write(json);
  if (!report.passed) process.exitCode = 1;
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const options = parseArgs(process.argv.slice(2));
    if (options.help) console.log("Usage: node scripts/rp-3a-terminal-screen-oracle.mjs --daemon BIN [--vectors a,b] [--mode chain|independent] [--output JSON]");
    else { assert.ok(!options["self-test"], "use terminal-state-oracle --self-test"); await emitReport(await runScreenOracle(options), options.output); }
  } catch (error) { await emitReport({ passed: false, fatal: safeFailure(error, "arguments") }); }
}
