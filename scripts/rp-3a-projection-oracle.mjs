#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md. No Node daemon or production resources.
// The installed v0.18.2 TimelineProjection is an independent, read-only oracle.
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
const oracleRoot = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";
const binary = process.argv[2] ?? "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon";
const deadline = (work, ms = 20000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("deadline")), ms); })]).finally(() => clearTimeout(timer));
};
const home = await mkdtemp(join(tmpdir(), "rp-3a-projection-oracle-"));
let child, exited, socket;
let stage = "load-oracle";
let failureKind = "assertion-or-setup";
try {
  for (const name of ["protocol", "server"]) {
    assert.equal(JSON.parse(await readFile(join(oracleRoot, name, "package.json"), "utf8")).version, "0.18.2");
  }
  const schemas = await import(pathToFileURL(join(oracleRoot, "protocol/dist/messages.js")).href);
  const { TimelineProjection, projectTimelineRows } = await import(pathToFileURL(join(oracleRoot, "server/dist/server/server/agent/timeline-projection.js")).href);
  const require = createRequire(join(oracleRoot, "client/package.json"));
  const WebSocket = require("ws");
  const cases = JSON.parse(await readFile(join(root, "crates/paseo-daemon/fixtures/projection-cases.json"), "utf8"));
  // The raw canonical window retains its independent 40 KiB budget.
  const projectedBytes = 2 * 1024 * 1024;
  // Cross both the 512-row hot window and identity/source-coverage boundaries.
  cases.push({ name: "cold-identity", rows: [
    { item: { type: "plugin", pluginId: "p", id: "anchor", kind: "test", version: 1, data: 0 } },
    ...Array.from({ length: 529 }, () => ({ item: { type: "reasoning", text: "r" } })),
    { item: { type: "plugin", pluginId: "p", id: "anchor", kind: "test", version: 2, data: 531 } },
  ] });
  cases.push({ name: "large-limit-budget", rows: Array.from({ length: 650 }, (_, index) => ({ item: { type: "notification", level: "info", message: `n-${index}` } })) });
  cases.push({ name: "projected-overflow", rows: Array.from({ length: 90 }, (_, index) => ({
    item: { type: "notification", level: "info", message: String(index) + "x".repeat(24 * 1024) },
  })) });
  // Deterministic adversarial interleaving, identity reuse across turns and
  // missing IDs. Node computes every expected result; no Rust algorithm copy.
  let seed = 0x3a09;
  const random = (max) => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return seed % max; };
  for (let n = 0; n < 8; n++) {
    const rows = [];
    for (let index = 0; index < 36; index++) {
      const kind = random(5);
      const item = kind === 0 ? { type: "user_message", text: `u-${index}` }
        : kind === 1 ? { type: "assistant_message", text: `a-${index}`, ...(random(2) ? { messageId: `m-${random(3)}` } : {}) }
        : kind === 2 ? { type: "reasoning", text: `r-${index}` }
        : kind === 3 ? { type: "plugin", pluginId: `p-${random(2)}`, id: `i-${random(3)}`, kind: "test", version: 1, data: index }
        : { type: "tool_call", callId: `c-${random(3)}`, name: random(3) ? "shell" : "heartbeat", detail: { type: "unknown", input: null, output: null }, status: "completed", error: null };
      rows.push({ item, ...(random(3) ? { turnId: `turn-${Math.floor(index / 12)}` } : {}) });
    }
    cases.push({ name: `deterministic-interleaving-${n}`, rows });
  }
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
  socket = new WebSocket(`ws://${ready.address}`);
  const queue = [], pending = [];
  let validatedFrames = 0, closed = false;
  socket.on("message", (data) => {
    try {
      const wrapped = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
      validatedFrames++;
      if (pending.length) pending.shift().resolve(wrapped.message);
      else queue.push(wrapped.message);
    } catch {
      failureKind = "invalid-outbound-schema";
      for (const waiter of pending.splice(0)) waiter.reject(new Error("invalid outbound schema"));
      socket.terminate();
    }
  });
  socket.on("close", (code) => {
    closed = true;
    if (pending.length) {
      failureKind = `socket-closed-${code}`;
      for (const waiter of pending.splice(0)) waiter.reject(new Error("socket closed"));
    }
  });
  const next = () => deadline(queue.length ? Promise.resolve(queue.shift()) : closed ? Promise.reject(new Error("socket closed")) : new Promise((resolve, reject) => pending.push({ resolve, reject })));
  await deadline(once(socket, "open"));
  socket.send(JSON.stringify({ type: "hello", clientId: "projection-oracle", clientType: "cli", protocolVersion: 1, auth: { kind: "localCredential", token } }));
  assert.equal((await next()).payload.features.wholeTurnTimeline, true);
  let requestId = 0;
  async function call(message, expectBudgetError = false) {
    message.requestId = `projection-${requestId++}`;
    schemas.WSInboundMessageSchema.parse({ type: "session", message });
    socket.send(JSON.stringify({ type: "session", message }));
    const response = await next();
    if ((response.type === "rpc_error") !== expectBudgetError) {
      const safeCodes = new Set(["CONFLICT", "INTERNAL_ERROR", "INVALID_REQUEST", "UNSUPPORTED_REQUEST", "NOT_FOUND"]);
      failureKind = response.type === "rpc_error" ? `unexpected-rpc-${safeCodes.has(response.payload.code) ? response.payload.code : "unknown-code"}` : "missing-budget-error";
      throw new Error("unexpected response kind");
    }
    if (response.payload.requestId !== message.requestId) {
      failureKind = "request-id-mismatch";
      throw new Error("request id mismatch");
    }
    return response.payload;
  }
  let projectedPages = 0, canonicalPages = 0, sourceRows = 0, budgetFailures = 0;
  const probe = process.env.PASEO_PROJECTION_PROBE === "1";
  const exhaustive = !probe && process.env.PASEO_PROJECTION_EXHAUSTIVE === "1";
  const selectedCases = process.env.PASEO_PROJECTION_CASE ? cases.filter((fixture) => fixture.name === process.env.PASEO_PROJECTION_CASE) : cases;
  assert.ok(selectedCases.length > 0, "requested fixture missing");
  for (const [index, fixture] of selectedCases.entries()) {
    stage = `seed-${fixture.name}`;
    const agentId = `00000000-0000-4000-8000-${String(index + 1000).padStart(12, "0")}`;
    await call({ type: "agent.create.request", agentId, config: { provider: "pi", cwd: home } });
    const rows = fixture.rows.map((row, index) => ({ ...row, seq: index + 1, timestamp: "2026-12-09T00:00:00Z" }));
    for (const row of rows) schemas.AgentTimelineItemPayloadSchema.parse(row.item);
    sourceRows += rows.length;
    await mkdir(join(home, "timelines"), { recursive: true });
    await writeFile(join(home, "timelines", `${agentId}.jsonl`), rows.map((row) => JSON.stringify({ provider: "pi", ...row }) + "\n").join(""));
    const epoch = (await call({ type: "fetch_agent_timeline_request", agentId, projection: "canonical", limit: 1 })).epoch;
    const bounds = { minSeq: rows.length ? 1 : 0, maxSeq: rows.length, nextSeq: rows.length + 1 };
    // Exercise constructor replay and incremental append independently. They
    // must also agree before comparing Rust's reconstructed state.
    const projected = new TimelineProjection(rows);
    const appended = new TimelineProjection();
    for (const row of rows) appended.append(row);
    assert.deepEqual(appended.getRows(), projected.getRows());
    // Reject the full page, then prove the same connection serves the
    // original last entry. The normal matrix still checks every cursor.
    const overflow = fixture.name === "projected-overflow";
    const failuresBefore = budgetFailures;
    let recovered = false;
    // A future cursor is a transport gap and resets to tail before
    // selection. Compare only positions in this fixture's actual window.
    const cursors = rows.length > 40 ? [undefined, 0, 1, 2, Math.min(510, rows.length - 3), rows.length - 2, rows.length - 1, rows.length]
      : rows.length > 30 ? [undefined, 0, 1, 11, 12, 13, 23, 24, 25, 35, 36]
      : [undefined, ...Array.from({ length: rows.length + 1 }, (_, i) => i)];
    // Fixed small fixtures cover the entire limit vocabulary. Cold identity
    // history has only two projected rows, so limits >= 2 select the same
    // window; keep 0/1/2 at every cold boundary. The large display-row fixture
    // independently covers default and >500 limits and results above the old projected limit.
    const limits = probe ? [undefined]
      : exhaustive ? [undefined, 0, 1, 2, 4, 500, 501, 1000]
      : overflow ? [0, 1]
      : fixture.name === "cold-identity" ? [0, 1, 2]
      : fixture.name === "large-limit-budget" ? [undefined, 0, 1, 501]
      : fixture.name.startsWith("deterministic-interleaving-") ? [1, 2, 4]
      : [undefined, 0, 1, 2, 4, 500, 501, 1000];
    for (const direction of overflow && !probe && !exhaustive ? ["tail"] : ["tail", "before", "after"]) {
      for (const cursorSeq of direction === "tail" ? [undefined] : cursors) {
        for (const limit of limits) {
          if (probe && !(direction === "after" && cursorSeq === 1 && limit === undefined)) continue;
          for (const wholeTurns of [false, true]) {
            stage = `${fixture.name}/${direction}/${cursorSeq ?? "none"}/${limit ?? "default"}/${wholeTurns}`;
            // TimelineStore supplies 200 when the request omits limit.
            const expected = projected.selectPage({ bounds, direction, cursorSeq, limit: limit ?? 200, wholeTurns });
            // Node's lifecycle merge creates optional keys with undefined;
            // compare the serialized wire shape, which omits those keys.
            const entries = JSON.parse(JSON.stringify(expected.entries.map(({ seq, providerMessageId, ...entry }) => ({ provider: rows[entry.seqStart - 1].provider ?? "pi", ...entry }))));
            const exceedsBudget = entries.reduce((bytes, entry) => bytes + Buffer.byteLength(JSON.stringify(entry)), 0) > projectedBytes;
            const actual = await call({ type: "fetch_agent_timeline_request", agentId, direction, limit, wholeTurns, ...(cursorSeq === undefined ? {} : { cursor: { epoch, seq: cursorSeq } }) }, exceedsBudget);
            if (exceedsBudget) {
              assert.equal(actual.code, "INTERNAL_ERROR");
              assert.equal(actual.error, "Projected timeline page exceeds response budget");
              budgetFailures++;
              continue;
            }
            try {
              assert.deepEqual(actual.entries, entries);
              assert.deepEqual(actual.window, bounds);
              assert.equal(actual.projection, "projected");
              assert.equal(actual.reset, false);
              assert.equal(actual.gap, false);
              assert.equal(actual.staleCursor, false);
              assert.deepEqual(actual.startCursor, expected.startSeq === null ? null : { epoch, seq: expected.startSeq });
              assert.deepEqual(actual.endCursor, expected.endSeq === null ? null : { epoch, seq: expected.endSeq });
              assert.equal(actual.hasOlder, expected.hasOlder);
              assert.equal(actual.hasNewer, expected.hasNewer);
            } catch {
              // Only synthetic timeline data; never the hello, agent config or error envelope.
              console.error(JSON.stringify({ expected: { entries, start: expected.startSeq, end: expected.endSeq, older: expected.hasOlder, newer: expected.hasNewer }, actual: { entries: actual.entries, start: actual.startCursor?.seq ?? null, end: actual.endCursor?.seq ?? null, older: actual.hasOlder, newer: actual.hasNewer } }));
              throw new Error("projection mismatch");
            }
            if (overflow && budgetFailures > failuresBefore && limit === 1 && entries.length === 1) recovered = true;
            projectedPages++;
          }
          // Canonical is an explicit Rust extension: Node session ignores it.
          // Compare its rows to Node's canonicalization, with raw-row paging.
          if (overflow || rows.length > 40 && (limit === undefined || limit >= 500)) continue; // Canonical byte-budget sliding has separate integration tests.
          stage = `${fixture.name}/canonical/${direction}/${cursorSeq ?? "none"}/${limit ?? "default"}`;
          const canonical = projectTimelineRows({ rows, mode: "canonical" });
          const eligible = canonical.filter((entry) => cursorSeq === undefined || (direction === "before" ? entry.seqStart < cursorSeq : direction !== "after" || entry.seqStart > cursorSeq));
          const canonicalLimit = Math.max(1, Math.min(limit ?? 200, 500));
          const selected = direction === "after" ? eligible.slice(0, canonicalLimit) : eligible.slice(-canonicalLimit);
          const actual = await call({ type: "fetch_agent_timeline_request", agentId, projection: "canonical", direction, limit, ...(cursorSeq === undefined ? {} : { cursor: { epoch, seq: cursorSeq } }) });
          assert.deepEqual(actual.entries, selected.map((entry) => ({ provider: rows[entry.seqStart - 1].provider ?? "pi", ...entry })));
          assert.equal(actual.projection, "canonical");
          canonicalPages++;
        }
      }
    }
    if (overflow) {
      assert.ok(budgetFailures - failuresBefore >= 2);
      if (!probe) assert.ok(recovered);
    }
  }
  stage = "shutdown";
  socket.close();
  child.kill("SIGTERM");
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0);
  assert.equal(signal, null);
  console.log(JSON.stringify({ baseline: "0.18.2", passed: true, probe_only: probe, exhaustive_limits: exhaustive, cases: selectedCases.length, fixture_names: selectedCases.map((fixture) => fixture.name), source_rows: sourceRows, projected_pages: projectedPages, projected_budget_rejections: budgetFailures, canonical_extension_pages: canonicalPages, schema_checked_frames: validatedFrames, scope: probe ? "read-only Node TimelineProjection vs isolated Rust WS; only after cursor 1 with default limit, wholeTurns false/true, selected fixture; not the full paging matrix or performance validation" : "read-only Node TimelineProjection constructor/append and canonicalization vs real isolated Rust WS; all directions, default/zero/large limits, wholeTurns, source coverage, empty and cold history; oversized pages explicitly rejected; excludes content truncation, Node daemon, official UI and performance" }, null, 2));
} catch (error) {
  // No raw SDK/WS exceptions: they may contain authentication envelopes.
  if (error?.message === "deadline") failureKind = "deadline";
  console.error(`Projection Oracle failed at ${stage} (${failureKind})`);
  process.exitCode = 1;
} finally {
  socket?.terminate();
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGTERM");
    await deadline(exited, 3000).catch(async () => { child.kill("SIGKILL"); await deadline(exited, 2000).catch(() => {}); });
  }
  await rm(home, { recursive: true, force: true });
}
