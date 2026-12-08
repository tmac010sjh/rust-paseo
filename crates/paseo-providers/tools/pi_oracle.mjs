#!/usr/bin/env node
// Read-only @getpaseo Oracle. Imports functions, never starts a daemon or a real Pi.
import assert from "node:assert/strict";
import { readFile, writeFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const crate = fileURLToPath(new URL("../", import.meta.url));
const fixture = join(crate, "tests/fixtures");
const root = process.env.PASEO_PI_ORACLE_ROOT ??
  "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server";
const isolatedHome = await mkdtemp(join(tmpdir(), "rp-pi-oracle-"));
process.env.HOME = isolatedHome;
process.env.PI_CODING_AGENT_DIR = join(isolatedHome, ".pi/agent");
process.env.PI_OFFLINE = "1";
try {
  const pkg = JSON.parse(await readFile(join(root, "package.json"), "utf8"));
  assert.equal(pkg.name, "@getpaseo/server");
  assert.equal(pkg.version, "0.18.2", "changing the baseline needs a reviewed fixture refresh");
  const load = name => import(pathToFileURL(join(root, "dist/server/server/agent/providers/pi", name)).href);
  const [{ buildPiLaunch }, { PiRpcAgentSession }, { PiHistoryMapper }] =
    await Promise.all([load("runtime.js"), load("agent.js"), load("history-mapper.js")]);
  const vectors = JSON.parse(await readFile(join(fixture, "oracle_vectors.json"), "utf8"));
  const launches = vectors.launches.map(({ name, session }) => ({
    name,
    argv: buildPiLaunch({ command: ["pi"], session }).argv.slice(1),
  }));
  const runtime = [];
  for (const state of vectors.states) {
    runtime.push(await PiRpcAgentSession.prototype.getRuntimeInfo.call({
      provider: "pi", state, currentModeId: undefined, async refreshState() {},
    }));
  }
  const frames = (await readFile(join(fixture, "stream.jsonl"), "utf8"))
    .trim().split("\n").map(line => JSON.parse(line.replaceAll("@PROMPT@", "oracle")));
  const history = [];
  for (const frame of frames) {
    if (frame.type === "message_end") history.push(frame.message);
    if (frame.type === "tool_execution_end") history.push({
      role: "toolResult", toolCallId: frame.toolCallId, toolName: frame.toolName,
      content: frame.result.content, isError: frame.isError,
    });
  }
  const host = { mapToolCall() { return null; }, mapCustomMessage() { return null; } };
  const events = await new PiHistoryMapper("pi", [], {}, host).mapMessages(history);
  // Compare semantic rows; generated message IDs and stream chunk sizes are immaterial.
  const semantic = events.filter(e => e.type === "timeline").map(({ item }) => {
    if (item.type === "assistant_message") return { type: "text", text: item.text };
    if (item.type === "reasoning") return { type: "thinking", text: item.text };
    assert.equal(item.type, "tool_call");
    if (item.status === "running") return {
      type: "tool_call", call_id: item.callId, name: item.name, command: item.detail.command,
    };
    return {
      type: "tool_result", call_id: item.callId, name: item.name,
      text: item.detail.output, is_error: item.status === "failed",
    };
  });
  const boundaries = [
    { type: "turn_end" },
    { type: "agent_end", willRetry: true },
    { type: "agent_end", willRetry: false },
    { type: "agent_settled" },
    { type: "agent_settled" },
  ];
  let completions = 0;
  const context = {
    activeTurnId: "fixture-turn", activeTurnStarted: true, pendingSettledMessages: null,
    completeTurn() { completions++; this.activeTurnId = null; this.activeTurnStarted = false; },
  };
  const boundaryCompletions = boundaries.map(event => {
    if (event.type !== "turn_end") {
      PiRpcAgentSession.prototype.handleTurnBoundaryEvent.call(context, { event, turnId: "fixture-turn" });
    }
    return completions;
  });
  // Compare JSON representations: undefined JS properties are absent on the wire.
  const result = JSON.parse(JSON.stringify({ baseline: `${pkg.name}@${pkg.version}`, launches, runtime, semantic, boundaries, boundaryCompletions }));
  const snapshot = resolve(fixture, "oracle_snapshot.json");
  if (process.argv.includes("--write")) {
    await writeFile(snapshot, JSON.stringify(result, null, 2) + "\n");
  } else {
    assert.deepEqual(result, JSON.parse(await readFile(snapshot, "utf8")), "Oracle drift; review before --write");
  }
  console.log(JSON.stringify({
    baseline: result.baseline, launch_cases: launches.length, inspect_cases: runtime.length,
    timeline_rows: semantic.length, boundary_cases: boundaries.length,
    result: process.argv.includes("--write") ? "snapshot written" : "matched",
  }));
} finally {
  await rm(isolatedHome, { recursive: true, force: true });
}
