#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, council #2 independent dual verdicts.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFile, mkdir, rm, mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  root, deadline, loadOracle, vectors, terminalState, compareStates, writeTerminal,
  parseArgs, runScreenOracle, summarizeVectors, safeFailure, emitReport,
} from "./rp-3a-terminal-screen-oracle.mjs";

export const stateVectors = [
  // Eleven prefix bytes, no visible content: ESC 8 must recover column 3.
  { name: "saved-cursor-minimal", rows: 3, cols: 8, input: "\x1b[3G\x1b7\x1b[6G", probes: [{ name: "DECRC", suffix: "\x1b8!" }] },
  { name: "saved-rendition", rows: 3, cols: 8, input: "\x1b[31;44m\x1b[3G\x1b7\x1b[0m\x1b[2;6H", probes: [{ name: "DECRC-rendition", suffix: "\x1b8!\r\n\x1b[K" }] },
  { name: "scroll-region", rows: 4, cols: 8, input: "HEAD\r\nregion\r\nbody\r\nFOOT\x1b[2;3r\x1b[3;1H\x1b[44m",
    probes: [{ name: "region-scroll-BCE", suffix: "\r\nX\r\nY" }] },
  { name: "origin-mode", rows: 4, cols: 8, input: "HEAD\r\nregion\r\nbody\r\nFOOT\x1b[2;3r\x1b[?6h\x1b[44m",
    probes: [{ name: "origin-CUP-scroll", suffix: "\x1b[2;1HX\r\nY\r\nZ" }] },
  { name: "tab-stops", rows: 3, cols: 16, input: "\x1b[3g\x1b[5G\x1bH\r", probes: [{ name: "custom-HT", suffix: "\t!" }] },
];
const semanticOptions = { semantic: true, viewport: true, bothBuffers: true, hidden: true };

// All three directions are retained: Node's loss is evidence, never a waiver.
export function classify(source, node, rust) {
  const nodeSource = compareStates(node, source), rustSource = compareStates(rust, source), rustNode = compareStates(rust, node);
  return {
    node_vs_source: nodeSource, rust_vs_source: rustSource, rust_vs_node: rustNode,
    classifications: [
      ...(!nodeSource.passed ? ["node-serializer-loss"] : []),
      ...(!rustSource.passed ? ["rust-source-semantic-loss"] : []),
      ...(!rustNode.passed ? ["rust-node-state-difference"] : []),
    ],
  };
}
function suffixes(vector) {
  return vector.probes ?? [
    { name: "saved-cursor-and-rendition", suffix: "\x1b8!" },
    { name: "modes-and-scroll", suffix: "\x1b[1;1H\x1b[44m!\r\nA\r\nB\r\nC\r\nD\r\nE" },
    { name: "buffer-return-and-wrap", suffix: (vector.suffix ?? "") + "+\r\nLIVE" },
  ];
}
export async function evaluateSemantics({ oracle, vector, sourceInput, replay, expectedReplay }) {
  const create = () => oracle.createHeadlessTerminal({ rows: vector.rows, cols: vector.cols, scrollback: 256 });
  const report = { prefix_bytes: sourceInput.length, probes: [] };
  for (const probe of [{ name: "snapshot", suffix: "" }, ...suffixes(vector)]) {
    const source = create(), node = create(), rust = create();
    try {
      await Promise.all([writeTerminal(source, sourceInput), writeTerminal(node, expectedReplay), writeTerminal(rust, replay)]);
      await Promise.all([source, node, rust].map((model) => writeTerminal(model, Buffer.from(probe.suffix))));
      report.probes.push({ name: probe.name, suffix_hex: Buffer.from(probe.suffix).toString("hex"),
        ...classify(terminalState(source, semanticOptions), terminalState(node, semanticOptions), terminalState(rust, semanticOptions)) });
    } finally { source.dispose(); node.dispose(); rust.dispose(); }
  }
  return report;
}
function semanticSummary(report) {
  const cases = report.results.flatMap((v) => v.cases);
  const probes = cases.flatMap((c) => c.semantic?.probes ?? []);
  const count = (key) => ({ attempted: probes.length, passed: probes.filter((p) => p[key].passed).length, failed: probes.filter((p) => !p[key].passed).length });
  return {
    cases_evaluated: cases.filter((c) => c.semantic).length,
    node_vs_source: count("node_vs_source"), rust_vs_source: count("rust_vs_source"), rust_vs_node: count("rust_vs_node"),
  };
}
export async function runStateOracle(options) {
  const report = await runScreenOracle({ ...options, allVectors: [...vectors, ...stateVectors], evaluate: evaluateSemantics, tracks: "node-replay-compatibility+source-semantics" });
  report.compatibility_passed = report.passed;
  report.source_semantics = semanticSummary(report);
  report.source_semantics_passed = report.source_semantics.cases_evaluated > 0 && report.source_semantics.node_vs_source.failed === 0 && report.source_semantics.rust_vs_source.failed === 0;
  report.passed = report.compatibility_passed && report.source_semantics_passed;
  report.comparison_policy = {
    compatibility: "Original six snapshot/live chain; every cell color/style/width/wrap/cursor/mode; visual space equivalence only in this track",
    source_semantics: "Three independent Node models consume the exact PTY prefix, Node replay or Rust replay, then identical suffixes; raw cells, both buffers, saved cursor/rendition, DEC modes, margins and tabs",
    history: "Source semantics compare both visible viewports; omitted scrollback is a requested window, not state loss. Compatibility compares the entire requested history.",
    verdict: "Any compatibility or source-semantic loss exits nonzero, including known Node serializer loss",
  };
  return report;
}

// Find a prefix-byte-minimal counterexample for the fixed DECRC witness.
// Token-deletion minimality is certified below; keeping ANSI controls whole
// avoids replacing a VT-state counterexample with arbitrary malformed input.
export async function nodeLossWitness(oracle) {
  const tokens = ["\x1b[3G", "\x1b7", "\x1b[6G"];
  const suffix = "\x1b8!";
  async function compare(prefix) {
    const source = oracle.createHeadlessTerminal({ rows: 3, cols: 8, scrollback: 256 });
    const restored = oracle.createHeadlessTerminal({ rows: 3, cols: 8, scrollback: 256 });
    try {
      const serialize = oracle.createTerminalSerializer(source);
      await writeTerminal(source, Buffer.from(prefix));
      const replay = serialize();
      await writeTerminal(restored, replay);
      const snapshot = compareStates(terminalState(restored, semanticOptions), terminalState(source, semanticOptions));
      await Promise.all([source, restored].map((model) => writeTerminal(model, Buffer.from(suffix))));
      return { replay_hex: replay.toString("hex"), snapshot, after_suffix: compareStates(terminalState(restored, semanticOptions), terminalState(source, semanticOptions)) };
    } finally { source.dispose(); restored.dispose(); }
  }
  // The final reposition is unnecessary: serialize does not preserve ESC 7 even
  // when current and saved cursor coincide. Remove redundant complete controls.
  let changed = true;
  while (changed) {
    changed = false;
    for (let i = 0; i < tokens.length; i++) {
      const candidate = tokens.filter((_, j) => j !== i);
      if ((await compare(candidate.join(""))).after_suffix.first_cell_difference) { tokens.splice(i, 1); changed = true; break; }
    }
  }
  const prefix = tokens.join("");
  const result = await compare(prefix);
  const deletions = await Promise.all(tokens.map(async (_, i) => ({ removed_token: i, remaining_mismatch: !!(await compare(tokens.filter((_, j) => j !== i).join(""))).after_suffix.first_cell_difference })));
  assert.ok(result.after_suffix.first_cell_difference, "Node serializer must demonstrably lose saved cursor");
  assert.ok(deletions.every((d) => !d.remaining_mismatch), "witness must be deletion-minimal over complete controls");
  return { name: "Node-0.18.2-DECSC-DECRC", rows: 3, cols: 8, prefix_hex: Buffer.from(prefix).toString("hex"), suffix_hex: Buffer.from(suffix).toString("hex"),
    prefix_bytes: Buffer.byteLength(prefix), minimality: "deletion-minimal over complete VT controls for fixed ESC8! witness", token_deletions: deletions, ...result };
}

function injectionSelfTest() {
  const source = { rows: [{ wrapped: false, cells: [["", 1, 0, -1, 0, -1, false, false, false, false, false, false, false, false, false]] }], internal: { savedX: 2 } };
  const node = structuredClone(source), rust = structuredClone(source);
  rust.rows[0].cells[0][4] = 16777216; rust.rows[0].cells[0][5] = 4;
  const background = classify(source, node, rust);
  assert.equal(background.node_vs_source.passed, true);
  assert.equal(background.rust_vs_node.first_cell_difference.col, 0);
  assert.deepEqual(background.classifications, ["rust-source-semantic-loss", "rust-node-state-difference"]);
  const lossyNode = structuredClone(source); lossyNode.internal.savedX = 0;
  const nodeOnly = classify(source, lossyNode, source);
  assert.deepEqual(nodeOnly.classifications, ["node-serializer-loss", "rust-node-state-difference"]);
  assert.equal(nodeOnly.node_vs_source.first_hidden_difference.path, "internal.savedX");
  const shared = classify(source, lossyNode, lossyNode);
  assert.deepEqual(shared.classifications, ["node-serializer-loss", "rust-source-semantic-loss"]);
  const space = structuredClone(source); space.rows[0].cells[0][0] = " ";
  assert.equal(compareStates(space, source).passed, false, "semantic cell truth distinguishes empty and explicit space");
  const stage = (status) => ({ name: "compare", status });
  const counts = summarizeVectors([
    { status: "passed", cases: [{ status: "passed", stages: [stage("passed")] }, { status: "expected-rejection", stages: [stage("passed"), stage("not-run")] }] },
    { status: "failed", cases: [{ status: "failed", stages: [stage("failed")] }, { status: "not-run", stages: [stage("not-run")] }] },
    { status: "not-run", cases: [{ status: "not-run", stages: [stage("not-run")] }] },
  ]);
  assert.deepEqual(counts, { selected_vectors: 3, attempted_vectors: 2, completed_vectors: 1, failed_vectors: 1, not_run_vectors: 1,
    selected_restore_cases: 5, attempted_restore_cases: 3, successful_restores: 1, expected_rejections: 1, failed_restore_cases: 1, not_run_restore_cases: 2,
    stages: { passed: 2, failed: 1, "not-run": 3 } });
  return { passed: true, injections: ["background-color", "saved-cursor-node-only", "shared-loss", "empty-vs-space"], counts };
}
async function childJson(script, args) {
  const child = spawn(process.execPath, [join(root, "scripts", script), ...args], { stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderrBytes = 0;
  child.stdout.on("data", (data) => { stdout += data; if (stdout.length > 16 * 1024 * 1024) child.kill("SIGKILL"); });
  // SDK/auth exceptions are never copied into the report.
  child.stderr.on("data", (data) => { stderrBytes += data.length; });
  const exited = once(child, "exit"); exited.catch(() => {});
  try {
    const [code, signal] = await deadline(exited, 45000);
    return { code, signal, stderr_bytes: stderrBytes, report: JSON.parse(stdout) };
  } catch (error) {
    child.kill("SIGTERM");
    try { await deadline(exited, 3000); } catch { child.kill("SIGKILL"); await deadline(exited, 3000).catch(() => {}); }
    throw error;
  }
}
export async function selfTest({ daemon }) {
  assert.ok(daemon, "--self-test requires a fixed isolated baseline via --daemon");
  const report = { passed: false, self_test: true, daemon: resolve(daemon), prd: "docs/prd/rp-3a-daemon-ws-core.md" };
  const out = join(root, "crates/paseo-daemon/fixtures/council-02-B");
  await mkdir(out, { recursive: true });
  const oracle = await loadOracle();
  report.injected_differences = injectionSelfTest();
  report.node_serializer_witness = await nodeLossWitness(oracle);
  const baseline = await childJson("rp-3a-terminal-screen-oracle.mjs", ["--daemon", daemon, "--vectors", "colored-scroll-save,overwrite-sgr"]);
  report.baseline_exit_code = baseline.code;
  assert.equal(baseline.code, 1, "old baseline child must exit nonzero");
  assert.equal(baseline.signal, null);
  const first = baseline.report.results[0], next = baseline.report.results[1];
  assert.equal(first.failure.stage, "colored-scroll-save:visible-one-chunked:compare");
  assert.ok(first.cleanup.passed, "failed vector resources must be reaped before continuation");
  assert.equal(first.cases[0].status, "passed"); assert.equal(first.cases[1].status, "passed");
  assert.equal(first.cases[2].compatibility.first_cell_difference.actual[5], -1);
  assert.equal(first.cases[2].compatibility.first_cell_difference.expected[5], 4);
  assert.equal(next.status, "passed", "a vector after the failure must actually complete all six cases");
  assert.equal(baseline.report.selected_vectors, 2); assert.equal(baseline.report.attempted_vectors, 2);
  assert.equal(baseline.report.completed_vectors, 1); assert.equal(baseline.report.failed_vectors, 1);
  assert.equal(baseline.report.process_tree_members_reaped, 4);
  report.baseline_continuation = baseline.report;
  const single = await childJson("rp-3a-terminal-screen-oracle.mjs", ["--daemon", daemon, "--vectors", "overwrite-sgr"]);
  assert.equal(single.code, 0); assert.equal(single.report.vectors, 1); assert.equal(single.report.selected_vectors, 1);
  assert.equal(single.report.completed_vectors, 1); assert.equal(single.report.successful_restores, 6);
  report.single_selection = single.report;
  const independent = await childJson("rp-3a-terminal-screen-oracle.mjs", ["--daemon", daemon, "--vectors", "colored-scroll-save", "--mode", "independent"]);
  assert.equal(independent.code, 0); assert.equal(independent.report.completed_vectors, 1);
  assert.equal(independent.report.process_tree_members_reaped, 12);
  assert.ok(independent.report.results[0].cases.every((c) => c.cut.input_bytes === 33));
  report.independent_initial_state = independent.report;
  const budget = await childJson("rp-3a-terminal-screen-oracle.mjs", ["--daemon", daemon, "--vectors", "chunked-styles"]);
  assert.equal(budget.code, 0); assert.equal(budget.report.successful_restores, 4);
  assert.equal(budget.report.expected_rejections, 2); assert.equal(budget.report.failed_restore_cases, 0);
  assert.ok(budget.report.replay_data_chunks > 4, "chunked fixture must actually use multiple replay frames");
  report.legacy_budget = budget.report;
  const state = await childJson("rp-3a-terminal-state-oracle.mjs", ["--daemon", daemon, "--vectors", "saved-cursor-minimal"]);
  assert.equal(state.code, 1, "known source losses must fail normal acceptance");
  assert.ok(state.report.source_semantics.node_vs_source.failed > 0);
  assert.ok(state.report.source_semantics.rust_vs_source.failed > 0);
  const decrc = state.report.results[0].cases[0].semantic.probes.find((p) => p.name === "DECRC");
  assert.ok(decrc.node_vs_source.first_cell_difference);
  report.dual_track = state.report;
  report.passed = true;
  return report;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const options = parseArgs(process.argv.slice(2));
    if (options.help) console.log("Usage: node scripts/rp-3a-terminal-state-oracle.mjs --daemon BIN [--vectors a,b] [--mode chain|independent] [--self-test] [--output JSON]\n--self-test requires the pinned pre-council baseline; normal runs fail on either track, including Node's known state losses.");
    else await emitReport(options["self-test"] ? await selfTest(options) : await runStateOracle(options), options.output);
  } catch (error) { await emitReport({ passed: false, fatal: safeFailure(error, "state-oracle") }); }
}
