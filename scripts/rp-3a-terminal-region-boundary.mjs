#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, round 28.
// Source-state boundary verification, explicitly separate from SDK replay
// compatibility. The original screen/state oracle still fails on either loss.
import assert from "node:assert/strict";
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  compareStates, emitReport, loadOracle, parseArgs, restoreCases, runScreenOracle,
  safeFailure, terminalState, writeTerminal,
} from "./rp-3a-terminal-screen-oracle.mjs";
import { evaluateSemantics, stateVectors } from "./rp-3a-terminal-state-oracle.mjs";

const vectors = [
  ...stateVectors.filter((vector) => ["scroll-region", "origin-mode"].includes(vector.name)),
  ...["12345678", "123456六"].map((tail, index) => ({
    name: `origin-pending-${index ? "wide" : "narrow"}`, rows: 4, cols: 8,
    input: "HEAD\x1b[4;1HFOOT\x1b[2;3r\x1b[?6h\x1b[31;44m" + tail,
    probes: [{ name: "pending-wrap-scroll", suffix: "+\r\nNEXT" }],
  })),
  {
    name: "saved-origin", rows: 4, cols: 8,
    input: "HEAD\x1b[4;1HFOOT\x1b[2;3r\x1b[?6h\x1b[2;3H\x1b[31;44m\x1b7\x1b[?6l\x1b[3;4r\x1b[0m\x1b[4;6H",
    probes: [{ name: "saved-origin-DECRC", suffix: "\x1b8!\r\nX\r\nY\x1b[1;1H+" }],
  },
];

async function bceWitness(oracle) {
  const prefix = "\r\n\x1b[44m\x1b[K\r\n\x1b[0m\x1b[K";
  const create = () => oracle.createHeadlessTerminal({ rows: 2, cols: 8, scrollback: 256 });
  const source = create(), node = create(), corrected = create();
  try {
    await writeTerminal(source, prefix);
    const replay = oracle.createTerminalSerializer(source)({ scrollbackLines: 1 });
    await writeTerminal(node, replay);
    const sourceState = terminalState(source, { semantic: true });
    const difference = compareStates(terminalState(node, { semantic: true }), sourceState);
    assert.equal(difference.first_cell_difference?.row, 2, "the last row must show the BCE loss");
    assert.equal(difference.first_cell_difference?.col, 0);
    assert.equal(difference.first_cell_difference.actual[5], 4, "Node replay leaves blue BCE cells");
    assert.equal(difference.first_cell_difference.expected[4], 0, "the source tail has default background");
    // Only the missing default-background erase is inserted. No input, source
    // state, package or oracle comparator is changed to demonstrate the cause.
    const data = replay.toString("utf8");
    assert.ok(data.includes("\x1b[0m"));
    await writeTerminal(corrected, data.replace("\x1b[0m", "\x1b[0m\x1b[8X"));
    const correction = compareStates(terminalState(corrected, { semantic: true }), sourceState);
    assert.equal(correction.passed, true, "one default erase must remove the entire cell-state difference");
    return {
      reproduced: true, prefix_bytes: Buffer.byteLength(prefix), prefix_hex: Buffer.from(prefix).toString("hex"),
      node_replay_hex: replay.toString("hex"), node_vs_source: difference, diagnostic_erase_restores_source: correction.passed,
      cause: "addon-serialize 0.14 uses a default background reference across the first scrolling CR/LF, then omits ECH for the following default-background null row",
    };
  } finally {
    source.dispose(); node.dispose(); corrected.dispose();
  }
}

export async function runRegionBoundary(options) {
  const oracle = await loadOracle();
  const report = {
    prd: "docs/prd/rp-3a-daemon-ws-core.md", scope: "source-state region/origin boundary, not complete SDK replay compatibility",
    passed: false, node_bce_witness: await bceWitness(oracle), runs: [],
  };
  for (const test of restoreCases) {
    // A known Node compatibility loss must not prevent other restore windows
    // from being sampled. Each run retains its own unmodified fail verdict.
    const result = await runScreenOracle({ ...options, allVectors: vectors, mode: "independent", restorePlan: [test], evaluate: evaluateSemantics,
      tracks: "node-replay-compatibility+source-semantics" });
    report.runs.push({ restore: test.name, ...result });
  }
  const cases = report.runs.flatMap((run) => run.results.flatMap((vector) => vector.cases));
  const probes = cases.flatMap((test) => test.semantic?.probes ?? []);
  const count = (key) => ({ attempted: probes.length, passed: probes.filter((p) => p[key].passed).length, failed: probes.filter((p) => !p[key].passed).length });
  report.source = { restore_cases: cases.filter((test) => test.semantic).length, rust_vs_source: count("rust_vs_source"), node_vs_source: count("node_vs_source") };
  report.sdk_replay_compatibility_passed = report.runs.every((run) => run.passed);
  report.source_boundary_passed = report.runs.every((run) => !run.fatal && !run.resource_failure && !run.wire_failure && run.shutdown_passed
    && run.results.every((vector) => vector.cleanup?.passed)) && cases.length > 0 && cases.every((test) => test.semantic?.probes.length > 0)
    && probes.every((probe) => probe.rust_vs_source.passed);
  report.passed = report.source_boundary_passed;
  return report;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    const options = parseArgs(process.argv.slice(2));
    if (options.help) console.log("Usage: node scripts/rp-3a-terminal-region-boundary.mjs --daemon BIN [--vectors a,b] [--output JSON]");
    else {
      assert.ok(!options["self-test"], "--self-test is not supported");
      const report = await runRegionBoundary(options);
      if (options.output) {
        await mkdir(dirname(resolve(options.output)), { recursive: true });
        await writeFile(options.output, JSON.stringify(report, null, 2) + "\n");
      }
      // Keep full probe evidence in --output while printing the verdicts and
      // counters. Compatibility failure is always visible beside source state.
      const { runs, ...summary } = report;
      await emitReport({ ...summary, runs: runs.map((run) => ({ restore: run.restore, passed: run.passed,
        attempted_vectors: run.attempted_vectors, failed_vectors: run.failed_vectors, wire_failure: run.wire_failure,
        process_tree_members_reaped: run.process_tree_members_reaped })) });
    }
  } catch (error) { await emitReport({ passed: false, fatal: safeFailure(error, "region-boundary") }); }
}
