#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md, rounds 28–30.
// Source-state boundary verification, explicitly separate from SDK replay
// compatibility. The original screen/state oracle still fails on either loss.
import assert from "node:assert/strict";
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  compareStates, emitReport, loadOracle, parseArgs, restoreCases, runScreenOracle,
  safeFailure, terminalState, vectors as screenVectors, writeTerminal,
} from "./rp-3a-terminal-screen-oracle.mjs";
import { evaluateSemantics, stateVectors } from "./rp-3a-terminal-state-oracle.mjs";

const vectors = [
  ...screenVectors.filter((vector) => vector.name === "alternate"),
  ...stateVectors.filter((vector) => ["scroll-region", "origin-mode", "tab-stops"].includes(vector.name)),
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
  ...[1, 4].map((row) => ({
    name: `saved-origin-clamp-${row === 1 ? "top" : "bottom"}`, rows: 4, cols: 8,
    input: `\x1b[?6h\x1b[${row};3H\x1b7\x1b[2;3r\x1b8`,
    probes: [{ name: "clamped-live", suffix: "!\r\n+" }, { name: "expand-region-DECRC", suffix: "\x1b[1;4r\x1b8@" }],
  })),
  {
    name: "alternate-origin", rows: 4, cols: 8,
    input: "HEAD\x1b[4;1HFOOT\x1b[2;3r\x1b[?6h\x1b[2;3H\x1b[31m\x1b[?1049h\x1b[H\x1b[32mALT",
    probes: [
      { name: "alternate-default-save", suffix: "\x1b8!" },
      { name: "normal-origin-return", suffix: "\x1b[?1049l!\r\nX\r\nY" },
    ],
  },
  {
    name: "alternate-independent-save", rows: 4, cols: 8,
    input: "\x1b[31;44m\x1b[2;3H\x1b7\x1b[?1049h\x1b[32;45m\x1b[3;5H\x1b7\x1b[0m\x1b[1;2H",
    probes: [{ name: "both-DECRC", suffix: "\x1b8!\x1b[?1049l\x1b8+" }],
  },
  {
    name: "alternate-exited-save", rows: 4, cols: 8,
    input: "\x1b[31;44m\x1b[2;3H\x1b7\x1b[?1049h\x1b[32;45m\x1b[3;5H\x1b7\x1b[0m\x1b[1;2H\x1b[?1049l",
    probes: [{ name: "reenter-DECRC", suffix: "\x1b[?47h\x1b8!\x1b[?47l" }],
  },
  {
    name: "alternate-tabs", rows: 4, cols: 16,
    input: "\x1b[3g\x1b[5G\x1bH\r\x1b[?1049h\x1b[3g\x1b[11G\x1bH\r",
    probes: [
      { name: "both-tabs", suffix: "\t!\x1b[?1049l\t+" },
      { name: "exit-resets-alt-tabs", suffix: "\x1b[?1049l\x1b[?47h\r\t!" },
    ],
  },
  {
    name: "tab-controls", rows: 3, cols: 16,
    input: "\x1b[3g\x1b[4G\x1bH\x1b[8G\x1bH\x1b[13G\x1bH\x1b[8G\x1b[g\r",
    probes: [
      { name: "CHT-CBT", suffix: "\x1b[2I!\x1b[Z+\x1b[65535Z@\x1b[65535I#" },
      { name: "pending-HT", suffix: "\r123456789abcdefg\t\x1b[I\x1b[Z!" },
    ],
  },
  {
    name: "alternate-origin-changed", rows: 4, cols: 8,
    input: "HEAD\x1b[2;3r\x1b[?6h\x1b[2;3H\x1b[31m\x1b[?1049h\x1b[?6l\x1b[3;4r\x1b[2;4H\x1b[32m\x1b7\x1b[1;1H",
    probes: [{ name: "different-origin-slots", suffix: "\x1b8!\x1b[?1049l\x1b8+" }],
  },
  {
    name: "alternate-repeat", rows: 4, cols: 8,
    input: "\x1b[31;44mNORMAL\x1b[?1049h\x1b[32mALT\x1b[?1049h\x1b[0m",
    probes: [{ name: "repeated-1049-return", suffix: "\x1b[?1049l!" }],
  },
  ...[false, true].flatMap((alternate) => [false, true].flatMap((erased) => ["12345678", "123456六"].map((tail, width) => ({
    name: `saved-pending-${alternate ? "alternate" : "normal"}-${erased ? "erased" : "glyph"}-${width ? "wide" : "narrow"}`,
    rows: 4, cols: 8,
    input: "\x1b[2;3r\x1b[?6h\x1b[31;44m" + (alternate ? "\x1b[?1049h" : "") + "\x1b[2;1H" + tail
      + "\x1b7\x1b[?6l\x1b[0m\x1b[H" + (erased ? "\x1b[2J" : ""),
    probes: [{ name: "pending-slot-DECRC", suffix: "\x1b8!\r\n+" },
      ...(alternate ? [{ name: "exit-reenter-pending-slot", suffix: "\x1b[?1049l\x1b[?47h\x1b8!" }] : [])],
  })))),
  {
    name: "saved-pending-exited-alternate", rows: 4, cols: 8,
    input: "\x1b[?1049h\x1b[31;44m12345678\x1b7\x1b[?1049l",
    probes: [{ name: "inactive-slot-DECRC", suffix: "\x1b[?47h\x1b8!" }],
  },
  ...[
    { name: "left", input: "\x1b[31;1m六\x1b[2G \x1b[2G六\x1b[3G " },
    { name: "right", input: "\x1b[7G\x1b[32;3m六\x1b[7G \x1b[6G六\x1b[6G " },
    { name: "wide-neighbour", input: "\x1b[31;1m六\x1b[2G \x1b[2G\x1b[32m六" },
    { name: "soft-gap", input: "\x1b[31;44m1234567六a" },
  ].flatMap(({ name, input }) => [false, true].map((history) => ({
    name: `styled-null-${name}${history ? "-history" : ""}`, rows: 3, cols: 8,
    input: (history ? "first\r\nsecond\r\nthird\r\n" : "") + input + "\x1b[0m",
    probes: [{ name: "null-cell-live", suffix: "\r\nNEXT\r\n\x1b[H!" }],
  }))),
  ...["ansi", "1048"].map((kind) => ({
    name: `saved-${kind}`, rows: 3, cols: 8,
    input: "\x1b[31;44m\x1b[2;3H" + (kind === "ansi" ? "\x1b[s" : "\x1b[?1048h") + "\x1b[0m\x1b[1;6H",
    probes: [{ name: "restore-rendition", suffix: (kind === "ansi" ? "\x1b[u" : "\x1b[?1048l") + "!" }],
  })),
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
    prd: "docs/prd/rp-3a-daemon-ws-core.md", scope: "source-state region/origin, independent saved slots and custom tabs boundary, not complete SDK replay compatibility",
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
