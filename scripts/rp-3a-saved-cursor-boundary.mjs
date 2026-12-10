#!/usr/bin/env node
// Independent boundary check for DEC saved-cursor state.
// The Node serializer is intentionally treated as a lossy replay producer;
// the daemon must preserve the source terminal's hidden saved slot instead.
import assert from "node:assert/strict";
import { once } from "node:events";
import { spawn } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  compareStates,
  loadOracle,
  terminalState,
  writeTerminal,
} from "./rp-3a-terminal-screen-oracle.mjs";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const stateOracle = resolve(root, "scripts/rp-3a-terminal-state-oracle.mjs");

function options(argv) {
  let daemon;
  let output;
  for (let index = 0; index < argv.length; index++) {
    const arg = argv[index];
    if (arg === "--output") {
      assert.ok(argv[index + 1] && !argv[index + 1].startsWith("--"), "missing --output value");
      output = argv[++index];
    } else if (arg === "--help") {
      return { help: true };
    } else if (!arg.startsWith("-") && !daemon) {
      daemon = arg;
    } else {
      throw new Error(`unknown argument: ${arg}`);
    }
  }
  assert.ok(daemon, "usage: node scripts/rp-3a-saved-cursor-boundary.mjs DAEMON [--output JSON]");
  return { daemon: resolve(daemon), output };
}

async function nodeSerializerWitness(oracle) {
  const rows = 3;
  const cols = 8;
  const prefix = Buffer.from("\x1b[31;44m\x1b[3G\x1b7\x1b[0m\x1b[6G");
  const suffix = Buffer.from("\x1b8!");
  const source = oracle.createHeadlessTerminal({ rows, cols, scrollback: 256 });
  const restored = oracle.createHeadlessTerminal({ rows, cols, scrollback: 256 });
  try {
    await writeTerminal(source, prefix);
    const serialize = oracle.createTerminalSerializer(source);
    const replay = serialize();
    await writeTerminal(restored, replay);

    const sourceBefore = terminalState(source, { semantic: true, viewport: true, bothBuffers: true, hidden: true });
    const restoredBefore = terminalState(restored, { semantic: true, viewport: true, bothBuffers: true, hidden: true });
    const before = compareStates(restoredBefore, sourceBefore);
    assert.ok(before.first_hidden_difference, "Node replay must lose the hidden saved cursor slot");

    await Promise.all([writeTerminal(source, suffix), writeTerminal(restored, suffix)]);
    const sourceAfter = terminalState(source, { semantic: true, viewport: true, bothBuffers: true, hidden: true });
    const restoredAfter = terminalState(restored, { semantic: true, viewport: true, bothBuffers: true, hidden: true });
    const after = compareStates(restoredAfter, sourceAfter);
    assert.ok(after.first_cell_difference, "lost saved cursor must affect a subsequent DECRC write");

    return {
      passed: true,
      prefix_hex: prefix.toString("hex"),
      suffix_hex: suffix.toString("hex"),
      replay_bytes: replay.length,
      hidden_difference: before.first_hidden_difference,
      post_decrc_difference: after.first_cell_difference,
    };
  } finally {
    source.dispose();
    restored.dispose();
  }
}

function runStateOracle(daemon) {
  return new Promise((resolveResult, reject) => {
    const child = spawn(process.execPath, [stateOracle, "--daemon", daemon, "--vectors", "saved-cursor-minimal,saved-rendition", "--mode", "independent"], {
      stdio: ["ignore", "pipe", "ignore"],
    });
    let stdout = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.once("error", reject);
    child.once("exit", (code, signal) => {
      try {
        resolveResult({ code, signal, report: JSON.parse(stdout) });
      } catch (error) {
        reject(error);
      }
    });
  });
}

function verifyDaemonBoundary(result) {
  // The wrapped state oracle exits 1 because the independent Node serializer
  // track is expected to fail. That is evidence for this boundary, not a Rust
  // failure. Rust must nevertheless match the original source in every probe.
  assert.equal(result.code, 1, "known Node serializer loss must remain observable");
  assert.equal(result.signal, null);
  const cases = result.report.results.flatMap((vector) => vector.cases);
  assert.equal(cases.length, 12, "two vectors x six restore cases");
  const probes = cases.flatMap((testCase) => testCase.semantic?.probes ?? []);
  assert.equal(probes.length, 24, "two probes per restore case");
  for (const probe of probes) {
    assert.equal(probe.rust_vs_source.passed, true, `Rust source mismatch at ${probe.name}`);
    assert.equal(probe.node_vs_source.passed, false, `Node loss disappeared at ${probe.name}`);
    assert.ok(probe.classifications.includes("node-serializer-loss"), `missing Node classification at ${probe.name}`);
    assert.ok(!probe.classifications.includes("rust-source-semantic-loss"), `Rust was misclassified at ${probe.name}`);
  }
  return {
    passed: true,
    compatibility_passed: result.report.compatibility_passed,
    restore_cases: cases.length,
    semantic_probes: probes.length,
    node_vs_source_failed: probes.filter((probe) => !probe.node_vs_source.passed).length,
    rust_vs_source_passed: probes.filter((probe) => probe.rust_vs_source.passed).length,
    rust_source_loss_classifications: probes.filter((probe) => probe.classifications.includes("rust-source-semantic-loss")).length,
  };
}

async function main() {
  const parsed = options(process.argv.slice(2));
  if (parsed.help) {
    console.log("Usage: node scripts/rp-3a-saved-cursor-boundary.mjs DAEMON [--output JSON]");
    return;
  }
  const oracle = await loadOracle();
  const node = await nodeSerializerWitness(oracle);
  const daemon = verifyDaemonBoundary(await runStateOracle(parsed.daemon));
  const report = {
    passed: true,
    boundary: "Node serializer hidden DEC saved cursor is lossy; Rust replay restores source semantics",
    node_serializer: node,
    daemon_state_oracle: daemon,
  };
  const json = JSON.stringify(report, null, 2) + "\n";
  if (parsed.output) {
    await mkdir(dirname(resolve(parsed.output)), { recursive: true });
    await writeFile(resolve(parsed.output), json);
  }
  process.stdout.write(json);
}

try {
  await main();
} catch (error) {
  process.stderr.write(`${error?.stack ?? error}\n`);
  process.exitCode = 1;
}
