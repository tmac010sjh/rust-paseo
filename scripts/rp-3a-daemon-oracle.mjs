#!/usr/bin/env node
// PRD: docs/prd/rp-3a-daemon-ws-core.md. Entirely offline: no daemon spawn,
// connection, credential lookup, package install, or production-home access.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { join } from "node:path";
import { spawnSync } from "node:child_process";

const root = fileURLToPath(new URL("../", import.meta.url));
const oracleRoot = process.env.PASEO_ORACLE_ROOT ?? "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo";

try {
  const fixture = JSON.parse(await readFile(join(root, "crates/paseo-daemon/fixtures/contracts.json"), "utf8"));
  const pkg = JSON.parse(await readFile(join(oracleRoot, "protocol/package.json"), "utf8"));
  assert.equal(pkg.version, fixture.baseline, "Oracle version differs from frozen fixture baseline");
  const schemas = await import(pathToFileURL(join(oracleRoot, "protocol/dist/messages.js")).href);
  const rust = spawnSync("cargo", ["run", "--quiet", "-p", "paseo-daemon", "--example", "hello_probe"], {
    cwd: root,
    env: { ...process.env, CARGO_INCREMENTAL: "0", CARGO_TARGET_DIR: "/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core" },
    input: fixture.hellos.map(({ name, input }) => JSON.stringify({ name, input })).join("\n") + "\n",
    encoding: "utf8", timeout: 120_000, maxBuffer: 4 * 1024 * 1024,
  });
  if (rust.error || rust.status !== 0) {
    throw new Error(`Rust hello probe failed: ${rust.error?.message ?? rust.stderr}`);
  }
  const rows = rust.stdout.trim().split("\n").map((line) => JSON.parse(line));
  assert.equal(rows.length, fixture.hellos.length, "Rust probe returned the wrong row count");
  for (const [index, vector] of fixture.hellos.entries()) {
    const nodeAccepted = schemas.WSHelloMessageSchema.safeParse(vector.input).success;
    assert.equal(nodeAccepted, vector.valid, `Node hello fixture mismatch: ${vector.name}`);
    assert.equal(rows[index].name, vector.name, "Rust probe order mismatch");
    assert.equal(rows[index].accepted, nodeAccepted, `Rust/Node core hello divergence: ${vector.name}`);
  }
  for (const vector of fixture.requests) {
    const accepted = schemas.WSInboundMessageSchema.safeParse({ type: "session", message: vector.input }).success;
    assert.equal(accepted, vector.valid, `Node session contract mismatch: ${vector.name}`);
  }
  console.log(JSON.stringify({
    baseline: pkg.version,
    core_hello_differential_vectors: fixture.hellos.length,
    node_only_session_contract_vectors: fixture.requests.length,
    passed: true,
    scope: "core hello schema acceptance; session contracts are Node-only, no Rust request routing or production daemon tested",
  }, null, 2));
} catch (error) {
  // Assertions contain only vector names and booleans, never auth payloads.
  console.error(error.message);
  process.exitCode = 1;
}
