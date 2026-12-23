#!/usr/bin/env node
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
const peer = fileURLToPath(new URL('../sdk_order/peer.mjs', import.meta.url));
const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules';
const readJson = path => JSON.parse(readFileSync(path, 'utf8'));

function execute(modules) {
  const home = mkdtempSync(`${here}.home-`);
  try {
    return spawnSync(process.execPath, [
      '--permission', '--allow-net', `--allow-fs-read=${modules}`, `--allow-fs-read=${here}`,
      `--allow-fs-read=${peer}`, `--allow-fs-write=${home}`, `${here}scenario.mjs`, '--home', home,
    ], {
      cwd: home, env: { HOME: home, PASEO_HOME: home, TMPDIR: home, SDK_MODULES: modules },
      encoding: 'utf8', maxBuffer: 65536, timeout: 15000, killSignal: 'SIGKILL',
    });
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
}

let phase = 'baseline';
try {
  const modules = realpathSync(latest);
  for (const name of ['@getpaseo/client', '@getpaseo/protocol']) {
    const pkg = readJson(`${modules}/${name}/package.json`);
    assert.equal(pkg.name, name);
    assert.equal(pkg.version, '0.21.0');
  }
  phase = 'fixture';
  const expected = readJson(`${here}expected.json`);
  phase = 'runner';
  const child = execute(modules);
  // Never forward process errors, assertion operands or the SDK's own logs.
  if (child.error?.code === 'ETIMEDOUT') phase = 'deadline';
  if (child.error || child.status !== 0) {
    if (/^failed:[a-zA-Z0-9.:-]+$/.test(child.stdout?.trim())) phase = child.stdout.trim();
    throw new Error();
  }
  const trace = JSON.parse(child.stdout);
  phase = 'trace-mismatch';
  assert.deepEqual(trace, expected);
  console.log(JSON.stringify(trace));
} catch {
  console.error(JSON.stringify({ ok: false, phase }));
  process.exitCode = 1;
}
