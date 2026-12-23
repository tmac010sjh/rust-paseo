#!/usr/bin/env node
// Keep the real SDK in a clean process. The parent also enforces a hard limit
// if the child stalls in module loading, the event loop or teardown.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, realpathSync, rmSync, statSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules';
function execute(modules) {
  const home = mkdtempSync(`${here}.home-`);
  try {
    return spawnSync(process.execPath, [
      '--permission', '--allow-net', `--allow-fs-read=${modules}`, `--allow-fs-read=${here}`,
      `--allow-fs-write=${home}`, `${here}replay.mjs`, '--home', home,
    ], {
      cwd: home, encoding: 'utf8', timeout: 15000, killSignal: 'SIGKILL', maxBuffer: 65536,
      env: { HOME: home, TMPDIR: home, PASEO_HOME: home, SDK_MODULES: modules },
    });
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
}

let phase = 'arguments';
try {
  const args = process.argv.slice(2);
  let expected;
  if (args.length) {
    assert.equal(args.length, 2);
    assert.equal(args[0], '--replay');
    const stat = statSync(args[1]);
    assert.ok(stat.isFile() && stat.size <= 65536);
    expected = JSON.parse(readFileSync(args[1], 'utf8'));
  }
  phase = 'latest';
  const modules = realpathSync(latest);
  phase = 'runner';
  const child = execute(modules);
  // Never relay child stderr, exception messages, paths, or assertion operands.
  if (child.error?.code === 'ETIMEDOUT') phase = 'deadline';
  if (child.error || child.status !== 0) {
    if (/^failed:[a-zA-Z0-9._:-]+$/.test(child.stdout?.trim())) phase = child.stdout.trim();
    throw new Error();
  }
  const trace = JSON.parse(child.stdout);
  phase = 'replay-mismatch';
  if (expected !== undefined) assert.deepEqual(trace, expected);
  console.log(JSON.stringify(trace));
} catch {
  console.error(JSON.stringify({ ok: false, phase }));
  process.exitCode = 1;
}
