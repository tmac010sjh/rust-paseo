// Real negative paths. Only touch the two children and private root of our own verifier.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, readlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const verify = fileURLToPath(new URL('./verify.mjs', import.meta.url));
const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';

async function exercise(mode) {
  const child = spawn(process.execPath, [verify, source], { stdio: ['ignore', 'pipe', 'pipe'] });
  const closed = new Promise(resolve => child.once('close', resolve));
  let output = '';
  for (const stream of [child.stdout, child.stderr]) stream.setEncoding('utf8').on('data', data => { output += data; });
  try {
    const deadline = Date.now() + 20000;
    let root, daemon, sdk;
    do {
      assert.equal(child.exitCode, null);
      assert.ok(Date.now() < deadline);
      await delay(15);
      const pids = readFileSync(`/proc/${child.pid}/task/${child.pid}/children`, 'utf8').trim().split(/\s+/);
      if (pids.length !== 2) continue;
      [daemon, sdk] = pids.map(pid => `/proc/${pid}`);
      root = readlinkSync(`${daemon}/cwd`);
      assert.match(root, /^\/tmp\/rp-10b-trees-[a-zA-Z0-9]{6}$/);
    } while (!root || !existsSync(join(root, '功能 工作树')));
    assert.equal(readlinkSync(`${sdk}/cwd`), root);
    assert.match(readlinkSync(`${daemon}/exe`), new RegExp(`^${root}/paseo-pin-[^/]+/rust-paseo$`));
    if (mode === 'timeout') {
      // Freeze only the pinned test daemon; exercise RPC deadline + forced shutdown.
      process.kill(Number(daemon.slice('/proc/'.length)), 'SIGSTOP');
    } else if (mode === 'fixture') {
      // Make the real `git worktree move` fail, without modifying a tracked file.
      writeFileSync(join(root, '迁移 后'), 'occupied', { flag: 'wx' });
    } else child.kill('SIGTERM');
    assert.equal(await closed, 1);
    for (const path of [root, daemon, sdk]) assert.ok(!existsSync(path));
    assert.ok(!output.includes(root));
    const result = JSON.parse(output);
    assert.equal(result.verificationComplete, false);
    assert.equal(result.compatible, false);
    assert.equal(result.verdict, mode === 'timeout' ? 'timeout' : 'error');
    if (mode === 'fixture') assert.equal(result.failure.phase, 'fixture.after-initial');
    if (mode === 'timeout') {
      assert.match(result.failure.phase, /\.(first|delayed)\./);
      assert.equal(result.cleanShutdown, false);
    }
  } finally {
    if (child.exitCode === null) child.kill('SIGTERM');
    await closed;
  }
}

for (const mode of ['fixture', 'timeout', 'interrupt']) {
  test(`verifier fails and cleans up after ${mode}`, { skip: process.platform !== 'linux', timeout: 65000 },
    () => exercise(mode));
}
