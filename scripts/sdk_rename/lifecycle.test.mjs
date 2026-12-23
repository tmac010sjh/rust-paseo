// Real Linux process tests; never find or signal a daemon by name or port.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, readFileSync, readlinkSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const verify = fileURLToPath(new URL('./verify.mjs', import.meta.url));
const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';

async function privateChildren(supervisor) {
  const children = `/proc/${supervisor.pid}/task/${supervisor.pid}/children`;
  const deadline = Date.now() + 18000;
  while (Date.now() < deadline) {
    await delay(10);
    assert.equal(supervisor.exitCode, null);
    const pids = readFileSync(children, 'utf8').trim().split(/\s+/).map(Number);
    if (pids.length !== 2) continue;
    const root = readlinkSync(`/proc/${pids[0]}/cwd`);
    assert.match(root, /^\/tmp\/rp-10l-rename-[a-zA-Z0-9]{6}$/);
    if (!existsSync(join(root, 'daemon/local-credential'))) continue;
    assert.equal(readlinkSync(`/proc/${pids[1]}/cwd`), root);
    const exe = pid => readlinkSync(`/proc/${pid}/exe`);
    const daemon = pids.find(pid => exe(pid) === join(root, 'rust-paseo'));
    assert.ok(daemon);
    assert.equal(exe(pids.find(pid => pid !== daemon)), process.execPath);
    return { root, pids, daemon };
  }
  assert.fail('private daemon not ready');
}

for (const mode of ['interrupt', 'early-exit', 'timeout', 'cleanup']) {
  const skip = process.platform !== 'linux' || (mode === 'cleanup' && process.getuid() === 0);
  test(`real verifier fails closed: ${mode}`, { skip, timeout: 70000 }, async () => {
    const child = spawn(process.execPath, [verify, source], { stdio: ['ignore', 'pipe', 'pipe'] });
    const closed = new Promise(resolve => child.once('close', resolve));
    let output = '', obstacle;
    for (const stream of [child.stdout, child.stderr]) stream.setEncoding('utf8').on('data', s => { output += s; });
    try {
      const { root, pids, daemon } = await privateChildren(child);
      if (mode === 'interrupt') child.kill('SIGTERM');
      if (mode === 'early-exit') process.kill(daemon, 'SIGTERM');
      if (mode === 'timeout') process.kill(daemon, 'SIGSTOP'); // real deadline and forced reap
      if (mode === 'cleanup') {
        // Even a full SDK matrix must not mask an actual rmdir failure.
        obstacle = join(root, 'nonempty');
        mkdirSync(join(obstacle, 'nested'), { recursive: true });
        chmodSync(obstacle, 0);
      }
      assert.equal(await closed, 1);
      for (const pid of pids) assert.ok(!existsSync(`/proc/${pid}`));
      assert.ok(!output.includes(root) && !output.includes(source) && !output.includes('local-credential'));
      const result = JSON.parse(output);
      assert.equal(result.verification_complete, false);
      assert.equal(result.compatible, false);
      assert.equal(result.verdict, 'failed');
      if (mode === 'interrupt') assert.equal(result.failure.status, 'SIGTERM');
      if (mode === 'early-exit') assert.match(result.failure.phase, /^daemon-1\./);
      if (mode === 'timeout') {
        assert.equal(result.failure.status, 'timeout');
        assert.equal(result.daemons.cleanStops, 0);
      }
      if (mode === 'cleanup') {
        assert.equal(result.failure.phase, 'cleanup');
        assert.deepEqual(result.daemons, { started: 3, cleanStops: 3 });
        assert.equal(result.actions.length, 8);
        assert.equal(result.matchedReplies, 82);
      } else assert.ok(!existsSync(root));
    } finally {
      if (child.exitCode === null) child.kill('SIGTERM');
      await closed;
      if (obstacle && existsSync(obstacle)) {
        chmodSync(obstacle, 0o700);
        const root = dirname(obstacle);
        rmSync(root, { recursive: true, force: true });
        assert.ok(!existsSync(root));
      }
    }
  });
}
