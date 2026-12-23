// Linux integration tests. Only inject faults under this verifier's private
// root or into its own pinned child, identified by ancestry, cwd and executable.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, readlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const verify = fileURLToPath(new URL('./verify.mjs', import.meta.url));
const binary = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';

async function children(child, marker) {
  const deadline = Date.now() + 45000;
  while (Date.now() < deadline) {
    await delay(10);
    assert.equal(child.exitCode, null);
    const pids = readFileSync(`/proc/${child.pid}/task/${child.pid}/children`, 'utf8').trim().split(/\s+/);
    if (pids.length !== 2) continue;
    const [daemon, worker] = pids.map(pid => `/proc/${pid}`);
    const root = readlinkSync(`${daemon}/cwd`);
    assert.match(root, /^\/tmp\/rp-10f-merge-[a-zA-Z0-9]{6}$/);
    if (!existsSync(join(root, marker))) continue;
    assert.equal(readlinkSync(`${worker}/cwd`), root);
    assert.match(readlinkSync(`${daemon}/exe`), new RegExp(`^${root}/paseo-pin-[^/]+/rust-paseo$`));
    return { daemon, worker, root, pid: Number(pids[0]) };
  }
  assert.fail('fixture not ready');
}

for (const mode of ['fixture', 'timeout', 'interrupt', 'side-drift']) {
  test(`real verifier fails closed and cleans up: ${mode}`, { skip: process.platform !== 'linux', timeout: 130000 }, async () => {
    const child = spawn(process.execPath, [verify, binary], { stdio: ['ignore', 'pipe', 'pipe'] });
    const closed = new Promise(resolve => child.once('close', resolve));
    let output = '';
    for (const stream of [child.stdout, child.stderr]) stream.setEncoding('utf8').on('data', data => { output += data; });
    try {
      const marker = mode === 'side-drift' ? 'native-topic-ahead' : 'sdk-synced';
      const { daemon, worker, root, pid } = await children(child, marker);
      if (mode === 'timeout') process.kill(pid, 'SIGSTOP');
      else if (mode === 'fixture') writeFileSync(join(root, 'native-topic-ahead'), 'occupied', { flag: 'wx' });
      else if (mode === 'side-drift') {
        // Change only untracked bytes after the first check. Status stays identical.
        writeFileSync(join(root, 'sdk-synced/main/private file'), 'drift\n', { flag: 'r+' });
      } else child.kill('SIGTERM');
      assert.equal(await closed, 1);
      for (const path of [root, daemon, worker]) assert.ok(!existsSync(path));
      assert.ok(!output.includes(root));
      const result = JSON.parse(output);
      assert.equal(result.verificationComplete, false);
      assert.equal(result.compatible, false);
      assert.equal(result.verdict, mode === 'timeout' ? 'timeout' : 'error');
      if (mode === 'fixture') assert.equal(result.failure.phase, 'native.topic-ahead');
      if (mode === 'side-drift') {
        assert.match(result.failure.phase, /^reconnected\.synced\./);
        assert.equal(result.failure.field, 'side.files');
      }
      if (mode === 'timeout') {
        assert.equal(result.failure.phase, 'merge.synced');
        assert.equal(result.unsupported, 0);
        assert.equal(result.cleanShutdown, false);
      }
    } finally {
      if (child.exitCode === null) child.kill('SIGTERM');
      await closed;
    }
  });
}
