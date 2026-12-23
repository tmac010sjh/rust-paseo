// Linux only: signal exclusively the verified child processes of this test run.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, readlinkSync } from 'node:fs';
import { dirname } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const verify = fileURLToPath(new URL('verify.mjs', import.meta.url));
const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';

async function exercise(interrupt) {
  const child = spawn(process.execPath, [verify, source], { stdio: ['ignore', 'pipe', 'pipe'] });
  const closed = new Promise(resolve => child.once('close', resolve));
  let output = '';
  for (const stream of [child.stdout, child.stderr]) stream.setEncoding('utf8').on('data', s => { output += s; });
  try {
    const children = `/proc/${child.pid}/task/${child.pid}/children`;
    const deadline = Date.now() + 16000;
    let pids;
    do {
      assert.equal(child.exitCode, null);
      assert.ok(Date.now() < deadline);
      pids = readFileSync(children, 'utf8').trim().split(/\s+/).filter(Boolean);
      if (pids.length < 2) await delay(10);
    } while (pids.length < 2);
    const [daemon, sdk] = pids.map(pid => `/proc/${pid}`);
    const root = readlinkSync(`${daemon}/cwd`);
    assert.match(root, /^\/tmp\/rp-9j-folder-[a-zA-Z0-9]{6}$/);
    assert.equal(readlinkSync(`${sdk}/cwd`), root);
    const exe = readlinkSync(`${daemon}/exe`);
    assert.equal(dirname(dirname(exe)), root);
    assert.ok(exe.endsWith('/rust-paseo'));
    if (interrupt) child.kill('SIGTERM');
    else process.kill(Number(pids[0]), 'SIGSTOP'); // force both timeout and SIGKILL fallback
    assert.equal(await closed, 1);
    for (const path of [root, daemon, sdk]) assert.equal(existsSync(path), false);
    const report = JSON.parse(output);
    assert.equal(report.compatible, false);
    assert.equal(report.verification_complete, false);
    assert.equal(report.verdict, interrupt ? 'error' : 'timeout');
    if (!interrupt) {
      assert.equal(report.failure.status, 'timeout');
      assert.equal(report.clean_shutdown, false);
      assert.equal(report.rejections, 0);
    }
  } finally {
    if (child.exitCode === null) child.kill('SIGTERM');
    await closed;
  }
}

for (const interrupt of [true, false]) {
  test(`supervisor reaps both children after ${interrupt ? 'SIGTERM' : 'a stalled daemon'}`,
    { timeout: 50000, skip: process.platform !== 'linux' }, () => exercise(interrupt));
}
