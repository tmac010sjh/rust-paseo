import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { makeSandbox } from './harness.mjs';
import { startManagedDaemon, startRustDaemon } from './daemon.mjs';

const boundedTest = (name, operation) => test(name, { timeout: 10000 }, operation);
// These child processes emit readiness fixtures but never open any network socket.
const setup = 'require("node:fs").writeFileSync(process.env.PASEO_HOME+"/test-child.pid",String(process.pid));';
const validReady = JSON.stringify({ event: 'listening', address: '127.0.0.1:40001' }) + '\n';
const keepAlive = 'process.on("SIGTERM",()=>process.exit(0)); setInterval(()=>{},1000);';

async function assertReaped(sandbox) {
  const pid = Number(await readFile(path.join(sandbox.env.PASEO_HOME, 'test-child.pid'), 'utf8'));
  assert(Number.isSafeInteger(pid) && pid > 1);
  assert.throws(() => process.kill(pid, 0), { code: 'ESRCH' });
}

async function expectStartupFailure(script, code, options = {}) {
  const sandbox = await makeSandbox();
  try {
    await assert.rejects(startManagedDaemon(process.execPath, ['-e', setup + script], {
      sandbox, readyTimeoutMs: 2000, shutdownTimeoutMs: 200, ...options,
    }), (error) => {
      assert.equal(error.code, code);
      assert.equal(error.message.includes('do-not-publish'), false);
      return true;
    });
    await assertReaped(sandbox);
  } finally { await sandbox.cleanup(); }
}

boundedTest('foreground adapter buffers split readiness and shuts down idempotently', async () => {
  const sandbox = await makeSandbox();
  let daemon;
  try {
    const splitAt = 17;
    const script = setup + keepAlive
      + `process.stdout.write(${JSON.stringify(validReady.slice(0, splitAt))});`
      + `setTimeout(()=>process.stdout.write(${JSON.stringify(validReady.slice(splitAt))}),30);`;
    daemon = await startManagedDaemon(process.execPath, ['-e', script], { sandbox });
    assert.equal(daemon.endpoint, '127.0.0.1:40001');
    daemon.assertHealthy();
    await Promise.all([daemon.close(), daemon.close()]);
    await assertReaped(sandbox);
  } finally {
    try { await daemon?.close(); }
    finally { await sandbox.cleanup(); }
  }
});

boundedTest('foreground adapter rejects production and remote endpoints before any client can connect', async () => {
  for (const address of ['127.0.0.1:6767', '192.0.2.1:4444', 'localhost:4444']) {
    await expectStartupFailure(
      `process.stdout.write(${JSON.stringify(JSON.stringify({ event: 'listening', address }) + '\n')});` + keepAlive,
      'UNSAFE_ENDPOINT',
    );
  }
});

boundedTest('readiness must be one strict JSON record without extra diagnostic or secret fields', async () => {
  for (const frame of ['do-not-publish\n', '{}\n', '{"event":"listening","address":"127.0.0.1:40001","token":"do-not-publish"}\n']) {
    await expectStartupFailure(`process.stdout.write(${JSON.stringify(frame)});` + keepAlive, 'DAEMON_INVALID_READY');
  }
});

boundedTest('early process exit and EOF without a readiness newline cannot appear ready', async () => {
  await expectStartupFailure('process.stderr.write("do-not-publish");process.exit(17);', 'DAEMON_EARLY_EXIT');
  await expectStartupFailure(`process.stdout.write(${JSON.stringify(validReady.trim())});`, 'DAEMON_EARLY_EXIT');
});

boundedTest('startup deadline kills and reaps a daemon that ignores SIGTERM', async () => {
  await expectStartupFailure('process.on("SIGTERM",()=>{});setInterval(()=>{},1000);',
    'DAEMON_READY_TIMEOUT', { readyTimeoutMs: 500 });
});

boundedTest('combined output limit stops startup even when only stderr floods', async () => {
  await expectStartupFailure('process.stderr.write("do-not-publish".repeat(1000));' + keepAlive,
    'OUTPUT_LIMIT', { maxBytes: 512 });
});

boundedTest('abrupt exit after readiness is exposed by health and shutdown checks', async () => {
  const sandbox = await makeSandbox();
  let daemon;
  try {
    daemon = await startManagedDaemon(process.execPath, ['-e', setup
      + `process.stdout.write(${JSON.stringify(validReady)});setTimeout(()=>process.exit(17),100);`], { sandbox });
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      try { daemon.assertHealthy(); }
      catch (error) { assert.equal(error.code, 'DAEMON_EXITED'); break; }
      await delay(20);
    }
    assert.throws(() => daemon.assertHealthy(), { code: 'DAEMON_EXITED' });
    await assert.rejects(daemon.close(), { code: 'DAEMON_SHUTDOWN_FAILED' });
    await assertReaped(sandbox);
  } finally {
    try { await daemon?.close().catch(() => {}); }
    finally { await sandbox.cleanup(); }
  }
});

boundedTest('shutdown escalation reaps an uncooperative ready daemon and cannot report graceful success', async () => {
  const sandbox = await makeSandbox();
  let daemon;
  try {
    daemon = await startManagedDaemon(process.execPath, ['-e', setup
      + 'process.on("SIGTERM",()=>{});setInterval(()=>{},1000);'
      + `process.stdout.write(${JSON.stringify(validReady)});`], { sandbox, shutdownTimeoutMs: 200 });
    await assert.rejects(daemon.close(), { code: 'DAEMON_SHUTDOWN_FAILED' });
    await assertReaped(sandbox);
  } finally {
    try { await daemon?.close().catch(() => {}); }
    finally { await sandbox.cleanup(); }
  }
});

boundedTest('output after readiness stays bounded and terminates even before the caller closes', async () => {
  const sandbox = await makeSandbox();
  let daemon;
  try {
    daemon = await startManagedDaemon(process.execPath, ['-e', setup
      + 'process.on("SIGTERM",()=>{});setInterval(()=>{},1000);'
      + `process.stdout.write(${JSON.stringify(validReady)});`
      + 'setTimeout(()=>process.stderr.write("do-not-publish".repeat(1000)),100);'],
    { sandbox, maxBytes: 512, shutdownTimeoutMs: 200 });
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      try { await assertReaped(sandbox); break; }
      catch { await delay(20); }
    }
    assert.throws(() => daemon.assertHealthy(), { code: 'OUTPUT_LIMIT' });
    await assertReaped(sandbox);
    await assert.rejects(daemon.close(), { code: 'OUTPUT_LIMIT' });
  } finally {
    try { await daemon?.close().catch(() => {}); }
    finally { await sandbox.cleanup(); }
  }
});

boundedTest('invalid, missing or public credentials fail privately and reap the started daemon', async () => {
  for (const credential of [null, 'do-not-publish', 'A'.repeat(43)]) {
    const sandbox = await makeSandbox();
    let daemon;
    try {
      const binary = path.join(sandbox.root, 'fake-daemon');
      const credentialSetup = credential === null ? ''
        : `require("node:fs").writeFileSync(process.env.PASEO_HOME+"/local-credential",${JSON.stringify(credential)});`
          + 'require("node:fs").chmodSync(process.env.PASEO_HOME+"/local-credential",0o644);';
      await writeFile(binary, `#!${process.execPath}\n` + setup + credentialSetup + keepAlive
        + `process.stdout.write(${JSON.stringify(validReady)});`, { mode: 0o700 });
      await assert.rejects(async () => { daemon = await startRustDaemon(binary, sandbox); }, (error) => {
        assert.equal(error.code, 'DAEMON_CREDENTIAL_INVALID');
        assert.equal(error.message.includes('do-not-publish'), false);
        return true;
      });
      await assertReaped(sandbox);
    } finally {
      try { await daemon?.close().catch(() => {}); }
      finally { await sandbox.cleanup(); }
    }
  }
});

boundedTest('foreground executable spawn failure stays bounded and does not echo the command', async () => {
  const sandbox = await makeSandbox();
  try {
    await assert.rejects(startManagedDaemon(path.join(sandbox.root, 'do-not-publish'), [], { sandbox }), (error) => {
      assert.equal(error.code, 'SPAWN_FAILED');
      assert.equal(error.message.includes(sandbox.root), false);
      return true;
    });
    await assert.rejects(startRustDaemon('relative-binary', sandbox), { code: 'INVALID_DAEMON' });
  } finally { await sandbox.cleanup(); }
});
