#!/usr/bin/env node
// PRD: docs/prd/rp-3c-rust-cli.md. Isolated upstream 0.18.2 Node daemon,
// upstream deterministic test providers, and actual CLI subprocesses. No model calls.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, mkdir, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const upstream = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';
const serverRoot = join(upstream, 'node_modules/@getpaseo/server');
function deadline(work, ms = 30000) {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('deadline')), ms); })]).finally(() => clearTimeout(timer));
}

if (process.argv[2] === '--serve-node') {
  // This worker is launched with an isolated HOME and TMPDIR before importing
  // upstream code. Its test provider's history also stays under that TMPDIR.
  const root = process.argv[3];
  const { createTestPaseoDaemon } = await import(pathToFileURL(join(serverRoot, 'dist/server/server/test-utils/paseo-daemon.js')));
  const instance = await createTestPaseoDaemon({ paseoHomeRoot: root, staticDir: join(root, 'static'), cleanup: false,
    listen: '127.0.0.1', listenPort: 0, relayEnabled: false, hostnames: [], mcpEnabled: false, pluginsEnabled: false,
    daemonStatusRpcCapability: true, providerCatalogRefreshTimeoutMs: 1000 });
  assert.notEqual(instance.port, 6767);
  console.log(JSON.stringify({ home: instance.paseoHome, endpoint: `ws://127.0.0.1:${instance.port}/ws`, pid: process.pid }));
  await new Promise(resolve => { process.once('SIGTERM', resolve); process.once('SIGINT', resolve); });
  await instance.close();
  process.exit(0);
}

const binary = resolve(process.argv[2]);
const outputPath = process.argv[3];
const root = await mkdtemp(join(tmpdir(), 'rp-3c-live-oracle-'));
const env = { PATH: '/usr/bin:/bin', HOME: root, TMPDIR: join(root, 'tmp'), XDG_CONFIG_HOME: join(root, 'xdg'), NO_COLOR: '1' };
await mkdir(env.TMPDIR);
await mkdir(join(root, 'static'));
let daemon, daemonExit, stage = 'start-node', checks = 0;
const commands = { rust: [binary], original: [process.execPath, join(upstream, 'bin/paseo')] };
async function invoke(kind, argv, target, { json = true, allowError = false } = {}) {
  const args = [...commands[kind].slice(1), ...target, ...argv, ...(json ? ['--json'] : [])];
  const child = spawn(commands[kind][0], args, { cwd: root, env, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '', stderr = '';
  child.stdout.on('data', data => { stdout += data; });
  child.stderr.on('data', data => { stderr += data; });
  const [code] = await deadline(once(child, 'exit'));
  if (!allowError) {
    if (code !== 0) {
      let diagnostic;
      try { diagnostic = JSON.parse(stderr).error; } catch {}
      results.cli_failure = { code: diagnostic?.code, message: diagnostic?.message?.replaceAll(root, '<temporary-home>').slice(0, 140) };
    }
    assert.equal(code, 0, `CLI failed: ${kind} ${argv[0]}`); assert.equal(stderr, '');
  }
  return { code, data: json && (code === 0 ? stdout : stderr).trim() ? JSON.parse(code === 0 ? stdout : stderr) : stdout.trim() };
}
const results = {};
try {
  const pkg = JSON.parse(await readFile(join(upstream, 'package.json'), 'utf8'));
  assert.equal(pkg.version, '0.18.2');
  daemon = spawn(process.execPath, [new URL(import.meta.url).pathname, '--serve-node', root], { cwd: root, env, stdio: ['ignore', 'pipe', 'ignore'] });
  daemonExit = once(daemon, 'exit');
  const lines = createInterface({ input: daemon.stdout });
  const [line] = await deadline(Promise.race([once(lines, 'line'), daemonExit.then(() => { throw new Error('node startup failed'); })]));
  const ready = JSON.parse(line);
  const target = ['--host', ready.endpoint];
  // Publish only a temporary discovery record so both CLIs use the same locally
  // generated credential; the actual endpoint is never guessed or fixed.
  await writeFile(join(ready.home, 'paseo.pid'), JSON.stringify({ pid: ready.pid, listen: ready.endpoint }), { mode: 0o600 });
  env.PASEO_HOME = ready.home;
  stage = 'create-through-rust-cli';
  const created = (await invoke('rust', ['run', 'offline CLI Oracle', '--provider', 'claude', '--mode', 'bypassPermissions', '--title', 'CLI oracle', '--label', 'suite=oracle', '--wait-timeout', '10s'], target)).data;
  assert.equal(created.status, 'completed');
  assert.equal(created.provider, 'claude');
  checks++;
  const id = created.agentId;
  for (const argv of [['inspect', id], ['ls', '--all', '--global'], ['logs', id, '--tail', '5'], ['logs', id, '--tail', '1', '--filter', 'user'], ['workspace', 'ls'], ['project', 'ls']]) {
    stage = `differential-${argv[0]}`;
    const rust = (await invoke('rust', argv, target)).data;
    const original = (await invoke('original', argv, target)).data;
    results.last_shape = { command: argv[0], rust: Array.isArray(rust) ? 'array' : typeof rust, original: Array.isArray(original) ? 'array' : typeof original, rust_keys: Object.keys(rust ?? {}), original_keys: Object.keys(original ?? {}) };
    assert.deepEqual(rust, original, `${argv[0]} JSON mismatch`);
    delete results.last_shape;
    checks++;
  }
  stage = 'send-and-prompt-file';
  const promptPath = join(root, 'prompt.txt');
  await writeFile(promptPath, '第二轮\n$(literal shell text)\n');
  const sent = (await invoke('rust', ['send', id, '--prompt-file', promptPath], target)).data;
  assert.equal(sent.status, 'completed');
  checks++;
  const receipt = (await invoke('rust', ['send', id, 'offline no wait', '--no-wait', '--behavior', 'queue'], target)).data;
  assert.ok(['sent', 'queued'].includes(receipt.status));
  checks++;
  // Let the deterministic queued turn settle before resource cleanup.
  await new Promise(resolve => setTimeout(resolve, 100));
  stage = 'import-error';
  // Upstream's deterministic provider implements resume but deliberately has no
  // importSession hook. Verify both CLIs reject instead of inventing a session.
  for (const kind of ['rust', 'original']) {
    const imported = await invoke(kind, ['import', 'cli-oracle-native-session', '--provider', 'claude', '--label', 'suite=oracle'], target, { allowError: true });
    assert.notEqual(imported.code, 0);
    assert.match(imported.data.error.message, /does not support importing sessions/);
  }
  checks++;
  stage = 'host-roundtrip';
  const added = (await invoke('rust', ['host', 'add', ready.endpoint, '--label', 'isolated self', '--meta', 'suite=oracle'], target)).data;
  const registration = added.registrationId;
  assert.ok(registration);
  for (const argv of [['host', 'inspect', registration], ['host', 'ls']]) {
    // Connectivity fields can update asynchronously. Compare the persisted host
    // registration; status/retry timing is not part of the CLI projection.
    const rust = (await invoke('rust', argv, target)).data;
    const original = (await invoke('original', argv, target)).data;
    const stable = value => Array.isArray(value) ? value.map(stable) : Object.fromEntries(['registrationId','label','serverId','enabled','metadata','source','connection'].filter(k => k in value).map(k => [k, value[k]]));
    assert.deepEqual(stable(rust), stable(original));
    checks++;
  }
  assert.equal((await invoke('rust', ['host', 'disable', registration], target)).data.enabled, false);
  assert.equal((await invoke('rust', ['host', 'enable', registration], target)).data.enabled, true);
  const updated = (await invoke('rust', ['host', 'update', registration, '--label', '', '--meta', 'next=value', '--remove-meta', 'suite'], target)).data;
  assert.equal(updated.label, null);
  assert.deepEqual(updated.metadata, { next: 'value' });
  assert.equal((await invoke('rust', ['host', 'rm', registration], target)).data.registrationId, registration);
  checks += 4;
  stage = 'status';
  const status = (await invoke('rust', ['status'], target)).data;
  assert.equal(status.connectedDaemon, 'reachable');
  assert.equal(typeof status.workerPid, 'number');
  checks++;
  stage = 'quiet';
  assert.equal((await invoke('rust', ['inspect', id, '--quiet'], target, { json: false })).data, id);
  checks++;
  stage = 'archive-and-cleanup';
  assert.equal((await invoke('rust', ['stop', id], target)).data.stoppedCount, 1);
  assert.equal((await invoke('rust', ['archive', id], target)).data.status, 'archived');
  const workspaces = (await invoke('rust', ['workspace', 'ls'], target)).data;
  assert.equal((await invoke('rust', ['workspace', 'archive', workspaces[0].workspaceId], target)).data.status, 'archived');
  const projects = (await invoke('rust', ['project', 'ls'], target)).data;
  assert.equal((await invoke('rust', ['project', 'delete', projects[0].projectId], target)).data.projectId, projects[0].projectId);
  checks += 4;
  Object.assign(results, { baseline: pkg.version, passed: true, checks, scope: 'Rust and upstream CLI subprocesses against an isolated real upstream Node daemon with upstream in-memory deterministic providers; no real model, production home, or production endpoint', excluded: ['Node/Rust full daemon equivalence', 'real model execution', 'import of real provider history', 'structured output retry loop'] });
} catch (error) {
  // Never print third-party diagnostics, environment, credentials or socket frames.
  Object.assign(results, { passed: false, stage, checks, reason: error.code === 'ERR_ASSERTION' ? error.message.split('\n')[0].slice(0, 120) : 'Oracle stage failed; inspect script and reproduce in isolation' });
  process.exitCode = 1;
} finally {
  if (daemon && daemon.exitCode === null) { daemon.kill('SIGTERM'); await deadline(daemonExit, 5000).catch(async () => { daemon.kill('SIGKILL'); await deadline(daemonExit, 2000).catch(() => {}); }); }
  await rm(root, { recursive: true, force: true });
}
const text = JSON.stringify(results, null, 2) + '\n';
if (outputPath) await writeFile(outputPath, text);
console.log(text.trimEnd());
