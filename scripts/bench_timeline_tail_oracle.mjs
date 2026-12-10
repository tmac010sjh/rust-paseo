#!/usr/bin/env node
// W4.2 PRD §13.1: installed Node v0.18.2 computes full-history expectations;
// a real isolated release Rust daemon answers the same tail/page requests.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const upstream = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
const binary = process.argv[2];
assert.ok(binary?.startsWith('/') && binary.endsWith('/release/paseo-daemon'), 'explicit_release_binary_required');
const home = await mkdtemp(join(tmpdir(), 'w42-tail-oracle-'));
const deadline = (work, ms = 15000) => {
  let timer;
  return Promise.race([work, new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error('deadline')), ms);
  })]).finally(() => clearTimeout(timer));
};
let child, exited, socket, stage = 'setup';
let frames = 0, pages = 0, budgetRejections = 0;
try {
  for (const name of ['server', 'protocol']) {
    assert.equal(JSON.parse(await readFile(join(upstream, name, 'package.json'), 'utf8')).version, '0.18.2');
  }
  const { TimelineProjection } = await import(pathToFileURL(join(upstream, 'server/dist/server/server/agent/timeline-projection.js')));
  const schemas = await import(pathToFileURL(join(upstream, 'protocol/dist/messages.js')));
  const require = createRequire(join(upstream, 'client/package.json'));
  const WebSocket = require('ws');
  const env = Object.fromEntries(['PATH', 'LANG', 'LC_ALL'].filter(key => process.env[key]).map(key => [key, process.env[key]]));
  for (const [key, dir] of Object.entries({ HOME: 'user', PASEO_HOME: 'paseo', XDG_CONFIG_HOME: 'config', XDG_CACHE_HOME: 'cache', XDG_DATA_HOME: 'data', TMPDIR: 'tmp' })) {
    env[key] = join(home, dir);
    await mkdir(env[key], { mode: 0o700 });
  }
  const token = randomBytes(32).toString('base64url');
  await writeFile(join(home, 'local-credential'), token, { mode: 0o600 });
  child = spawn(binary, ['--home', home, '--listen', '127.0.0.1:0', '--worker-threads', '4'], {
    stdio: ['ignore', 'pipe', 'ignore'], env,
  });
  exited = once(child, 'exit');
  const lines = createInterface({ input: child.stdout });
  const ready = await deadline(Promise.race([
    once(lines, 'line').then(([line]) => JSON.parse(line)),
    once(child, 'error').then(() => { throw new Error('spawn_failed'); }),
    exited.then(() => { throw new Error('early_exit'); }),
  ]));
  assert.equal(ready.event, 'listening');
  assert.match(ready.address, /^127\.0\.0\.1:\d+$/);
  assert.notEqual(ready.address, '127.0.0.1:6767');
  socket = new WebSocket(`ws://${ready.address}/ws`);
  const queued = [], waiters = [];
  let closed = false;
  socket.on('message', data => {
    try {
      const frame = schemas.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));
      frames++;
      if (waiters.length) waiters.shift().resolve(frame.message);
      else queued.push(frame.message);
    } catch {
      stage = 'outbound_schema';
      socket.terminate();
    }
  });
  socket.on('close', () => {
    closed = true;
    for (const waiter of waiters.splice(0)) waiter.reject(new Error('closed'));
  });
  const next = () => deadline(queued.length ? Promise.resolve(queued.shift()) : closed ? Promise.reject(new Error('closed')) : new Promise((resolve, reject) => waiters.push({ resolve, reject })));
  await deadline(once(socket, 'open'));
  socket.send(JSON.stringify({ type: 'hello', clientId: 'w42-tail-oracle', clientType: 'cli', protocolVersion: 1, auth: { kind: 'localCredential', token }, capabilities: { all_providers: true } }));
  assert.equal((await next()).payload.status, 'server_info');
  let requestId = 0;
  async function call(message) {
    message.requestId = `w42-${requestId++}`;
    const frame = { type: 'session', message };
    schemas.WSInboundMessageSchema.parse(frame);
    socket.send(JSON.stringify(frame));
    const response = await next();
    assert.equal(response.payload.requestId, message.requestId);
    return response;
  }
  const assistant = index => ({ item: { type: 'assistant_message', messageId: `m-${index}`, text: `piece-${index}` }, turnId: 'active' });
  const base = () => Array.from({ length: 650 }, (_, i) => assistant(i));
  const cases = [{ name: 'distinct-cold', rows: base() }];
  const boundary = base();
  boundary[628].item.messageId = boundary[629].item.messageId; // witness may merge backward
  boundary[0] = { item: { type: 'plugin', pluginId: 'p', id: 'anchor', kind: 'test', version: 1, data: 1 } };
  boundary[100] = { item: { type: 'plugin', pluginId: 'p', id: 'anchor', kind: 'test', version: 2, data: 2 } };
  cases.push({ name: 'prefix-identity-and-boundary-merge', rows: boundary });
  const steer = base();
  steer[627].item.messageId = steer[629].item.messageId;
  steer[628] = { item: { type: 'user_message', text: 'steer' }, turnId: 'active' };
  cases.push({ name: 'boundary-merge-through-user', rows: steer });
  for (const [name, replacement] of [
    ['anonymous', { type: 'assistant_message', text: 'anonymous' }],
    ['repeated-id', { type: 'assistant_message', messageId: 'm-648', text: 'continued' }],
    ['reasoning', { type: 'reasoning', text: 'reason' }],
    ['user', { type: 'user_message', text: 'user' }],
  ]) {
    const rows = base(); rows[649].item = replacement; cases.push({ name, rows });
  }
  for (const [index, fixture] of cases.entries()) {
    stage = `seed-${fixture.name}`;
    const agentId = `00000000-0000-4000-8000-${String(index + 4200).padStart(12, '0')}`;
    assert.equal((await call({ type: 'agent.create.request', agentId, config: { provider: 'pi', cwd: home } })).type, 'agent.create.response');
    const rows = fixture.rows.map((row, index) => ({ provider: 'pi', ...row, seq: index + 1, timestamp: '2026-12-09T00:00:00Z' }));
    for (const row of rows) schemas.AgentTimelineItemPayloadSchema.parse(row.item);
    await mkdir(join(home, 'timelines'), { recursive: true });
    await writeFile(join(home, 'timelines', `${agentId}.jsonl`), rows.map(row => JSON.stringify(row) + '\n').join(''));
    const projection = new TimelineProjection(rows);
    const bounds = { minSeq: 1, maxSeq: rows.length, nextSeq: rows.length + 1 };
    for (const limit of [1, 20, 200, 0]) for (const wholeTurns of [false, true]) {
      stage = `${fixture.name}/${limit}/${wholeTurns}`;
      const expected = projection.selectPage({ bounds, direction: 'tail', limit, wholeTurns });
      const entries = JSON.parse(JSON.stringify(expected.entries.map(({ seq, providerMessageId, ...entry }) => ({ provider: 'pi', ...entry }))));
      const actual = await call({ type: 'fetch_agent_timeline_request', agentId, direction: 'tail', limit, wholeTurns });
      if (entries.reduce((sum, entry) => sum + Buffer.byteLength(JSON.stringify(entry)), 0) > 40 * 1024) {
        assert.equal(actual.type, 'rpc_error'); assert.equal(actual.payload.code, 'INTERNAL_ERROR');
        budgetRejections++;
        continue;
      }
      assert.equal(actual.type, 'fetch_agent_timeline_response');
      assert.deepEqual(actual.payload.entries, entries);
      assert.deepEqual(actual.payload.window, bounds);
      assert.equal(actual.payload.startCursor?.seq ?? null, expected.startSeq);
      assert.equal(actual.payload.endCursor?.seq ?? null, expected.endSeq);
      assert.equal(actual.payload.hasOlder, expected.hasOlder);
      assert.equal(actual.payload.hasNewer, expected.hasNewer);
      assert.equal(actual.payload.reset, false);
      pages++;
    }
  }
  stage = 'shutdown';
  socket.close(); child.kill('SIGTERM');
  const [code, signal] = await deadline(exited);
  assert.equal(code, 0); assert.equal(signal, null);
  console.log(JSON.stringify({ passed: true, baseline: '@getpaseo/server@0.18.2', cases: cases.length, pages, budget_rejections: budgetRejections, schema_checked_frames: frames, scope: 'Node full-history TimelineProjection versus isolated release Rust WS; cold tail, boundary merges, fallback and response budget; no performance claim' }, null, 2));
} catch {
  console.error(JSON.stringify({ passed: false, error: 'tail_oracle_failed', stage }));
  process.exitCode = 1;
} finally {
  socket?.terminate();
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill('SIGTERM');
    await deadline(exited, 3000).catch(async () => { child.kill('SIGKILL'); await deadline(exited, 2000).catch(() => {}); });
  }
  await rm(home, { recursive: true, force: true });
}
