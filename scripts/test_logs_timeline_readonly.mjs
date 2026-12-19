#!/usr/bin/env node
// PRD: docs/prd/rust-paseo-core.md §5.5 (bug-20261216-f1e487).
// Read-only incident verification. Source home is only read for discovery/auth;
// credentials and real logs remain in memory. CLI uses a temporary local proxy.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtemp, readFile, writeFile, rm} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {join, isAbsolute} from 'node:path';
import {tmpdir} from 'node:os';
import {isDeepStrictEqual} from 'node:util';

const [binary, sourceHome, agentId, resultPath] = process.argv.slice(2);
assert.ok(binary && isAbsolute(binary) && sourceHome && agentId,
  'usage: node scripts/test_logs_timeline_readonly.mjs <absolute-binary> <source-home> <agent-id> [result.json]');
const upstream = process.env.PASEO_ORACLE_ROOT ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const require = createRequire(join(upstream, 'client/package.json'));
const {WebSocket, WebSocketServer} = require('ws');
function parseJson(text) {
  try { return JSON.parse(text); }
  catch { throw new Error('invalid JSON in read-only verification'); }
}
const deadline = (promise, ms = 15000) => {
  let timer;
  return Promise.race([promise, new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error('read-only verification deadline')), ms);
  })]).finally(() => clearTimeout(timer));
};
const home = await mkdtemp(join(tmpdir(), 'logs-f1e487-readonly-'));
let upstreamSocket, server, child, peerError;
let nextRequest = 0;
const pages = [];
let currentChunks = [];
const allowed = new Set(['fetch_agent_request', 'fetch_agent_timeline_request']);
async function query(message) {
  // Keep the live endpoint read-only even if a future CLI changes its requests.
  assert.ok(allowed.has(message.type), 'only agent/timeline queries are permitted');
  assert.ok(message.agentId === agentId, 'unexpected agent query');
  if (message.type === 'fetch_agent_timeline_request') {
    assert.ok(message.projection === 'projected');
    assert.ok(['tail', 'before'].includes(message.direction));
    assert.ok(message.limit > 0 && message.limit <= 200);
    assert.ok(!message.wholeTurns);
  }
  const requestId = `readonly-${++nextRequest}`;
  let handler, onError, onClose;
  const response = new Promise((resolve, reject) => {
    handler = data => {
      try {
        const frame = parseJson(data.toString());
        if (frame.message?.requestId === requestId || frame.message?.payload?.requestId === requestId) {
          resolve(frame.message);
        }
      } catch {
        reject(new Error('invalid read-only upstream response'));
      }
    };
    onError = () => reject(new Error('read-only upstream transport failed'));
    onClose = () => reject(new Error('read-only upstream closed'));
    upstreamSocket.on('message', handler);
    upstreamSocket.once('error', onError);
    upstreamSocket.once('close', onClose);
  });
  try {
    upstreamSocket.send(JSON.stringify({type: 'session', message: {...message, requestId}}));
    const result = await deadline(response);
    assert.ok(result.type === (message.type === 'fetch_agent_request'
      ? 'fetch_agent_response' : 'fetch_agent_timeline_response'), 'read-only request failed');
    if (message.type === 'fetch_agent_timeline_request') {
      currentChunks.unshift(result.payload.entries.map(entry => entry.item));
      pages.push({direction: message.direction, limit: message.limit,
        entries: result.payload.entries.length, has_older: result.payload.hasOlder,
        start_seq: result.payload.startCursor?.seq ?? null,
        end_seq: result.payload.endCursor?.seq ?? null});
    }
    return {...result, requestId: message.requestId,
      payload: {...result.payload, requestId: message.requestId}};
  } finally {
    upstreamSocket.off('message', handler);
    upstreamSocket.off('error', onError);
    upstreamSocket.off('close', onClose);
  }
}
async function invoke(json) {
  currentChunks = [];
  const args = ['--home', home, 'logs', agentId, '--tail', '18'];
  if (json) args.push('--json');
  child = spawn(binary, args, {env: {HOME: home, PATH: '/usr/bin:/bin'}, cwd: home,
    stdio: ['ignore', 'pipe', 'pipe']});
  let stdout = '', stderr = '';
  child.stdout.on('data', data => {stdout += data;});
  child.stderr.on('data', data => {stderr += data;});
  const [code] = await deadline(once(child, 'close'));
  if (peerError) throw peerError;
  assert.ok(code === 0, 'read-only logs command must exit successfully');
  assert.ok(stderr.length === 0, 'read-only logs command must have empty stderr');
  if (json) {
    const snapshot = parseJson(stdout);
    assert.ok(snapshot.agentId === agentId);
    assert.ok(Array.isArray(snapshot.items) && snapshot.items.length <= 18);
    assert.ok(isDeepStrictEqual(snapshot.items, currentChunks.flat().slice(-18)),
      'read-only logs must return the latest items from the same response pages');
    return {exit_code: code, stderr_bytes: stderr.length, displayed_items: snapshot.items.length,
      latest_items_match: true};
  }
  return {exit_code: code, stderr_bytes: stderr.length};
}
try {
  const instance = parseJson(await readFile(join(sourceHome, 'paseo.pid'), 'utf8'));
  // An explicit single known endpoint, never discovery or a port scan.
  assert.ok(/^127\.0\.0\.1:\d+$/.test(instance.listen), 'expected loopback instance');
  assert.ok(!['127.0.0.1:0', '127.0.0.1:6767'].includes(instance.listen));
  const token = (await readFile(join(sourceHome, 'local-credential'), 'utf8')).trim();
  upstreamSocket = new WebSocket(`ws://${instance.listen}/ws`);
  await deadline(once(upstreamSocket, 'open'));
  const hello = once(upstreamSocket, 'message');
  upstreamSocket.send(JSON.stringify({type: 'hello', clientId: 'f1e487-readonly',
    clientType: 'cli', protocolVersion: 1, auth: {kind: 'localCredential', token}}));
  const status = parseJson((await deadline(hello))[0].toString());
  assert.ok(status.message?.type === 'status', 'read-only authentication failed');
  server = new WebSocketServer({host: '127.0.0.1', port: 0});
  await deadline(once(server, 'listening'));
  const address = server.address();
  assert.ok(address.port !== 6767);
  await writeFile(join(home, 'paseo.pid'), JSON.stringify({pid: process.pid,
    listen: `127.0.0.1:${address.port}`}));
  server.on('connection', socket => {
    socket.on('error', () => {peerError ??= new Error('local read-only proxy failed');});
    socket.on('message', async data => {
      try {
        const frame = parseJson(data.toString());
        if (frame.type === 'hello') {
          socket.send(JSON.stringify({type: 'session', message: {type: 'status',
            payload: {status: 'server_info'}}}));
        } else {
          assert.ok(frame.type === 'session');
          const message = await query(frame.message);
          socket.send(JSON.stringify({type: 'session', message}));
        }
      } catch {
        // Never persist or print response bodies, metadata or credentials.
        peerError ??= new Error('read-only query/proxy validation failed');
        socket.terminate();
      }
    });
  });
  const text = await invoke(false);
  const json = await invoke(true);
  const summary = {binary, agent_id: agentId, text, json, pages,
    only_read_requests: true, source_home_modified: false,
    credentials_or_log_content_saved: false};
  if (resultPath) await writeFile(resultPath, JSON.stringify(summary, null, 2) + '\n');
  console.log(JSON.stringify(summary));
} finally {
  if (child && child.exitCode === null) {
    child.kill('SIGKILL');
    await deadline(once(child, 'close')).catch(() => {});
  }
  upstreamSocket?.terminate();
  if (server) {
    for (const socket of server.clients) socket.terminate();
    await deadline(new Promise(resolve => server.close(resolve)));
  }
  await rm(home, {recursive: true, force: true});
}
