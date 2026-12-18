#!/usr/bin/env node
// PRD: docs/prd/rust-paseo-core.md §5.4 (bug-20261216-a3a006).
// Adversarial local protocol peers: synthetic metadata, temporary home, random port.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtemp, writeFile, rm} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {join, isAbsolute} from 'node:path';
import {tmpdir} from 'node:os';

const upstream = process.env.PASEO_ORACLE_ROOT ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const require = createRequire(join(upstream, 'client/package.json'));
const {WebSocketServer} = require('ws');
const binary = process.argv[2];
const resultPath = process.argv[3];
assert.ok(binary && isAbsolute(binary), 'usage: node scripts/test_logs_timeline_invalid.mjs <absolute-binary> [result.json]');
const agentId = '00000000-0000-4000-8000-000000000618';
const epoch = 'isolated-invalid-page';
const privateText = 'synthetic-content-must-not-appear-in-diagnostics';
const privateTitle = 'synthetic-title-must-not-appear-in-diagnostics';
const deadline = (promise, ms = 10000) => {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {timer = setTimeout(() => reject(new Error('fixture deadline')), ms);}),
  ]).finally(() => clearTimeout(timer));
};
const page = (start, count, hasOlder) => ({
  epoch,
  entries: Array.from({length: count}, (_, index) => ({
    seqStart: start + index,
    seqEnd: start + index,
    timestamp: '2026-12-16T00:00:00Z',
    item: {type: 'assistant_message', text: privateText},
  })),
  hasOlder,
  startCursor: {epoch, seq: start},
});
const results = [];
for (const kind of ['missing_coverage', 'unrelated_prefix', 'before_overflow']) {
  const home = await mkdtemp(join(tmpdir(), 'logs-invalid-a3a006-'));
  const server = new WebSocketServer({host: '127.0.0.1', port: 0});
  let child, peerError;
  let timelineRequests = 0;
  try {
    await deadline(once(server, 'listening'));
    const address = server.address();
    assert.equal(address.address, '127.0.0.1');
    assert.notEqual(address.port, 6767);
    await writeFile(join(home, 'paseo.pid'), JSON.stringify({pid: process.pid, listen: `127.0.0.1:${address.port}`}));
    server.on('connection', socket => {
      socket.on('error', error => {peerError ??= error;});
      socket.on('message', data => {
        try {
          const frame = JSON.parse(data.toString());
          if (frame.type === 'hello') {
            assert.equal(frame.auth, undefined);
            socket.send(JSON.stringify({type: 'session', message: {type: 'status', payload: {status: 'server_info'}}}));
            return;
          }
          assert.equal(frame.type, 'session');
          const request = frame.message;
          let payload, type;
          if (request.type === 'fetch_agent_request') {
            assert.equal(request.agentId, agentId);
            type = 'fetch_agent_response';
            payload = {agent: {
              id: agentId, provider: 'pi', status: 'idle', cwd: home, title: privateTitle,
              createdAt: '2026-12-16T00:00:00Z', updatedAt: '2026-12-16T00:00:00Z',
            }};
          } else {
            assert.equal(request.type, 'fetch_agent_timeline_request');
            assert.equal(request.agentId, agentId);
            assert.equal(request.projection, 'projected');
            timelineRequests++;
            type = 'fetch_agent_timeline_response';
            if (kind === 'before_overflow' && timelineRequests === 1) {
              assert.equal(request.direction, 'tail');
              assert.equal(request.limit, 200);
              payload = page(100, 200, true);
            } else {
              assert.equal(timelineRequests, kind === 'before_overflow' ? 2 : 1, 'invalid pages must not be retried');
              assert.equal(request.direction, kind === 'before_overflow' ? 'before' : 'tail');
              assert.equal(request.limit, 18);
              payload = page(kind === 'before_overflow' ? 70 : 1, 22, false);
              if (kind === 'missing_coverage') {
                for (const entry of payload.entries) delete entry.seqEnd;
              } else if (kind === 'unrelated_prefix') {
                payload.entries[1].seqEnd = 23;
              } else {
                assert.deepEqual(request.cursor, {epoch, seq: 100});
                // Overlap can justify only tail expansion, never a before overflow.
                payload.entries[0].seqEnd = 300;
              }
            }
          }
          payload.requestId = request.requestId;
          socket.send(JSON.stringify({type: 'session', message: {type, payload}}));
        } catch (error) {
          peerError ??= error;
          socket.terminate();
        }
      });
    });
    child = spawn(binary, ['--home', home, 'logs', agentId, '--tail', kind === 'before_overflow' ? '218' : '18'], {
      env: {HOME: home, PATH: '/usr/bin:/bin'}, cwd: home, stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '', stderr = '';
    child.stdout.on('data', data => {stdout += data;});
    child.stderr.on('data', data => {stderr += data;});
    const [code] = await deadline(once(child, 'close'));
    if (peerError) throw peerError;
    assert.equal(code, 1);
    assert.equal(stdout, '', 'invalid pages must never emit partial history');
    const direction = kind === 'before_overflow' ? 'before' : 'tail';
    assert.equal(stderr, `Error: Timeline returned more entries than requested without valid tail coverage (direction=${direction}, limit=18, entries=22)\n`);
    for (const marker of [privateText, privateTitle, home, agentId]) {
      assert.ok(!stderr.includes(marker), 'diagnostic must omit content and agent metadata');
    }
    assert.equal(timelineRequests, kind === 'before_overflow' ? 2 : 1);
    results.push({case: kind, exit_code: code, stdout_bytes: 0, direction, requested_limit: 18, actual_entries: 22, timeline_requests: timelineRequests, safe_diagnostic: true});
  } finally {
    if (child && child.exitCode === null) {
      child.kill('SIGKILL');
      await deadline(once(child, 'close')).catch(() => {});
    }
    for (const socket of server.clients) socket.terminate();
    await deadline(new Promise(resolve => server.close(resolve)));
    await rm(home, {recursive: true, force: true});
  }
}
const summary = {binary, cases: results, deployment: 'adversarial WebSocket peers; temporary home; random loopback TCP ports'};
if (resultPath) await writeFile(resultPath, JSON.stringify(summary, null, 2) + '\n');
console.log(JSON.stringify(summary));
