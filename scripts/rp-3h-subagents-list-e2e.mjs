#!/usr/bin/env node
// Complete replacement for the truncated cycle-09 verifier. No shell-evaluated source.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import {createRequire} from 'node:module';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT, makeSandbox, withinDeadline} from '../tests/node_compat/harness.mjs';
import {startControlledRust} from '../tests/node_compat/integration.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const server = `${upstream}/server/dist/server/server`;
const {Session} = await import(pathToFileURL(`${server}/session.js`));
const {AgentTimeline} = await import(pathToFileURL(`${server}/agent/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend} = await import(pathToFileURL(`${server}/agent/timeline/internal/memory-backend.js`));
const {ProviderSubagentStore} = await import(pathToFileURL(`${server}/agent/provider-subagents/store.js`));
const require = createRequire(`${upstream}/cli/package.json`);
const {WebSocket} = require('ws');
const target = process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target ?? ''), 'wt-rp-3h-latest-v021-compat');
const binary = path.join(target, 'debug/paseo-daemon');
const store = new ProviderSubagentStore(new AgentTimeline(new MemoryTimelineBackend()));
const parent = '00000000-0000-4000-8000-000000000123';
const missing = '00000000-0000-4000-8000-000000000124';
const sandbox = await makeSandbox();
let daemon, socket;
try {
  daemon = await startControlledRust(binary, sandbox);
  socket = new WebSocket(`ws://${daemon.endpoint}/ws`);
  const inbox = [], waiters = new Set();
  socket.on('message', data => {
    const frame = JSON.parse(String(data));
    if (frame.type !== 'session') return;
    inbox.push(frame.message);
    for (const waiter of waiters) if (waiter.p(frame.message)) {
      waiters.delete(waiter); waiter.resolve(frame.message);
    }
  });
  const wait = p => withinDeadline(new Promise(resolve => {
    const old = inbox.find(p);
    if (old) resolve(old); else waiters.add({p, resolve});
  }), 10000);
  const send = message => socket.send(JSON.stringify({type:'session', message}));
  await new Promise((resolve, reject) => {socket.once('open', resolve); socket.once('error', reject);});
  socket.send(JSON.stringify({type:'hello', clientId:'subagent-list-oracle', clientType:'cli', protocolVersion:1,
    auth:{kind:'localCredential', token:daemon.clientOptions.localCredential()}}));
  await wait(message => message.type === 'status');
  const results = [];
  async function compare(id, requestId, error) {
    const request = {type:'agent.provider_subagents.list.request', requestId, parentAgentId:id};
    let expected;
    await Session.prototype.handleProviderSubagentListRequest.call({
      loadProviderSubagentParent:async () => {if (error) throw new Error(error);},
      agentManager:{listProviderSubagents:agentId => store.list(agentId)},
      emit:message => {expected = message;},
    }, request);
    send(request);
    const actual = await wait(message => message.payload?.requestId === requestId);
    assert.deepEqual(actual, expected);
    results.push({case:requestId, equal:true, responseType:actual.type});
  }
  await compare(missing, 'missing', `Agent not found: ${missing}`);
  send({type:'agent.create.request', requestId:'create', agentId:parent,
    config:{provider:'pi', cwd:path.join(sandbox.root, 'project')}});
  const created = await wait(message => message.payload?.requestId === 'create');
  assert.equal(created.type, 'agent.create.response');
  assert.equal(created.payload.error, null);
  await compare(parent, 'known-empty');
  send({type:'archive_agent_request', requestId:'archive', agentId:parent});
  assert.equal((await wait(message => message.payload?.requestId === 'archive')).type, 'agent_archived');
  await compare(parent, 'archived-empty');
  daemon.assertHealthy();
  console.log(JSON.stringify({passed:true, reference:'0.21.0', cases:results.length, results,
    daemonSha256:createHash('sha256').update(await readFile(binary)).digest('hex'),
    scriptSha256:createHash('sha256').update(await readFile(path.join(ROOT, 'scripts/rp-3h-subagents-list-e2e.mjs'))).digest('hex'),
    scope:'public list envelope; persistent populated/internal/retired/failure cases covered by Rust regression',
    network:'random loopback only', external_models:false, production_access:false}));
} finally {
  socket?.terminate();
  try {await daemon?.close();} finally {await sandbox.cleanup();}
}
