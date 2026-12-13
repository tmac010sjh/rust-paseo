#!/usr/bin/env node
// Rust test starts a seeded ephemeral SessionServer; credentials travel only over stdin.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {pathToFileURL} from 'node:url';
import {assertEndpoint, withinDeadline} from '../tests/node_compat/harness.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
let input = '';
for await (const chunk of process.stdin) input += chunk;
const {endpoint, token, parent, epoch, cases} = JSON.parse(input);
assertEndpoint(endpoint);
const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/cli';
const require = createRequire(`${latest}/package.json`), {WebSocket} = require('ws');
const results = [];
for (const [version, root] of [['0.21.0', latest], ['0.18.2', '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli']]) {
  const req = createRequire(`${root}/package.json`);
  const reference = {client:await import(pathToFileURL(req.resolve('@getpaseo/client/node')))};
  const client = await connectClient(reference, endpoint, {localCredential:() => token});
  try {
    const listed = await withinDeadline(client.listProviderSubagents(parent), 10000);
    assert.equal(listed.subagents.length, 1);
    assert.equal(listed.subagents[0].id, 'child');
    // No bypass: feature remains off until live ingestion/history/push is proven.
    await assert.rejects(client.fetchProviderSubagentTimeline(parent, 'child'), /Update the host/);
    results.push({sdk:version,list:true,unimplementedFeatureGuard:true});
  } finally {await client.close();}
}
for (const projected of [true, false]) {
  const socket = new WebSocket(`ws://${endpoint}/ws`), inbox = [], waiters = new Set();
  const wait = p => withinDeadline(new Promise(resolve => {
    const old = inbox.find(p);
    if (old) resolve(old); else waiters.add({p, resolve});
  }), 10000);
  socket.on('message', data => {
    const frame = JSON.parse(String(data));
    if (frame.type !== 'session') return;
    inbox.push(frame.message);
    for (const waiter of waiters) if (waiter.p(frame.message)) {waiters.delete(waiter); waiter.resolve(frame.message);}
  });
  try {
    await new Promise((resolve, reject) => {socket.once('open', resolve); socket.once('error', reject);});
    socket.send(JSON.stringify({type:'hello',clientId:`child-pages-${projected}`,clientType:'cli',protocolVersion:1,
      auth:{kind:'localCredential',token}, capabilities:{owned_subscriptions:true,projected_subagent_timeline:projected}}));
    const status = await wait(message => message.type === 'status');
    assert.notEqual(status.payload.features.providerSubagents, true);
    assert.notEqual(status.payload.features.projectedSubagentTimeline, true);
    assert.notEqual(status.payload.features.timelineRewindOperations, true);
    const selected = cases.filter(c => c.projected === projected);
    for (const c of selected) {
      const request = structuredClone(c.request);
      if (request.cursor?.epoch === 'child-epoch') request.cursor.epoch = epoch;
      socket.send(JSON.stringify({type:'session',message:request}));
      const actual = await wait(message => message.payload?.requestId === request.requestId);
      const payload = actual.payload;
      for (const field of ['epoch', 'startCursor', 'endCursor']) {
        if (field === 'epoch' && payload.epoch === epoch) payload.epoch = 'child-epoch';
        else if (payload[field]?.epoch === epoch) payload[field].epoch = 'child-epoch';
      }
      if (!projected && payload.error === null) payload.rows[0].timestamp = '2026-01-01T00:00:00.000Z';
      assert.deepEqual(actual, c.expected);
    }
    results.push({wire:projected ? 'projected' : 'legacy',pages:selected.length,equal:true});
  } finally {socket.terminate();}
}
console.log(JSON.stringify({passed:true,results,network:'random loopback only',external_models:false,production_access:false}));
