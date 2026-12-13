#!/usr/bin/env node
// Released AgentManager attention edges and stored-record mutations. All state
// is in memory; no daemon, real provider, filesystem home or network is used.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
assert.equal(JSON.parse(await readFile(`${base}/server/package.json`, 'utf8')).version, '0.21.0');
const {AgentManager} = await import(pathToFileURL(`${base}/server/dist/server/server/agent/agent-manager.js`));
const oldAt = '2026-01-01T00:00:00.000Z';
const newAt = '2026-01-02T00:00:00.000Z';
const attention = reason => reason ? {requiresAttention:true, attentionReason:reason, attentionTimestamp:new Date(oldAt)} : {requiresAttention:false};
const normalized = value => ({requiresAttention:value.requiresAttention === true, attentionReason:value.requiresAttention ? value.attentionReason ?? null : null, timestamp:value.requiresAttention ? (new Date(value.attentionTimestamp).toISOString() === oldAt ? 'existing' : 'new') : null});
const edges = [];
for (const previous of ['idle', 'running', 'error', 'closed', null]) {
 for (const current of ['idle', 'running', 'error', 'closed']) {
  for (const reason of [null, 'finished', 'error', 'permission']) {
   for (const visibility of ['normal', ...(previous === 'running' ? ['internal', 'background'] : [])]) {
    const agent = {id:'offline-agent', lifecycle:current, attention:attention(reason), [visibility]:true};
    const notifications = [];
    const context = {
     previousStatuses:new Map(previous ? [[agent.id, previous]] : []),
     raiseErrorAttention:AgentManager.prototype.raiseErrorAttention,
     broadcastAgentAttention:(_agent, why) => notifications.push(why),
    };
    AgentManager.prototype.checkAndSetAttention.call(context, agent, 'offline-turn');
    assert.equal(context.previousStatuses.get(agent.id), current);
    edges.push({previous, current, reason, visibility, output:normalized(agent.attention), notifications});
   }
  }
 }
}
const errors = [];
for (const reason of [null, 'finished', 'error', 'permission']) {
 for (const visibility of ['normal', 'internal', 'background']) {
  const agent = {attention:attention(reason), [visibility]:true};
  const notifications = [];
  AgentManager.prototype.raiseErrorAttention.call({broadcastAgentAttention:(_a, why)=>notifications.push(why)}, agent);
  errors.push({reason, visibility, output:normalized(agent.attention), notifications});
 }
}
const stored = [];
for (const operation of ['clear', 'mark']) {
 for (const status of ['idle', 'closed', 'error', 'running', 'initializing']) {
  for (const reason of [null, 'finished', 'error', 'permission']) {
   for (const visibility of ['normal', ...(reason === 'finished' || reason === null ? ['internal', 'background', 'archived', 'missing'] : [])]) {
    let record = visibility === 'missing' ? null : {id:'offline-agent', lastStatus:status, updatedAt:oldAt, requiresAttention:reason!==null, attentionReason:reason, attentionTimestamp:reason ? oldAt : null, internal:visibility === 'internal', background:visibility === 'background', archivedAt:visibility === 'archived' ? oldAt : null};
    const before = structuredClone(record);
    let published=0;
    const registry={get:async()=>structuredClone(record), upsert:async value=>{record=structuredClone(value);}};
    const context={agents:new Map(), requireRegistry:()=>registry, nextStoredUpdatedAt:()=>newAt, dispatchStoredAgentState:()=>published++};
    let error = false;
    try {
     if(operation === 'clear') await AgentManager.prototype.clearAgentAttentionUnlocked.call(context, 'offline-agent');
     else await AgentManager.prototype.markAgentUnread.call(context, 'offline-agent');
    } catch (caught) {
     assert.match(caught.message, /Agent is no longer settled and read/);
     error = true;
    }
    stored.push({operation, status, reason, visibility, error, changed:JSON.stringify(record)!==JSON.stringify(before), published, output:record ? normalized(record) : null});
   }
  }
 }
}
const archives = [];
const {buildArchivedAgentRecord} = await import(pathToFileURL(`${base}/server/dist/server/server/agent/agent-archive.js`));
for (const status of ['idle', 'closed', 'error', 'running', 'initializing']) {
 for (const reason of [null, 'finished', 'error', 'permission']) {
  for (const archiveAt of ['2025-12-31T00:00:00.000Z', oldAt, newAt]) {
   const record = {id:'offline-agent',lastStatus:status,updatedAt:oldAt,...attention(reason)};
   const archived = buildArchivedAgentRecord(record, {archivedAt:archiveAt, updatedAt:archiveAt});
   archives.push({status,reason,archiveAt,output:{lastStatus:archived.lastStatus,updatedAt:archived.updatedAt,archivedAt:archived.archivedAt,...normalized(archived)}});
  }
 }
}
const output = {reference:'@getpaseo/server@0.21.0', scope:'released attention edges, forced error, stored clear/mark and archive mutations; no notifications delivery claim', network:false, external_models:false, edges, errors, stored, archives};
const file = new URL('../tests/fixtures/rp-3h-v021/attention-oracle.json', import.meta.url);
if(process.argv.includes('--write')) await writeFile(file, JSON.stringify(output,null,2)+'\n');
else {assert(process.argv.includes('--check'));assert.deepEqual(output, JSON.parse(await readFile(file,'utf8')));}
console.log(JSON.stringify({passed:true, edges:edges.length, errors:errors.length, stored:stored.length, archives:archives.length, network:false, external_models:false}));
