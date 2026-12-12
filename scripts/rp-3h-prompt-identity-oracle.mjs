#!/usr/bin/env node
// Real released timeline enrichment, memory only, no provider/network access.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const root = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {AgentTimeline} = await import(pathToFileURL(`${root}/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend} = await import(pathToFileURL(`${root}/timeline/internal/memory-backend.js`));
const {AgentTimelineEntryPayloadSchema} = await import(pathToFileURL('/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/protocol/dist/messages.js'));
const publicPage = page => ({...page,rows:page.rows.map(row=>AgentTimelineEntryPayloadSchema.parse(row))});
const scope = {agentId: 'offline-prompt'};
const timestamp = '2026-01-01T00:00:00Z';
const entries = ['a', 'b'].map(id => ({provider:'claude',timestamp,turnId:`turn-${id}`,
  item:{type:'user_message',messageId:id,clientMessageId:id,text:'offline'}}));
const timeline = new AgentTimeline(new MemoryTimelineBackend());
await timeline.create(scope,{epoch:'offline-epoch',entries,timestamp});
const original = publicPage(await timeline.fetch(scope,{direction:'tail',limit:0}));
const originalHead = await timeline.describe(scope);
const steps = [];
for (const client of ['a','a','b']) {
  const providerMessageId = `native-${client}`;
  const row = await timeline.attachProviderMessageId(scope,client,providerMessageId);
  const prompts = (await timeline.readPrompts(scope)).rows;
  const head = await timeline.describe(scope);
  const page = await timeline.fetch(scope,{direction:'tail',limit:0});
  assert.deepEqual(head,originalHead);
  assert.deepEqual(publicPage(page),original);
  steps.push({turnId:`turn-${client}`,providerMessageId,head:head.seq,
    prompts:prompts.map(p=>({seq:p.seqStart,messageId:p.item.messageId,clientMessageId:p.item.clientMessageId,...(p.providerMessageId?{providerMessageId:p.providerMessageId}:{})})),
    sameHead:true,publicPageUnchanged:true,confirmed:row!==null});
}
const output = {reference:'0.21.0',scope:'AgentTimeline.attachProviderMessageId known single receipt enrichment and retry; immutable Rust storage/fences/faults verified independently',network:false,external_models:false,entries,steps};
const text=JSON.stringify(output,null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/prompt-identity-oracle.json',import.meta.url);
if(process.argv.includes('--write')) await writeFile(file,text); else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,steps:steps.length,network:false,external_models:false}));
