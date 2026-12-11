#!/usr/bin/env node
// Released Session handlers in memory: marker filtering must preserve page cursors.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
import {createRequire} from 'node:module';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const require=createRequire(`${upstream}/cli/package.json`);
const {CLIENT_CAPS}=await import(pathToFileURL(require.resolve('@getpaseo/protocol/client-capabilities')));
const {Session}=await import(pathToFileURL(`${upstream}/server/dist/server/server/session.js`));
const file=new URL('../tests/fixtures/rp-3h-v021/switch-legacy-oracle.json',import.meta.url);
const row=(seq,type)=>({item:type==='provider_switch'?{type,fromProvider:'claude',toProvider:'codex',fromModel:null,toModel:null,
 fromSessionId:null,toSessionId:null,context:{includedItems:1,truncated:false,charCount:100,budgetChars:100000}}:{type,text:'offline response'},
 provider:type==='provider_switch'?'codex':'claude',timestamp:'2026-01-01T00:00:00.000Z',seqStart:seq,seqEnd:seq,sourceSeqRanges:[{startSeq:seq,endSeq:seq}],collapsed:[]});
const cases=[];
for(const switches of [true,false])for(const rewinds of [true,false])for(const markerOnly of [true,false]) {
 const source='offline-source';const messages=[];const streams=[];
 const session=Object.create(Session.prototype);
 session.clientCapabilities=new Set();
 session.clientSources=new Map([[source,{capabilities:new Set([
  ...(switches?[CLIENT_CAPS.timelineProviderSwitches]:[]),...(rewinds?[CLIENT_CAPS.timelineRewindOperations]:[]),CLIENT_CAPS.reasoningMergeEnum])}]]);
 session.delivery={currentSource:source,isModern:()=>true};
 session.loadAgentHistoryPayload=async()=>({id:'offline-agent',provider:'codex'});
 session.emit=message=>messages.push(message);
 session.emitForSource=message=>messages.push(message);
 session.sessionLogger={error:()=>{throw new Error('unexpected released handler error');}};
 const page={epoch:'offline-epoch',retirementCount:2,reset:false,staleCursor:false,gap:false,
  rows:markerOnly?[row(10,'provider_switch')]:[row(9,'assistant_message'),row(10,'provider_switch')],
  startSeq:markerOnly?10:9,endSeq:10,hasOlder:true,hasNewer:true,window:{minSeq:1,maxSeq:12,nextSeq:13},
  activeSegmentStartSeq:10,retirements:[{seq:11,retireFromSeq:5}]};
 let input;
 session.agentManager={fetchTimeline:async(id,request)=>{assert.equal(id,'offline-agent');input=request;return page;}};
 await session.handleFetchAgentTimelineRequest({requestId:'page',agentId:'offline-agent',direction:'before',limit:2,
  mergeWindow:true,cursor:{epoch:rewinds?'offline-epoch':'offline-epoch.r2',seq:11}},source);
 assert.equal(messages.length,1);
 const payload=messages[0].payload;
 assert.equal(payload.startCursor.seq,markerOnly?10:9);assert.equal(payload.endCursor.seq,10);
 assert.equal(payload.entries.some(entry=>entry.item.type==='provider_switch'),switches);
 assert.equal(Object.hasOwn(payload,'retirements'),rewinds);
 assert.equal(payload.epoch,rewinds?'offline-epoch':'offline-epoch.r2');
 assert.equal(input.cursor.epoch,'offline-epoch');
 assert.equal(payload.activeSegmentStartSeq,10);
 // Use the real forwarding method with a frozen already-serialized event.
 session.timelineSubscriptions=new Map([['subscription',{agentIds:new Set(['offline-agent']),owner:{source,emit:message=>streams.push(message)}}]]);
 session.buildAgentStreamPayload=(_event,event)=>({agentId:'offline-agent',epoch:'offline-epoch',seq:event.type==='timeline'?10:11,event});
 const marker={type:'timeline',provider:'codex',item:row(10,'provider_switch').item};
 session.forwardAgentStream({agentId:'offline-agent',retirementCount:2},marker);
 session.forwardAgentStream({agentId:'offline-agent',retirementCount:2},{type:'turn_completed',provider:'codex'});
 assert.equal(streams.length,switches?2:1);assert.equal(streams.at(-1).payload.seq,11);
 cases.push({name:`switches-${switches}-rewinds-${rewinds}-${markerOnly?'marker-only':'mixed-page'}`,
  capabilities:{timelineProviderSwitches:switches,timelineRewindOperations:rewinds},managerCursor:input.cursor,
  response:payload,live:streams.map(message=>({seq:message.payload.seq,epoch:message.payload.epoch,type:message.payload.event.type}))});
}
const text=JSON.stringify({reference:'0.21.0',scope:'released Session page/live handlers with in-memory manager; Rust capability gates still pending',network:false,cases},null,2)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,network:false,rust_public_switch_claimed:false}));
