#!/usr/bin/env node
// Released AgentTimeline's switch transaction semantics, with an in-memory
// backend and injected precommit failure. No filesystem/database recovery claim.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const load=relative=>import(pathToFileURL(`${base}/server/dist/server/server/agent/timeline/internal/${relative}.js`));
const {AgentTimeline}=await load('agent-timeline');
const {MemoryTimelineBackend}=await load('memory-backend');
const scope={agentId:'offline-switch-agent'};
const summary={includedItems:1,truncated:false,charCount:100,budgetChars:18000};
const marker={provider:'codex',item:{type:'provider_switch',fromProvider:'claude',toProvider:'codex',fromModel:null,toModel:null,fromSessionId:null,toSessionId:'offline-target',context:summary}};
const input={messageId:'switch-message',fromProvider:'claude',fromPersistence:null,fromModel:null,toProvider:'codex',toConfig:{provider:'codex',cwd:'/offline'},targetPersistence:{provider:'codex',sessionId:'offline-target'},context:summary};
const cases=[];
class FaultBackend extends MemoryTimelineBackend {
 commitProviderSwitch(...args){if(this.failCommit){this.failCommit=false;throw new Error('offline backend failure');}return super.commitProviderSwitch(...args);}
}
const backend=new FaultBackend();
const timeline=new AgentTimeline(backend);
const head=async()=>{
 const h=await timeline.describe(scope);
 assert(Number.isSafeInteger(h.seq));assert(Number.isSafeInteger(h.size));
 return {seq:h.seq,size:h.size,activeSegmentStartSeq:h.activeSegmentStartSeq,retirementCount:h.retirementCount,
  switch:h.providerSwitch?{phase:h.providerSwitch.phase,messageId:h.providerSwitch.messageId,toProvider:h.providerSwitch.toProvider,...(h.providerSwitch.markerSeq===undefined?{}:{markerSeq:h.providerSwitch.markerSeq})}:null,rewindOpen:h.rewind!==null};
};
const record=async(name,extra={})=>cases.push({name,...extra,head:await head()});
const rejection=async operation=>{try{await operation();assert.fail('expected transaction rejection');}catch(error){if(error.code==='ERR_ASSERTION')throw error;return error.name;}};
await timeline.create(scope,{epoch:'offline-epoch',entries:[{provider:'claude',item:{type:'user_message',text:'source prompt',messageId:'source-message',clientMessageId:'source-message'}}]});
await record('initial-source');
let intent=await timeline.beginProviderSwitch(scope,input);
await record('begin-reserves-without-consuming-sequence');
await record('second-switch-rejected',{error:await rejection(()=>timeline.beginProviderSwitch(scope,input))});
await record('rewind-rejected-while-preparing',{error:await rejection(()=>timeline.beginRewind(scope,'source-message'))});
await timeline.completeProviderSwitch(scope,'wrong-intent');
await timeline.abandonProviderSwitch(scope,'wrong-intent');
await record('wrong-id-cleanup-is-no-op');
let published=0;
const absent=await timeline.commitProviderSwitch(scope,'wrong-intent',{markerEntry:marker,publish:()=>published++});
assert.equal(published,0);
await record('wrong-id-commit-is-absent',{result:absent.kind});
backend.failCommit=true;
await record('backend-failure-keeps-preparing-and-sequence',{error:await rejection(()=>timeline.commitProviderSwitch(scope,intent.id,{markerEntry:marker,publish:()=>published++}))});
assert.equal(published,0);
await timeline.abandonProviderSwitch(scope,intent.id);
await record('abandon-preparing-keeps-history');
const rewind=await timeline.beginRewind(scope,'source-message');
await record('switch-rejected-while-rewinding',{error:await rejection(()=>timeline.beginProviderSwitch(scope,input))});
await timeline.abandonRewind(scope,rewind.id);
intent=await timeline.beginProviderSwitch(scope,input);
const committed=await timeline.commitProviderSwitch(scope,intent.id,{markerEntry:marker,publish:commit=>{published++;assert.equal(commit.row.seq,2);assert.equal(backend.head(scope).activeSegmentStartSeq,2);}});
await record('commit-advances-marker-and-segment-before-publication',{result:committed.kind,published});
await timeline.abandonProviderSwitch(scope,intent.id);
await record('abandon-cannot-erase-committed-switch');
await record('rewind-rejected-while-committed',{error:await rejection(()=>timeline.beginRewind(scope,'source-message'))});
await timeline.completeProviderSwitch(scope,intent.id);
await record('complete-only-clears-intent');
await timeline.completeProviderSwitch(scope,intent.id);
await record('complete-is-idempotent');
await record('source-rewind-rejected-after-switch',{error:await rejection(()=>timeline.beginRewind(scope,'source-message'))});
const secondInput={...input,fromProvider:'codex',toProvider:'pi',messageId:'switch-again',toConfig:{provider:'pi',cwd:'/offline'}};
const secondMarker={provider:'pi',item:{...marker.item,fromProvider:'codex',toProvider:'pi',toSessionId:null}};
intent=await timeline.beginProviderSwitch(scope,secondInput);
const unpublished=await timeline.commitProviderSwitch(scope,intent.id,{markerEntry:secondMarker,publish:()=>{throw new Error('offline socket closed');}});
assert.equal(unpublished.error.message,'offline socket closed');
await record('publish-failure-does-not-rollback-marker',{result:unpublished.kind});
await timeline.completeProviderSwitch(scope,intent.id);
await record('publish-failure-can-complete');
const output={reference:'0.21.0',scope:'released AgentTimeline + memory backend switch intent/commit operations, not disk crash recovery',network:false,external_models:false,cases};
const text=JSON.stringify(output,null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/switch-intent-oracle.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,network:false,disk_recovery_claimed:false}));
