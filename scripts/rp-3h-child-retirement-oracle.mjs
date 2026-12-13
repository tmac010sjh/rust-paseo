#!/usr/bin/env node
// Released ProviderSubagentStore + AgentTimeline, memory backend, no network/model.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {AgentTimeline}=await import(pathToFileURL(`${base}/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend}=await import(pathToFileURL(`${base}/timeline/internal/memory-backend.js`));
const {ProviderSubagentStore}=await import(pathToFileURL(`${base}/provider-subagents/store.js`));
const timestamp='2026-01-01T00:00:00.000Z';
const parent='offline-parent',scope={agentId:parent};
const user=id=>({timestamp,provider:'claude',providerMessageId:`native-${id}`,item:{type:'user_message',messageId:id,text:'offline'}});
const tool=(callId,provider)=>({timestamp,...(provider?{provider}:{}),item:{type:'tool_call',callId,name:'offline',status:'completed',error:null,detail:{type:'unknown',input:null,output:null}}});
const clean=update=>{if(update?.epoch){const {epoch,...rest}=update;return rest;}return update;};
const names=['descendants','provider-match','prefix-tool','orphan','sticky-null','sticky-omitted','cycle','reordered-descendants','history-first','removed-child','providerless-tool','timeline-first','sticky-fields','descriptorless','root-cycle','foreign-descendant','prefix-late-update'];
const cases=[];
for(const variant of names){
 const timeline=new AgentTimeline(new MemoryTimelineBackend()),store=new ProviderSubagentStore(timeline);
 const seed=[user('u1'),tool('prefix','claude'),user('u2'),tool('retired',variant==='providerless-tool'?undefined:'claude')];
 if(variant==='prefix-late-update')seed.push(tool('prefix','claude'));
 await timeline.create(scope,{epoch:'offline',timestamp,entries:seed});
 let events=[{type:'upsert',id:'root',toolCallId:'retired',timestamp,title:'offline'}, {type:'upsert',id:'child',parentSubagentId:'root',timestamp}, {type:'upsert',id:'grandchild',parentSubagentId:'child',timestamp},{type:'upsert',id:'keep',toolCallId:'prefix',timestamp}];
 if(variant==='prefix-tool')events[0].toolCallId='prefix';
 if(variant==='reordered-descendants')events=[events[2],events[1],events[0],events[3]];
 if(variant==='provider-match'||variant==='providerless-tool')events.push({type:'upsert',id:'other-provider',toolCallId:'retired',timestamp,provider:'codex'});
 if(variant==='orphan')events.push({type:'upsert',id:'orphan',parentSubagentId:'absent',toolCallId:null,timestamp});
 if(variant==='cycle')events.push({type:'upsert',id:'cycle-a',parentSubagentId:'cycle-b',timestamp},{type:'upsert',id:'cycle-b',parentSubagentId:'cycle-a',timestamp});
 if(variant==='root-cycle')events[0].parentSubagentId='grandchild';
 if(variant==='foreign-descendant')events[1].provider='codex';
 if(variant==='sticky-null'||variant==='sticky-omitted'){
  events.push({type:'upsert',id:'root',timestamp,description:'description'});
  if(variant==='sticky-null')events.push({type:'upsert',id:'root',timestamp,toolCallId:null});
 }
 if(variant==='sticky-fields'){
  events.push({type:'upsert',id:'root',timestamp,title:null,cwd:'/offline',subtitle:'phase',description:'description',status:'completed'});
  events.push({type:'upsert',id:'root',timestamp:'2026-01-02T00:00:00.000Z',cwd:null,subtitle:null,description:null});
 }
 const operations=[];
 async function apply(provider,event){
  const update=clean(await store.apply(parent,provider,event));
  operations.push({kind:'apply',provider,event,result:update});
 }
 if(variant==='timeline-first')await apply('claude',{type:'timeline',id:'root',timestamp,item:{type:'assistant_message',text:'first child entry'}});
 if(variant==='descriptorless')await apply('claude',{type:'timeline',id:'hidden',timestamp,item:{type:'assistant_message',text:'no descriptor'}});
 await store.apply('other-parent','claude',{type:'upsert',id:'root',toolCallId:'retired',timestamp});
 for(const {provider,...event} of events)await apply(provider??'claude',event);
 if(variant==='history-first'||variant==='timeline-first'||variant==='descriptorless'){
  const history=[{provider:'claude',event:{type:'upsert',id:'history-child',toolCallId:'retired',timestamp}}, {provider:'claude',event:{type:'upsert',id:variant==='descriptorless'?'hidden':'root',toolCallId:null,timestamp}}];
  const updates=(await store.applyHistory(parent,history)).map(clean);
  operations.push({kind:'history',events:history,result:updates});
 }
 if(variant==='removed-child')await apply('claude',{type:'remove',id:'child'});
 await apply('claude',{type:'timeline',id:'root',timestamp,item:{type:'assistant_message',text:'offline child'}});
 const before=await store.list(parent);
 const ids=[...new Set([...events.map(e=>e.id),'hidden','history-child'])];
 const held=await timeline.listChildren(parent);
 const histories=[];
 for(const id of ids){if(held.some(c=>c.subagentId===id))histories.push({id,rows:await timeline.readRows({agentId:parent,subagentId:id})});}
 const intent=await timeline.beginRewind(scope,'u2');await timeline.recordRewindCut(scope,intent.id,{kind:'at_target'});
 const callbacks=[];
 const commit=await timeline.completeRewind(scope,intent.id,{publish:x=>callbacks.push(x.retiredChildIds)});
 assert.deepEqual(callbacks,[commit.retiredChildIds]);
 const after=await store.list(parent);
 assert.deepEqual(after,before.filter(x=>!commit.retiredChildIds.includes(x.id)));
 assert.equal((await timeline.completeRewind(scope,intent.id)).kind,'absent');assert.equal(callbacks.length,1);
 for(const id of commit.retiredChildIds){
  assert.equal(await store.apply(parent,'claude',{type:'upsert',id,timestamp,status:'running'}),null);
  assert.equal(await store.apply(parent,'claude',{type:'timeline',id,timestamp,item:{type:'assistant_message',text:'late'}}),null);
  assert.equal(await store.apply(parent,'claude',{type:'remove',id}),null);
  assert.deepEqual(await store.applyHistory(parent,[{provider:'claude',event:{type:'upsert',id,timestamp}}]),[]);
 }
 for(const h of histories)assert.deepEqual(await timeline.readRows({agentId:parent,subagentId:h.id}),h.rows);
 assert.equal((await store.get('other-parent','root')).status,'running');
 cases.push({name:variant,seed,operations,before,histories,retired:commit.retiredChildIds,after,childHistoryRetained:true,duplicateCompletionAbsent:true,otherParentIsolated:true});
}
const output={reference:'0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §60',scope:'Released descriptor/history/sticky/retirement semantics; Rust persistence and faults validated independently; Daemon/public feature still gated',network:false,external_models:false,production_access:false,cases};
const file=new URL('../tests/fixtures/rp-3h-v021/child-retirement-oracle.json',import.meta.url);
const text=JSON.stringify(output)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,network:false,external_models:false,production_access:false}));
