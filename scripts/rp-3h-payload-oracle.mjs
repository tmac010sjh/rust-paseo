#!/usr/bin/env node
// Released Node projection with >4 MiB bodies; fixtures retain only stable digests.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {AgentTimeline}=await import(pathToFileURL(`${base}/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend}=await import(pathToFileURL(`${base}/timeline/internal/memory-backend.js`));
const timestamp='2026-01-01T00:00:00.000Z';
const stable=v=>Array.isArray(v)?v.map(stable):v&&typeof v==='object'?Object.fromEntries(Object.keys(v).sort().map(k=>[k,stable(v[k])])):v;
const digest=v=>createHash('sha256').update(JSON.stringify(stable(v))).digest('hex');
const assistant=(seq,shared=false)=>({timestamp,provider:'pi',turnId:shared?'shared-turn':`t-${seq}`,item:{type:'assistant_message',messageId:shared?'shared-message':`m-${seq}`,text:shared?'x'.repeat(32768):'中🦀'.repeat(3400)}});
const tool=(status)=>({timestamp,provider:'pi',turnId:'tool-turn',item:{type:'tool_call',callId:'stable-call',name:'offline-shell',status,error:null,detail:{type:'unknown',input:{text:'x'.repeat(24000)},output:null}}});
const definitions=[
 {name:'cold-tool-update-across-retirement',seed:[tool('running'),...Array.from({length:220},(_,i)=>assistant(i+2)),{timestamp,provider:'pi',turnId:'target-turn',item:{type:'user_message',messageId:'target',text:'target'}}],actions:[{ingest:tool('completed')},{rewind:'target'}]},
 {name:'merged-assistant-larger-than-resident-budget',seed:Array.from({length:180},(_,i)=>assistant(i+1,true)),actions:[]},
];
const cases=[];
for(const definition of definitions){
 const backend=new MemoryTimelineBackend();
 const timeline=new AgentTimeline(backend);
 const scope={agentId:definition.name};
 await timeline.create(scope,{epoch:'offline-epoch',timestamp,entries:definition.seed});
 const states=[];
 const freeze=async action=>{
  const head=await timeline.describe(scope);
  const pages=[];
  for(const [direction,seq,limit] of [['after',0,1],['after',1,2],['after',220,2],['before',4,2],['tail',undefined,1],['tail',undefined,2]]){
   const options={direction,limit,...(seq===undefined?{}:{cursor:{epoch:head.epoch,seq}})};
   const page=await timeline.fetch(scope,options);
   const raw=backend.requireState(scope).projection.selectPage({bounds:page.window,direction:page.reset?'tail':direction,cursorSeq:page.reset?undefined:seq,limit});
   const bare=rows=>rows.map(({seq,...entry})=>entry);
   pages.push({options,result:{entriesSha256:digest(bare(raw.entries)),servedEntriesSha256:digest(bare(page.rows)),anchors:page.rows.map(r=>r.seqStart),start:page.startSeq,end:page.endSeq,hasOlder:page.hasOlder,hasNewer:page.hasNewer,retirements:page.retirements}});
  }
  states.push({action,head:{seq:head.seq,size:head.size,retirementCount:head.retirementCount},pages});
 };
 await freeze({kind:'seed'});
 for(const action of definition.actions){
  if(action.ingest){await timeline.ingest(scope,action.ingest);await freeze({kind:'update'});}
  else {const intent=await timeline.beginRewind(scope,action.rewind);await timeline.recordRewindCut(scope,intent.id,{kind:'at_target'});const retired=await timeline.completeRewind(scope,intent.id);assert.equal(retired.kind,'retired');await freeze({kind:'retirement',seq:retired.retirement.seq,retireFromSeq:retired.retirement.retireFromSeq});}
 }
 cases.push({name:definition.name,states});
}
const result={reference:'0.21.0',network:false,external_models:false,scope:'unmodified TimelineProjection raw selection and AgentTimeline served-content digests; Rust checks raw selection, served clipping remains pending',cases};
const text=JSON.stringify(result,null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/payload-oracle.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,states:cases.reduce((n,c)=>n+c.states.length,0),pages:cases.reduce((n,c)=>n+c.states.reduce((m,s)=>m+s.pages.length,0),0),network:false}));
