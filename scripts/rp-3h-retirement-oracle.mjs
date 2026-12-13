#!/usr/bin/env node
// Node-only forward contract for the next Rust retirement/projection stage.
// Every append/retirement/page calls the unmodified released implementation.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {AgentTimeline}=await import(pathToFileURL(`${base}/timeline/internal/agent-timeline.js`));
const {MemoryTimelineBackend}=await import(pathToFileURL(`${base}/timeline/internal/memory-backend.js`));
const scope={agentId:'offline-retirement-agent'};
const timestamp='2026-01-01T00:00:00.000Z';
const user=(id,turnId)=>({timestamp,provider:'claude',turnId,providerMessageId:`provider-${id}`,
  item:{type:'user_message',messageId:id,clientMessageId:`client-${id}`,text:`offline ${id}`}});
const assistant=(id,turnId,text='offline reply')=>({timestamp,provider:'claude',turnId,item:{type:'assistant_message',messageId:id,text}});
const tool=(id,turnId,status='running')=>({timestamp,provider:'claude',turnId,
  item:{type:'tool_call',callId:id,name:'offline-shell',status,error:null,detail:{type:'unknown',input:null,output:null}}});
const summary={includedItems:0,truncated:false,charCount:0,budgetChars:18000};
const marker={timestamp,provider:'codex',item:{type:'provider_switch',fromProvider:'claude',toProvider:'codex',fromModel:null,toModel:null,
  fromSessionId:null,toSessionId:null,context:summary}};
const switchInput={messageId:'offline-switch',fromProvider:'claude',fromPersistence:null,fromModel:null,toProvider:'codex',
  toConfig:{provider:'codex',cwd:'/offline'},targetPersistence:null,context:summary};
const definitions=[
  {name:'all-rows-retired',seed:[user('a','a'),assistant('aa','a')],actions:[{rewind:'a'}]},
  {name:'suffix-and-tail-coverage',seed:[user('a','a'),assistant('aa','a'),user('b','b'),assistant('bb','b')],actions:[{rewind:'b'}]},
  {name:'late-output-of-retired-turn-is-dropped',seed:[user('a','a'),assistant('aa','a'),user('b','b'),tool('retired-call','b')],
    actions:[{rewind:'b'},{ingest:assistant('late','b')},{ingest:tool('retired-call','b','completed')},{ingest:assistant('fresh','fresh')}]},
  {name:'retired-tool-identity-without-turn-is-dropped',seed:[user('a','a'),user('b','b'),tool('same',undefined)],
    actions:[{rewind:'b'},{ingest:tool('same',undefined,'completed')},{ingest:tool('other','new','completed')}]},
  {name:'shared-active-turn-permits-late-output',seed:[user('a','same-turn'),assistant('same-message','same-turn','before'),user('b','same-turn'),assistant('same-message','same-turn',' after')],
    actions:[{rewind:'b'},{ingest:assistant('late','same-turn')}]},
  {name:'prefix-tool-updated-after-target-keeps-its-anchor',seed:[user('a','shared'),tool('prefix-call','shared'),user('b','shared'),tool('prefix-call','shared','completed')],
    actions:[{rewind:'b'}]},
  {name:'repeated-retirements-coalesce-without-active-anchor',seed:[user('a','a'),assistant('aa','a')],
    actions:[{rewind:'a'},{ingest:user('b','b')},{ingest:assistant('bb','b')},{rewind:'b'},{ingest:user('c','c')},{rewind:'c'}]},
  {name:'retirements-separated-by-active-rows-stay-separate',seed:[user('a','a'),assistant('aa','a'),user('b','b')],
    actions:[{rewind:'b'},{ingest:user('c','c')},{ingest:assistant('cc','c')},{ingest:user('d','d')},{rewind:'d'}]},
  {name:'marker-resets-retired-turn-and-tool-keys',seed:[user('a','reused'),tool('reused','reused')],
    actions:[{rewind:'a'},{switch:true},{ingest:{...user('b','reused'),provider:'codex'}},{ingest:{...tool('reused','reused'),provider:'codex'}}]},
  {name:'latest-retired-tool-removes-live-identity-even-if-prefix-reuses-id',seed:[user('a','a'),tool('same','a'),user('b','b'),tool('same','b')],
    actions:[{rewind:'b'},{ingest:tool('same','a','completed')}]},
];
const cases=[];
for(const definition of definitions){
  const backend=new MemoryTimelineBackend();
  const timeline=new AgentTimeline(backend);
  await timeline.create(scope,{epoch:'offline-epoch',timestamp,entries:definition.seed});
  const states=[];
  const freeze=async action=>{
    const h=await timeline.describe(scope);
    const rows=await timeline.readRows(scope);
    const head={seq:h.seq,size:h.size,retirementCount:h.retirementCount,activeSegmentStartSeq:h.activeSegmentStartSeq};
    const pages=[];
    for(const direction of ['tail','before','after'])for(const seq of direction==='tail'?[undefined]:[0,...Array.from({length:h.seq},(_,i)=>i+1)])for(const limit of [0,1,2])for(const wholeTurns of [false,true]){
      const options={direction,limit,wholeTurns,...(seq===undefined?{}:{cursor:{epoch:h.epoch,seq}})};
      const page=await timeline.fetch(scope,options);
      pages.push({options,result:{anchors:page.rows.map(row=>row.seqStart),start:page.startSeq,end:page.endSeq,
        hasOlder:page.hasOlder,hasNewer:page.hasNewer,retirements:page.retirements,reset:page.reset,staleCursor:page.staleCursor,gap:page.gap}});
    }
    states.push({action,head,rows,retiredSeqs:backend.retiredRows(scope).map(row=>row.seqStart),pages});
  };
  await freeze({kind:'seed'});
  for(const action of definition.actions){
    if(action.rewind){
      const intent=await timeline.beginRewind(scope,action.rewind);
      await timeline.recordRewindCut(scope,intent.id,{kind:'at_target'});
      const result=await timeline.completeRewind(scope,intent.id);
      assert.equal(result.kind,'retired');
      assert.equal((await timeline.completeRewind(scope,intent.id)).kind,'absent');
      await freeze({kind:'rewind',target:action.rewind,retirement:result.retirement});
    }else if(action.switch){
      const intent=await timeline.beginProviderSwitch(scope,switchInput);
      await timeline.commitProviderSwitch(scope,intent.id,{markerEntry:marker});
      await timeline.completeProviderSwitch(scope,intent.id);
      await freeze({kind:'switch'});
    }else{
      const result=await timeline.ingest(scope,action.ingest);
      await freeze({kind:'ingest',entry:action.ingest,result:result.kind});
    }
  }
  cases.push({name:definition.name,seed:definition.seed,states});
}
const output={reference:'0.21.0',scope:'Node-only AgentTimeline/MemoryTimelineBackend retirement projection, late-output and source-coverage contract; Rust implementation pending',network:false,external_models:false,cases};
const text=JSON.stringify(output)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/retirement-oracle.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,node_only:true,cases:cases.length,states:cases.reduce((n,c)=>n+c.states.length,0),pages:cases.reduce((n,c)=>n+c.states.reduce((s,r)=>s+r.pages.length,0),0),network:false}));
