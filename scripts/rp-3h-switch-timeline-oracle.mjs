#!/usr/bin/env node
// Released v0.21 TimelineProjection, synthetic rows, no daemon/model/credentials.
import assert from 'node:assert/strict';
import {pathToFileURL} from 'node:url';
import {readFile,writeFile} from 'node:fs/promises';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const {TimelineProjection}=await import(pathToFileURL(`${upstream}/server/dist/server/server/agent/timeline-projection.js`));
const {AgentTimelineItemPayloadSchema}=await import(pathToFileURL(`${upstream}/protocol/dist/messages.js`));
const tool=(status='running')=>({type:'tool_call',callId:'reused-call',name:'shell',detail:{type:'unknown',input:null,output:null},status,error:null});
const marker=(from='claude',to='pi')=>({type:'provider_switch',fromProvider:from,toProvider:to,fromModel:null,toModel:null,fromSessionId:null,toSessionId:null,context:{includedItems:1,truncated:false,charCount:100,budgetChars:18000}});
const user=text=>({type:'user_message',text});
const assistant=(text,messageId='reused-message')=>({type:'assistant_message',messageId,text});
const reasoning=text=>({type:'reasoning',text});
const plugin=data=>({type:'plugin',pluginId:'p',id:'stable',kind:'synthetic',version:1.5,data});
const definitions=[
 {name:'tool call identity reset at switch',items:[tool(),tool('completed'),marker(),tool(),tool('completed')]},
 {name:'same call and same turn cannot overwrite preceding provider',turn:'same-turn',items:[tool(),marker(),tool(),tool('completed')]},
 {name:'multiple switches reuse IDs safely',turn:'same-turn',items:[tool(),marker(),tool(),marker('pi','codex'),tool(),tool('completed')]},
 {name:'plugin stable identity remains while tools reset',items:[plugin(1),tool(),marker(),plugin(2),tool('completed')]},
 {name:'assistant same IDs separated by marker',items:[assistant('old'),marker(),assistant('new'),assistant(' suffix')]},
 {name:'reasoning chunks separated by marker',items:[reasoning('old'),reasoning(' source'),marker(),reasoning('new'),reasoning(' target')]},
 {name:'marker without turn starts a whole turn boundary',items:[user('old prompt'),assistant('old answer'),marker(),user('new prompt'),assistant('new answer')]},
 {name:'steered users and tool lifecycles around two switches',items:[user('old'),assistant('a'),user('steer'),assistant('b'),tool(),tool('completed'),marker(),user('new'),tool(),tool('completed'),marker('pi','claude'),assistant('last')]},
];
const cases=[];
for(const definition of definitions){
 let provider='claude';
 const rows=definition.items.map((item,index)=>{
  AgentTimelineItemPayloadSchema.parse(item);
  if(item.type==='provider_switch')provider=item.toProvider;
  return {seq:index+1,timestamp:'2026-01-01T00:00:00.000Z',provider,item,...(definition.turn?{turnId:definition.turn}:{})};
 });
 const projection=new TimelineProjection(rows);
 const incremental=new TimelineProjection();for(const row of rows)incremental.append(row);
 assert.deepEqual(incremental.getRows(),projection.getRows());
 const entries=JSON.parse(JSON.stringify(projection.getRows().map(({seq,...entry})=>entry)));
 const pages=[];const bounds={minSeq:1,maxSeq:rows.length,nextSeq:rows.length+1};
 for(const direction of ['tail','before','after'])for(const cursorSeq of direction==='tail'?[undefined]:[undefined,0,1,...rows.filter(row=>row.item.type==='provider_switch').map(row=>row.seq),rows.length])for(const limit of [1,2,0])for(const wholeTurns of [false,true]){
  const request={direction,...(cursorSeq===undefined?{}:{cursorSeq}),limit,wholeTurns};
  const result=projection.selectPage({bounds,...request});assert.deepEqual(result.retirements,[]);
  pages.push({request,anchors:result.entries.map(entry=>entry.seqStart),start:result.startSeq,end:result.endSeq,hasOlder:result.hasOlder,hasNewer:result.hasNewer});
 }
 cases.push({name:definition.name,rows,entries,activeSegmentStartSeq:projection.getActiveSegmentStartSeq(),pages});
}
const output={reference:'0.21.0',scope:'timeline provider source and marker segment identity/paging; no retirements',cases};
const file=new URL('../tests/fixtures/rp-3h-v021/switch-timeline-oracle.json',import.meta.url);
const text=JSON.stringify(output,null,2)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,pages:cases.reduce((count,entry)=>count+entry.pages.length,0),network:false}));
