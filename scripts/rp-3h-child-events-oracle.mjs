#!/usr/bin/env node
// Released Session forwarding + workspace aggregation; offline, no daemon or credentials.
import assert from 'node:assert/strict';
import {readFile, writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server';
const {Session}=await import(pathToFileURL(`${base}/session.js`));
const {WorkspaceDirectory}=await import(pathToFileURL(`${base}/workspace-directory.js`));
const {ProviderSubagentUpdateMessageSchema}=await import(pathToFileURL('/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/protocol/dist/messages.js'));
const parent='00000000-0000-4000-8000-000000000123',time='2026-01-01T00:00:00.000Z';
const updates=[
 {type:'upsert',subagent:{id:'child',parentAgentId:parent,provider:'claude',status:'running',title:'offline',description:null,toolCallId:'spawn',parentSubagentId:null,cwd:null,subtitle:null,createdAt:time,updatedAt:time}},
 ...[{type:'assistant_message',text:'offline child'},{type:'notification',level:'info',message:'notice'}].map(item=>({type:'timeline',parentAgentId:parent,subagentId:'child',provider:'claude',row:{seq:1,timestamp:time,item},epoch:'child-epoch'})),
 {type:'remove',parentAgentId:parent,subagentId:'child'},
];
const cases=[];
for(const modern of [false,true]) for(const caps of [[],['provider_subagents'],['projected_subagent_timeline'],['provider_subagents','projected_subagent_timeline'],['provider_subagents','projected_subagent_timeline','timeline_notifications']]) {
 for(const wanted of [0,1,2]) for(const update of updates) {
  const source='connection',messages=[];
  const supports=cap=>caps.includes(cap);
  const session={eventSubscriptions:new Map(Array.from({length:wanted},(_,i)=>[`owner-${i}`,{events:new Set(['agent.provider_subagents.update']),owner:{source,emit:message=>messages.push({...structuredClone(message),...(modern?{payload:{...structuredClone(message.payload),subscriptionId:`owner-${i}`}}:{})})}}])),
   clientSources:new Map([[source,{capabilities:new Set(caps)}]]),onMessageToSource:(_,m)=>messages.push(m),
   delivery:{isModern:()=>modern},supports,supportsForSource:supports,
   supportsTimelineItem:(item)=>item.type!=='notification'||supports('timeline_notifications'),
   supportsSubagentTimelineItem:Session.prototype.supportsSubagentTimelineItem,
  };
  Session.prototype.forwardProviderSubagentUpdate.call(session,update);
  for(const message of messages) ProviderSubagentUpdateMessageSchema.parse(message);
  cases.push({modern,caps,wanted,update,messages});
 }
}
const activity=[];
for(const mode of ['idle','running','permission','failed','waiting','attention','background','archived','cycle','other-workspace']) {
 const agent={id:parent,workspaceId:'workspace',status:mode==='running'?'running':'idle',pendingPermissions:mode==='permission'?[{}]:[],requiresAttention:['failed','attention'].includes(mode),attentionReason:mode==='failed'?'error':null,waitingOn:mode==='waiting'?2:0,labels:{},background:mode==='background',archivedAt:mode==='archived'?time:null};
 if(mode==='cycle')agent.labels['paseo.parent-agent-id']=parent;
 if(mode==='other-workspace')agent.workspaceId='other';
 for(const live of [false,true])for(const status of ['running','completed']){
  const holders=new Map([['workspace',{status:mode==='permission'?'needs_input':mode==='failed'?'failed':mode==='running'?'running':mode==='waiting'?'waiting':mode==='attention'?'attention':'done'}]]),entries=new Map();
  WorkspaceDirectory.prototype.applyProviderSubagentContributions.call({}, {activeAgents:[agent].filter(a=>!a.background&&!a.archivedAt),providerSubagentActivity:live?[{parentAgentId:parent,status,updatedAt:time}]:[],descriptorsByWorkspaceId:holders,activityEntriesByWorkspaceId:entries});
  activity.push({mode,live,status,agent,expected:holders.get('workspace'),entries:[...entries]});
 }
}
const result={reference:'0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §62',network:false,external_models:false,production_access:false,cases,activity};
const file=new URL('../tests/fixtures/rp-3h-v021/child-events-oracle.json',import.meta.url),text=JSON.stringify(result)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,activity:activity.length,network:false,external_models:false,production_access:false}));
