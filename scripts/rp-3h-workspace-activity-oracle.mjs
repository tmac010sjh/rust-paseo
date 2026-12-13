#!/usr/bin/env node
// Released core workspace aggregation and history; synthetic data, no IO/providers.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const root='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
assert.equal(JSON.parse(await readFile(`${root}/server/package.json`,'utf8')).version,'0.21.0');
const {WorkspaceDirectory}=await import(pathToFileURL(`${root}/server/dist/server/server/workspace-directory.js`));
const {getAgentWaitingOn}=await import(pathToFileURL(`${root}/protocol/dist/agent-state-bucket.js`));
const at=n=>`2026-01-${String(n).padStart(2,'0')}T00:00:00.000Z`;
const workspaces=['one','two','empty'].map(workspaceId=>({workspaceId,cwd:'/tmp/same-cwd',createdAt:at(1),updatedAt:at(2)}));
const agent=(id,extra={})=>({id,workspaceId:'one',status:'idle',labels:{},updatedAt:at(3),archivedAt:null,...extra});
const child=(id,parent,extra={})=>agent(id,{labels:{'paseo.parent-agent-id':parent},...extra});
const vectors=[
 ['empty',[]],['idle',[agent('a')]],['error-read',[agent('a',{status:'error'})]],
 ['permission',[agent('a',{attentionReason:'permission',attentionTimestamp:at(5)})]],
 ['pending-permission',[agent('a',{pendingPermissions:[{id:'permission'}]})]],
 ['failed',[agent('a',{status:'error',requiresAttention:true,attentionReason:'error',attentionTimestamp:at(5)})]],
 ['turn',[agent('a',{status:'running'})]],['attention',[agent('a',{requiresAttention:true})]],
 ['waiting',[agent('a',{waitingOn:2,backgroundWork:{runningCount:7,count:9,heartbeatCount:3}})]],
 ['waiting-fallback',[agent('a',{backgroundWork:{runningCount:2,count:9,heartbeatCount:1}})]],
 ['waiting-zero',[agent('a',{waitingOn:0,backgroundWork:{runningCount:7,count:9}})]],
 ['descendant-attention',[agent('a'),child('b','a',{requiresAttention:true,attentionReason:'error',attentionTimestamp:at(6)})]],
 ['descendant-turn',[agent('a'),child('b','a',{status:'running'})]],
 ['descendant-waiting',[agent('a'),child('b','a',{waitingOn:2})]],
 ['cross-workspace-child',[agent('a'),child('b','a',{workspaceId:'two',requiresAttention:true,attentionReason:'error'})]],
 ['cycle',[child('a','b',{status:'running'}),child('b','a',{waitingOn:3})]],
 ['missing-parent',[child('a','missing',{attentionReason:'permission'})]],
 ['archived-parent',[agent('a',{archivedAt:at(4)}),child('b','a',{attentionReason:'permission'})]],
 ['hidden-agents',[agent('a',{status:'running',background:true}),agent('b',{attentionReason:'permission',internal:true}),agent('c',{requiresAttention:true,archivedAt:at(4)})]],
 ['priority',[agent('a',{status:'running'}),agent('b',{requiresAttention:true}),agent('c',{waitingOn:4}),agent('d',{requiresAttention:true,attentionReason:'error'}),agent('e',{attentionReason:'permission'})]],
 ['prompts',[agent('a',{lastUserMessageAt:at(5)}),agent('b',{lastUserMessageAt:at(6),archivedAt:at(7)}),agent('c',{lastUserMessageAt:at(9),internal:true}),agent('d',{lastUserMessageAt:at(10),background:true})]],
];
const cases=[];
async function run(name,steps){
 let current=[];
 const directory=new WorkspaceDirectory({
  listAgentPayloads:async()=>current.filter(a=>!a.internal),listProviderSubagentActivity:async()=>[],listTerminalActivityContributions:async()=>[],isProviderVisibleToClient:()=>true,
 });
 const outputs=[];
 for(const [index,agents] of steps.entries()){
  current=agents;
  const now=at(20+index);
  const aggregation=await directory.computeStatusAggregation({records:workspaces,activeWorkspaceIds:new Set(workspaces.map(w=>w.workspaceId))});
  const times=directory.updateBucketHistoryFromAggregation({activeRecords:workspaces,...aggregation,nowIso:now});
  const descriptors=workspaces.map(ws=>{
   const active=aggregation.contributingAgentsByWorkspaceId.get(ws.workspaceId)??[];
   const prompts=agents.filter(a=>a.workspaceId===ws.workspaceId&&!a.internal&&!a.background&&a.lastUserMessageAt).map(a=>a.lastUserMessageAt).sort();
   return {id:ws.workspaceId,status:aggregation.statusHolders.get(ws.workspaceId).status,statusEnteredAt:times.get(ws.workspaceId)??null,lastUserMessageAt:prompts.at(-1)??null,activityAt:null,waitingOn:active.reduce((n,a)=>n+getAgentWaitingOn(a),0),heartbeatCount:active.reduce((n,a)=>n+(a.backgroundWork?.heartbeatCount??0),0)};
  });
  outputs.push({now,agents,descriptors});
 }
 cases.push({name,steps:outputs});
}
for(const [name,agents] of vectors)await run(name,[agents]);
await run('history-transitions',[[agent('a',{status:'running'})],[agent('a',{status:'running',updatedAt:at(8)})],[agent('a',{requiresAttention:true,attentionTimestamp:at(9)})],[agent('a')],[],[agent('b',{status:'running'})]]);
const output=JSON.stringify({reference:'@getpaseo/server,protocol@0.21.0',scope:'core Agent contributions; no terminal or provider-native subagent activity source',workspaces,cases},null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/workspace-activity-oracle.json',import.meta.url);
if(process.argv[2]==='--write')await writeFile(file,output);else{assert.equal(process.argv[2],'--check');assert.equal(await readFile(file,'utf8'),output);}
console.log(JSON.stringify({passed:true,cases:cases.length,steps:cases.reduce((n,c)=>n+c.steps.length,0),network:false,external_models:false,production_access:false}));
