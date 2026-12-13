#!/usr/bin/env node
// Published Codex helper, pure fake transport: no daemon, FS history or model.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
import path from 'node:path';
const reference='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const {revertCodexConversation}=await import(pathToFileURL(`${reference}/dist/server/server/agent/providers/codex/rewind.js`));
const version=JSON.parse(await readFile(`${reference}/package.json`,'utf8')).version;assert.equal(version,'0.21.0');
const normal=[{messageId:'m1',turnId:'t1'},{messageId:'m2',turnId:'t2'},{messageId:'m3',turnId:'t3'}];
const shared=[{messageId:'m1',turnId:'t1'},{messageId:'m2',turnId:'t2'},{messageId:'m3',turnId:'t2'},{messageId:'m4',turnId:'t3'}];
const cases=[];
for(const [layout,messages] of [['normal',normal],['steered',shared],['unscoped',normal.map(m=>({...m,turnId:null}))]])
 for(const mode of ['legacy','modern','paginated'])
  for(const index of [0,1,messages.length-1])
   cases.push({name:`${layout}-${mode}-${index}`,messages,target:messages[index].messageId,historyMode:mode==='paginated'?'paginated':'legacy',rollbackAvailable:mode!=='modern'});
for(const stage of ['metadata','fork','rollback','bind'])for(const mode of ['legacy','modern'])cases.push({name:`fail-${stage}-${mode}`,messages:shared,target:'m3',historyMode:'legacy',rollbackAvailable:mode==='legacy',fail:stage});
for(const bad of ['missing','empty'])cases.push({name:bad,messages:bad==='empty'?[]:normal,target:'absent',historyMode:'legacy',rollbackAvailable:true});
for(const stage of ['fork','rollback'])cases.push({name:`malformed-${stage}`,messages:normal,target:'m2',historyMode:'legacy',rollbackAvailable:true,malformed:stage});
const results=[];
for(const input of cases) {
 const calls=[];let current='source',cut=null,error=false;
 const client={async request(method,params) {
  calls.push({method,params});
  const stage=method==='thread/read'?'metadata':method==='thread/fork'?'fork':'rollback';
  if(input.fail===stage)throw new Error('injected native failure');
  if(input.malformed===stage)return {thread:{id:42}};
  if(stage==='metadata')return {thread:{historyMode:input.historyMode}};
  if(stage==='fork')return {thread:{id:'forked'},model:'test-model',modelProvider:'offline',serviceTier:null,cwd:'/isolated/project',approvalPolicy:'on-request',approvalsReviewer:'user',sandbox:{type:'workspaceWrite'}};
  assert.equal(method,'thread/rollback');assert.equal(params.threadId,'forked');return {thread:{id:'forked'}};
 }};
 const list=input.messages;
 try{cut=await revertCodexConversation({client,threadId:'source',messageId:input.target,cwd:'/isolated/project',model:'test-model',config:{approval_policy:'on-request',sandbox_mode:'workspace-write'},threadRollbackAvailable:input.rollbackAvailable,userMessageTurns:{list:()=>list,count:()=>list.length,resolve:id=>{const index=list.findIndex(m=>m.messageId===id);return index<0?null:{index,turnId:list[index].turnId};}},setThreadId:async id=>{calls.push({method:'bind',params:{threadId:id}});current=id;if(input.fail==='bind')throw new Error('after native rebind');}});}catch{error=true;}
 results.push({input,output:{calls,current,cut,error}});
}
const output={schema_version:1,reference:version,scope:'published Codex rewind helper calls and cuts; fake transport, not full manager/provider support',network:false,external_models:false,cases:results};
const file=process.env.RP3H_CODEX_FIXTURE??path.resolve('tests/fixtures/rp-3h-v021/codex-rewind-oracle.json');
if(process.argv.includes('--write'))await writeFile(file,JSON.stringify(output,null,2)+'\n');else assert.deepEqual(output,JSON.parse(await readFile(file,'utf8')));
console.log(JSON.stringify({passed:true,cases:results.length,reference:version}));
