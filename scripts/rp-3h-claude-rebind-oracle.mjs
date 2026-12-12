#!/usr/bin/env node
// Actual released SDK forks + released prompt converter. No query or model.
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,readFile,writeFile,rm} from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import {pathToFileURL} from 'node:url';
import {publishedPromptIds} from './rp-3h-claude-history-oracle.mjs';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude';
const {realClaudeRewindSdk}=await import(pathToFileURL(`${base}/rewind.js`));
const {convertClaudeHistoryEntry}=await import(pathToFileURL(`${base}/agent.js`));
const sourceId='00000000-0000-4000-8000-000000000100';
const fixture=JSON.parse(await readFile('tests/fixtures/rp-3h-v021/claude-fork-oracle.json','utf8'));
async function prompt(entry){
 if(entry.isSidechain)return null;
 const items=await convertClaudeHistoryEntry(entry,async()=>[]);
 const prompts=items.filter(item=>item.type==='user_message'&&item.messageId);
 assert(prompts.length<=1);
 return prompts[0]?.messageId??null;
}
const inputs=fixture.cases.map((entry,fixtureIndex)=>({...entry,fixtureIndex})).filter(entry=>entry.output.kind!=='error');
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
const row=(n,type,parent,extra={})=>({type,uuid:id(n),parentUuid:parent===null?null:id(parent),sessionId:sourceId,...(['user','assistant'].includes(type)?{message:{role:type,content:'offline'}}:{}),...extra});
const queued=(n,source,parent=1)=>row(n,'attachment',parent,{attachment:{type:'queued_command',commandMode:'prompt',source_uuid:source,prompt:'offline'}});
for(const [name,entries,target] of [
 ['queued-local-prompt',[row(1,'user',null),queued(2,id(1)),row(3,'assistant',2)],null],
 ['queued-external-prompt',[row(1,'user',null),queued(2,id(99)),row(3,'assistant',2)],null],
 ['queued-self-prompt',[row(1,'user',null),queued(2,id(2)),row(3,'assistant',2)],null],
 ['queued-external-trim',[row(1,'user',null),queued(2,` ${id(99)} `),row(3,'assistant',2)],null],
 ['nonadjacent-replay-id',[row(1,'user',null),row(2,'user',1),queued(3,id(1),2),row(4,'assistant',3)],null],
 ['excluded-user-records',[row(1,'user',null),row(2,'user',1,{isSynthetic:true}),row(3,'user',2,{isMeta:true}),row(4,'user',3,{noCommandRan:true}),row(5,'assistant',4)],null],
 ['mixed-tool-result-text',[row(1,'user',null,{isSynthetic:true,message:{role:'user',content:[{type:'text',text:'offline'},{type:'tool_result',tool_use_id:'offline',content:'offline'}]}}),row(2,'assistant',1)],null],
 ['queued-dropped-suffix',[row(1,'user',null),row(2,'assistant',1),queued(3,id(99),2),row(4,'assistant',3)],id(2)],
 ['missing-uuid-prompt',[row(1,'user',null),{type:'attachment',sessionId:sourceId,attachment:{type:'queued_command',commandMode:'prompt',source_uuid:id(99),prompt:'offline'}},row(2,'assistant',1)],null],
 ['noise-user-records',[row(1,'user',null,{message:{role:'user',content:'No response requested.'}}),row(2,'user',1,{message:{role:'user',content:'<task-notification>offline</task-notification>'}}),row(3,'user',2),row(4,'assistant',3)],null],
])inputs.push({input:{name,entries,target}});
const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-rebind-'));
const cases=[];
try{
 for(const [index,existing] of inputs.entries()){
  const dir=path.join(temp,String(index));await mkdir(dir,{mode:0o700});
  const input=existing.input;
  const original=(input.raw??'')+input.entries.map(row=>JSON.stringify(row)+'\n').join('');
  let source=input.entries;
  let session=sourceId;
  let bytes=original;
  const labels=new Map();
  const stages=[];
  await writeFile(path.join(dir,`${session}.jsonl`),bytes,{mode:0o600});
  for(let stage=1;stage<=2;stage++){
   const sourceFile=path.join(dir,`${session}.jsonl`);
   const fork=await realClaudeRewindSdk.forkSession(session,{transcriptPath:sourceFile,...(stage===1&&input.target?{upToMessageId:input.target}:{})});
   const file=path.join(dir,`${fork.sessionId}.jsonl`);
   const nextBytes=await readFile(file,'utf8');
   const rows=nextBytes.trim().split('\n').map(line=>JSON.parse(line));
   const priorLabels=new Map(labels);
   for(const row of rows){
    if(!row.forkedFrom)continue;
    assert.equal(row.forkedFrom.sessionId,session);
    labels.set(row.uuid,`fork${stage}:${priorLabels.get(row.forkedFrom.messageUuid)??row.forkedFrom.messageUuid}`);
   }
   const mapping=new Map();
   const ids=[];
   for(const row of rows){
    const target=await prompt(row);
    if(!target)continue;
    const originalRow=source.find(entry=>entry.uuid===row.forkedFrom?.messageUuid);
    assert(originalRow,'every replayed prompt has one immediate source row');
    const prior=await prompt(originalRow);
    assert(prior);
    assert(!mapping.has(prior)||mapping.get(prior)===target);
    mapping.set(prior,target);
    if(ids.at(-1)!==target)ids.push(target);
   }
   assert.equal(new Set(mapping.values()).size,mapping.size);
   assert.deepEqual(ids,await publishedPromptIds(file));
   assert.equal(await readFile(sourceFile,'utf8'),bytes);
   const label=(id,old=false)=>(old?priorLabels:labels).get(id)??id;
   stages.push({sourceSessionMatches:true,replayPromptIds:ids.map(id=>label(id)),promptIdMap:[...mapping].map(([from,to])=>[label(from,true),label(to)]).sort((a,b)=>a[0]<b[0]?-1:a[0]>b[0]?1:0),sourceUnchanged:true});
   session=fork.sessionId;source=rows;bytes=nextBytes;
  }
  assert.equal(await readFile(path.join(dir,`${sourceId}.jsonl`),'utf8'),original);
  cases.push({...('fixtureIndex' in existing?{fixtureIndex:existing.fixtureIndex}:{input}),name:input.name,stages});
 }
 const out={reference:'@getpaseo/server@0.21.0 realClaudeRewindSdk / convertClaudeHistoryEntry / AgentManager.readProviderPromptIds',scope:'two immediate-source identity mappings from actual SDK-generated files; target IDs normalized by real forkedFrom lineage, not array position',external_models:false,production_access:false,network:false,cases};
 const file='tests/fixtures/rp-3h-v021/claude-rebind-oracle.json';
 if(process.argv.includes('--write'))await writeFile(file,JSON.stringify(out,null,2)+'\n');else assert.deepEqual(out,JSON.parse(await readFile(file,'utf8')));
 console.log(JSON.stringify({passed:true,cases:cases.length,forks:cases.length*2,external_models:false,network:false}));
}finally{await rm(temp,{recursive:true,force:true});}
