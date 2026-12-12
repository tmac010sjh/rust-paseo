#!/usr/bin/env node
// Real published Claude SDK transcript fork. Synthetic files, no query/model.
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,readFile,writeFile,readdir,rm} from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import {pathToFileURL} from 'node:url';
import {createRequire} from 'node:module';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude';
const {realClaudeRewindSdk}=await import(pathToFileURL(`${base}/rewind.js`));
const require=createRequire(`${base}/rewind.js`);
const {getSessionMessages}=await import(pathToFileURL(require.resolve('@anthropic-ai/claude-agent-sdk')));
const sessionId='00000000-0000-4000-8000-000000000100';
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
const entry=(n,type,parent,extra={})=>({type,uuid:id(n),parentUuid:parent===null?null:id(parent),sessionId,timestamp:'2026-01-01T00:00:00.000Z',isSidechain:false,...(type==='user'?{message:{role:'user',content:`synthetic ${n}`}}:type==='assistant'?{message:{role:'assistant',content:[{type:'text',text:`synthetic ${n}`}],id:`native-${n}`,model:'offline'}}:{}),...extra});
const linear=[entry(1,'user',null),entry(2,'assistant',1),entry(3,'user',2),entry(4,'assistant',3),entry(5,'user',4)];
const cases=[];
for(const target of [id(1),id(2),id(3),id(4),id(99),null])cases.push({name:`linear-${target??'all'}`,entries:linear,target});
cases.push({name:'progress-parent',entries:[entry(1,'user',null),entry(2,'progress',1,{data:{type:'synthetic'}}),entry(3,'assistant',2),entry(4,'user',3)],target:id(3)});
cases.push({name:'sidechain',entries:[...linear,entry(6,'assistant',3,{isSidechain:true,parentToolUseID:'tool'})],target:id(4)});
cases.push({name:'sidechain-target',entries:[...linear,entry(6,'assistant',3,{isSidechain:true,parentToolUseID:'tool'})],target:id(6)});
cases.push({name:'steer-attachment',entries:[...linear.slice(0,2),entry(6,'attachment',2,{attachment:{type:'queued_command',source_uuid:id(7),prompt:'offline'}}),entry(8,'assistant',6)],target:id(2)});
cases.push({name:'forked-branch',entries:[...linear,entry(6,'user',2),entry(7,'assistant',6)],target:id(7)});
cases.push({name:'unknown-and-malformed-lines',raw:'invalid json\n'+JSON.stringify({unknown:true})+'\n',entries:linear,target:id(4)});
cases.push({name:'empty',entries:[],target:id(1)});
cases.push({name:'progress-only',entries:[entry(1,'progress',null,{data:{type:'synthetic'}})],target:null});
cases.push({name:'logical-parent-and-flags',entries:[entry(1,'user',null,{teamName:'team',agentName:'name',sessionKind:'kind',slug:'slug',sentAsUuid:id(9),sourceToolAssistantUUID:id(2)}),entry(2,'assistant',1,{logicalParentUuid:id(1),requestSessionId:'earlier-request'}),entry(3,'user',2,{logicalParentUuid:id(99)})],target:id(3)});
cases.push({name:'nested-progress-and-missing-parent',entries:[entry(1,'user',99),entry(2,'progress',1),entry(3,'progress',2),entry(4,'assistant',3)],target:id(4)});
cases.push({name:'queued-source-remap',entries:[entry(1,'user',null),entry(2,'attachment',1,{attachment:{type:'queued_command',source_uuid:id(1),prompt:'offline'}}),entry(3,'assistant',2)],target:id(3)});
cases.push({name:'queued-source-external',entries:[entry(1,'user',null),entry(2,'attachment',1,{attachment:{type:'queued_command',source_uuid:id(99),prompt:'offline'}}),entry(3,'assistant',2)],target:id(3)});
cases.push({name:'deferred-announcements',entries:[entry(1,'user',null),entry(2,'attachment',1,{attachment:{type:'deferred_tools_record',nameOnlyAnnouncements:[id(1),id(99),42]}}),entry(3,'assistant',2)],target:id(3)});
cases.push({name:'refusal-and-request-session',entries:[entry(1,'user',null),entry(2,'assistant',1,{forkedFrom:{sessionId:'original-ancestor',messageUuid:'ancestor-message'}}),entry(3,'system',2,{subtype:'model_refusal_fallback'})],target:id(3)});
cases.push({name:'custom-title',entries:[...linear,{type:'custom-title',customTitle:'Synthetic title',sessionId}],target:id(4)});
cases.push({name:'ai-title',entries:[...linear,{type:'ai-title',aiTitle:'Synthetic AI title',sessionId}],target:id(4)});
for(const [name,values] of [
 ['last-valid',['synthetic-valid','new-value']],
 ['empty',['valid','']],
 ['invalid-only',['contains space']],
 ['invalid-after-valid',['valid','contains space',42]],
 ['ascii-boundaries',['!~']],
 ['non-ascii',['é']],
 ['control-characters',['valid','\u0000','\t','\n','\u007f']],
])cases.push({name:`atis-${name}`,entries:[...linear,...values.map(atis=>({type:'atis-latch',sessionId,atis})),{type:'atis-latch',sessionId:id(99),atis:'foreign'},{type:'atis-latch',atis:'missing-session'},{type:'custom-title',sessionId,customTitle:'Synthetic latch title'}],target:id(2)});
cases.push({name:'atis-before-and-after-target',entries:[{type:'atis-latch',sessionId,atis:'before'},...linear,{type:'atis-latch',sessionId,atis:'after'}],target:id(2)});
const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-fork-'));
const results=[];
try{
 for(const [index,input] of cases.entries()){
  const folder=path.join(temp,String(index));await mkdir(folder,{mode:0o700});
  const file=path.join(folder,`${sessionId}.jsonl`);
  const source=(input.raw??'')+input.entries.map(e=>JSON.stringify(e)+'\n').join('');await writeFile(file,source,{mode:0o600});
  let output;
  try{
   const result=await realClaudeRewindSdk.forkSession(sessionId,{transcriptPath:file,...(input.target?{upToMessageId:input.target}:{})});
   assert.notEqual(result.sessionId,sessionId);
   const fork=JSON.parse('['+(await readFile(path.join(folder,`${result.sessionId}.jsonl`),'utf8')).trim().split('\n').join(',')+']');
   const originals=new Map(fork.filter(e=>e.forkedFrom).map(e=>[e.uuid,e.forkedFrom.messageUuid]));
   const normalize=value=>{
    if(Array.isArray(value))return value.map(normalize);
    if(value&&typeof value==='object')return Object.fromEntries(Object.entries(value).map(([k,v])=>[k,normalize(v)]));
    if(value===result.sessionId)return '@fork-session';
    if(originals.has(value))return `@message:${originals.get(value)}`;
    if(typeof value==='string'&&fork.some(e=>!e.forkedFrom&&e.uuid===value))return '@metadata-uuid';
    if(typeof value==='string'&&/^\d{4}-\d\d-\d\dT/.test(value)&&value!=='2026-01-01T00:00:00.000Z')return '@fork-time';
    return value;
   };
   const served=await getSessionMessages(result.sessionId,{sessionStore:{load:async()=>fork}});
   output={kind:'forked',servedMessages:normalize(served),normalizedEntries:normalize(fork),rows:fork.filter(e=>e.forkedFrom).map(e=>({type:e.type,original:e.forkedFrom.messageUuid,parent:e.parentUuid?originals.get(e.parentUuid)??'unknown':null,isSidechain:e.isSidechain,forkedFromSource:e.forkedFrom.sessionId===sessionId,remappedUuid:e.uuid!==e.forkedFrom.messageUuid,sessionRebound:e.sessionId===result.sessionId,...(e.attachment?{attachment:normalize(e.attachment)}:{})})),metadata:fork.filter(e=>!e.forkedFrom).map(e=>e.type)};
  }catch(error){output={kind:'error',error:error.name};}
  assert.equal(await readFile(file,'utf8'),source);
  results.push({input,output,sourceUnchanged:true});
 }
 const out={reference:'@getpaseo/server@0.21.0 realClaudeRewindSdk and bundled @anthropic-ai/claude-agent-sdk',scope:'actual SDK fork of synthetic isolated transcript; normalized generated UUIDs and metadata only, no query/model',external_models:false,network:false,cases:results};
 const fixture=process.env.RP3H_CLAUDE_FORK_FIXTURE??'tests/fixtures/rp-3h-v021/claude-fork-oracle.json';
 if(process.argv.includes('--write'))await writeFile(fixture,JSON.stringify(out,null,2)+'\n');else assert.deepEqual(out,JSON.parse(await readFile(fixture,'utf8')));
 console.log(JSON.stringify({passed:true,cases:results.length,forked:results.filter(r=>r.output.kind==='forked').length,errors:results.filter(r=>r.output.kind==='error').length}));
}finally{await rm(temp,{recursive:true,force:true});}
