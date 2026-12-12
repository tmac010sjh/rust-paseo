#!/usr/bin/env node
// Real Rust runtime + installed Claude CLI + synthetic loopback Anthropic SSE.
// Never inherits credentials. Request headers/bodies and native output stay in memory.
import {isDeepStrictEqual} from 'node:util';
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,writeFile,readFile,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {createServer} from 'node:http';
import {once} from 'node:events';
import {createHash} from 'node:crypto';
import {pathToFileURL} from 'node:url';
import {publishedPromptIds} from './rp-3h-claude-history-oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude';
const {realClaudeRewindSdk}=await import(pathToFileURL(`${upstream}/rewind.js`));
const {ClaudeAgentClient}=await import(pathToFileURL(`${upstream}/agent.js`));
const repeatRewind=process.argv.includes('--repeat-rewind');
const metadataCases=process.argv.includes('--metadata');
const compactionCases=process.argv.includes('--compaction');
assert(!(metadataCases&&compactionCases),'Choose a single native fixture matrix');
const logger={child(){return this;},info(){},warn(){},error(){},debug(){},trace(){}};
const target=path.resolve(process.env.CARGO_TARGET_DIR||'/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat');
const probe=path.join(target,'debug/examples/claude_rewind_probe');
const cli=process.env.RP3H_CLAUDE_BINARY??'/home/ubuntu/.local/bin/claude';
const sha256=async file=>createHash('sha256').update(await readFile(file)).digest('hex');
const source='00000000-0000-4000-8000-000000000100';
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
const token=n=>`RP3H_HISTORY_${n}_ONLY`;
const row=(n,type,parent,extra={})=>({type,uuid:id(n),parentUuid:parent===null?null:id(parent),sessionId:source,timestamp:'2026-01-01T00:00:00.000Z',isSidechain:false,...(type==='user'?{message:{role:'user',content:token(n)}}:type==='assistant'?{message:{role:'assistant',content:[{type:'text',text:token(n)}],id:`msg_synthetic_${n}`,model:'claude-sonnet-4-6',stop_reason:'end_turn',stop_sequence:null,type:'message',usage:{input_tokens:1,output_tokens:1}}}:{}),...extra});
const linear=[row(1,'user',null),row(2,'assistant',1),row(3,'user',2),row(4,'assistant',3),row(5,'user',4)];
const cases=[
 {name:'linear',entries:linear,target:id(5),retained:[1,2,3,4],excluded:[5]},
 {name:'unanswered',entries:[...linear.slice(0,3),row(4,'user',3)],target:id(4),retained:[1,2],excluded:[3,4]},
 {name:'progress',entries:[row(1,'user',null),row(2,'progress',1,{data:{type:'synthetic'}}),row(3,'assistant',2),row(4,'user',3)],target:id(4),retained:[1,3],excluded:[4]},
 {name:'steer',entries:[...linear.slice(0,2),row(6,'attachment',2,{attachment:{type:'queued_command',source_uuid:id(7),prompt:token(7)}}),row(8,'assistant',6)],target:id(7),retained:[1,2],excluded:[7,8]},
 {name:'branch',entries:[...linear,row(6,'user',2),row(7,'assistant',6),row(8,'user',7)],target:id(8),retained:[1,2,6,7],excluded:[3,4,5,8]},
 {name:'sidechain',entries:[...linear,row(6,'assistant',2,{isSidechain:true,parentToolUseID:'synthetic-tool'})],target:id(5),retained:[1,2,3,4],excluded:[5,6]},
 {name:'fresh',entries:linear,target:id(1),retained:[],excluded:[1,2,3,4,5]},
];
if(metadataCases){
 const meta=(type,extra={})=>({type,sessionId:source,...extra});
 cases.splice(0,cases.length,
  {name:'metadata-provenance',entries:[...linear,meta('tools-used',{tools:['Read','Read','Bash']}),meta('data-flow-records',{v:1,records:[{tool_use_id:'synthetic-call',tool_name:'Read',carried:true},{response_id:'msg_synthetic',listed:[]}],snapshot:true}),meta('derived-from',{v:1,sessions:[{type:'claude_code_session',id:id(900),via:'fork'}]})],target:id(5),retained:[1,2,3,4],excluded:[5]},
  {name:'metadata-suppressed',entries:[...linear,meta('history-suppression',{cause:'synthetic'}),meta('content-replacement',{replacements:[{uuid:id(2),text:'synthetic replacement'}]}),meta('relocated',{relocatedCwd:'@synthetic-home'}),meta('atis-latch',{atis:'synthetic-valid'})],target:id(5),retained:[1,2,3,4],excluded:[5]},
  {name:'metadata-incomplete',entries:[...linear,meta('data-flow-records',{v:1,records:[null,{event_id:'synthetic-event',tool_name:'Read'}]}),meta('derived-from',{v:1,sessions:[null,{type:'claude_code_session',id:id(901),via:'branch'}]}),meta('tools-used',{tools:[]})],target:id(5),retained:[1,2,3,4],excluded:[5]},
 );
}
if(compactionCases){
 const boundary=(metadata={trigger:'auto'})=>row(3,'system',null,{subtype:'compact_boundary',logicalParentUuid:id(2),compactMetadata:metadata});
 const compactCases=[];
 for(const mode of ['simple','segment','messages','micro']){
  const metadata=mode==='simple'?{trigger:'auto'}:mode==='segment'?{preservedSegment:{anchorUuid:id(3),headUuid:id(1),tailUuid:id(2)}}:{...(mode==='micro'?{durationMs:0}:{}),preservedMessages:{anchorUuid:id(3),uuids:[id(1),id(2)],allUuids:[id(1),id(2)]},postTokens:42,runningTurnSends:[id(1)]};
  compactCases.push({name:`compact-${mode}`,entries:[...linear.slice(0,2),boundary(metadata),row(4,'user',3,{isCompactSummary:true}),row(5,'assistant',4),row(6,'user',5)],target:id(6),retained:mode==='simple'?[4,5]:[1,2,4,5],excluded:mode==='simple'?[1,2,6]:[6]});
 }
 compactCases.push({name:'compact-stale-branch',entries:[...linear.slice(0,2),boundary(),row(4,'user',3,{isCompactSummary:true}),row(5,'assistant',4),row(6,'user',2),row(7,'assistant',6),row(8,'user',7)],target:id(8),retained:[1,2,6,7],excluded:[4,5,8]});
 for(const micro of [false,true])compactCases.push({name:`compact-trailing-${micro?'micro':'ordinary'}`,entries:[...linear.slice(0,2),boundary({...(micro?{durationMs:0}:{}),preservedMessages:{anchorUuid:id(3),uuids:[id(1),id(2)]}}),row(6,'attachment',3,{attachment:{type:'queued_command',commandMode:'prompt',source_uuid:id(7),prompt:token(7)}})],target:id(7),retained:[1,2],excluded:[7]});
 cases.splice(0,cases.length,...compactCases);
}
const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-query-'));
const children=new Set();
const requests=[];
let otherRequests=0,apiFailure=null;
const server=createServer(async(req,res)=>{
 try{
  let bytes=0;const chunks=[];
  for await(const chunk of req){bytes+=chunk.length;if(bytes>4*1024*1024)throw new Error('fake API input budget');chunks.push(chunk);}
  if(!req.url.startsWith('/v1/messages')){otherRequests++;res.writeHead(404);res.end('{}');return;}
  const body=JSON.parse(Buffer.concat(chunks).toString('utf8'));
  assert(Array.isArray(body.messages));
  requests.push(body);
  const activePrompt=JSON.stringify(body.messages).match(/RP3H_SYNTHETIC_TURN_\d+/g)?.at(-1);
  const reply=activePrompt?`RP3H_SYNTHETIC_REPLY_FOR_${activePrompt}`:'RP3H_SYNTHETIC_REPLY';
  const message={id:`msg_offline_${requests.length}`,type:'message',role:'assistant',model:'claude-sonnet-4-6',content:[{type:'text',text:reply}],stop_reason:'end_turn',stop_sequence:null,usage:{input_tokens:1,output_tokens:1}};
  if(!body.stream){res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify(message));return;}
  res.writeHead(200,{'content-type':'text/event-stream','cache-control':'no-cache','connection':'keep-alive'});
  const event=(type,value)=>res.write(`event: ${type}\ndata: ${JSON.stringify({type,...value})}\n\n`);
  event('message_start',{message:{...message,content:[],stop_reason:null,usage:{input_tokens:1,output_tokens:0}}});
  event('content_block_start',{index:0,content_block:{type:'text',text:''}});
  event('content_block_delta',{index:0,delta:{type:'text_delta',text:reply}});
  event('content_block_stop',{index:0});
  event('message_delta',{delta:{stop_reason:'end_turn',stop_sequence:null},usage:{output_tokens:1}});
  event('message_stop',{});res.end();
 }catch{apiFailure='local fake API failed';res.writeHead(400);res.end('{}');}
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const api=`http://127.0.0.1:${server.address().port}`;
const envFor=home=>({PATH:process.env.PATH,LANG:'C.UTF-8',HOME:home,XDG_CONFIG_HOME:path.join(home,'.config'),XDG_CACHE_HOME:path.join(home,'.cache'),CLAUDE_CONFIG_DIR:path.join(home,'.claude'),ANTHROPIC_BASE_URL:api,ANTHROPIC_API_KEY:'offline-synthetic-only',CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC:'1',DISABLE_TELEMETRY:'1',DISABLE_ERROR_REPORTING:'1',CLAUDE_CODE_DISABLE_AUTO_MEMORY:'1',DISABLE_AUTOUPDATER:'1',CLAUDE_CODE_REMOTE:'true',NO_PROXY:'127.0.0.1,localhost',no_proxy:'127.0.0.1,localhost'});
async function runProbe(dir,home,session,targetId,mode,prompt){
 const child=spawn(probe,[dir,home,session,targetId,mode,...(mode==='inspect'?[]:[cli,...(prompt?[prompt]:[])])],{cwd:home,env:envFor(home),stdio:['ignore','pipe','pipe'],detached:true});children.add(child);
 let text='',error='';child.stdout.on('data',b=>{text+=b;if(text.length>8192)child.kill();});child.stderr.on('data',b=>{if(error.length<4096)error+=b;});
 const timer=setTimeout(()=>{try{process.kill(-child.pid,'SIGKILL');}catch{}},45000);
 const [code]=await once(child,'exit');clearTimeout(timer);children.delete(child);
 assert.equal(code,0,`Rust native query probe failed (${mode}): ${error.replaceAll(home,'@home')}`);
 const prepared=JSON.parse(text);
 if(mode!=='inspect'){
  assert.equal(prepared.runtimeHistoryChecked,true,'typed actor history before/after native prompt');
  assert.match(prepared.submittedPromptId,/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  assert.equal(prepared.providerPromptIds.at(-1),prepared.submittedPromptId,'runtime UUID is the actual native prompt ID');
  const persisted=rows(await readFile(fileFor(dir,prepared.sessionId),'utf8'));
  assert(persisted.some(row=>row.type==='user'&&row.uuid===prepared.submittedPromptId&&JSON.stringify(row.message?.content).includes(prompt)),'submitted runtime UUID must persist in the real CLI transcript');
 }
 return prepared;
}
const rows=text=>text.trim().split('\n').filter(Boolean).map(line=>JSON.parse(line));
const fileFor=(dir,sessionId)=>path.join(dir,`${sessionId}.jsonl`);
function normalizeIds(ids,entries){
 const originals=new Map(entries.filter(row=>row.forkedFrom).map(row=>[row.uuid,row.forkedFrom.messageUuid]));
 return ids.map(id=>originals.get(id)??id);
}
function lastLatch(entries,sessionId){
 return entries.filter(row=>row.type==='atis-latch'&&row.sessionId===sessionId&&typeof row.atis==='string'&&/^[\x21-\x7e]*$/.test(row.atis)).at(-1)?.atis;
}
function metadataProjection(entries,sessionId){
 const kinds=new Set(['history-suppression','content-replacement','atis-latch','tools-used','data-flow-records','data-flow-incomplete','derived-from','relocated']);
 return entries.filter(row=>!row.forkedFrom&&kinds.has(row.type)).map(row=>{
  assert.equal(row.sessionId,sessionId,'metadata is rebound to the fork');
  const {sessionId:_,uuid:__,timestamp:___,ts:____,...stable}=row;return stable;
 });
}
async function oracleRewind(dir,home,sessionId,targetId){
 const file=fileFor(dir,sessionId);
 const client=new ClaudeAgentClient({logger,resolveVersion:async()=> '2.1.0'});
 const session=await client.createSession({provider:'claude',cwd:home,providerOptions:{}});
 session.claudeSessionId=sessionId;session.historySessionId=sessionId;session.resolveHistoryPath=async()=>file;
 let plan;try{await session.ensureHistoryReady();plan=await session.resolveConversationRewindTarget(targetId);}finally{await session.close();}
 if(plan.kind==='fresh-session')return {fresh:true,cut:{kind:'after',retainedMessageId:null},ids:[],latch:undefined,metadata:[]};
 const fork=await realClaudeRewindSdk.forkSession(sessionId,{transcriptPath:file,upToMessageId:plan.messageId});
 const forkFile=fileFor(dir,fork.sessionId);
 try{
  const entries=rows(await readFile(forkFile,'utf8'));
  return {fresh:false,cut:plan.cut,ids:normalizeIds(await publishedPromptIds(forkFile),entries),latch:lastLatch(entries,fork.sessionId),metadata:metadataProjection(entries,fork.sessionId)};
 }finally{await rm(forkFile);}
}
async function compareRecovery(dir,home,prepared,oracle){
 const file=fileFor(dir,prepared.sessionId);const entries=rows(await readFile(file,'utf8'));
 assert.deepEqual(prepared.providerPromptIds,await publishedPromptIds(file),'post-turn provider recovery IDs');
 const inspect=await runProbe(dir,home,prepared.sessionId,'unused','inspect');
 assert.deepEqual(inspect.providerPromptIds,prepared.providerPromptIds,'reopened bounded recovery IDs');
 if(oracle){
  assert.equal(prepared.fresh,oracle.fresh);assert.deepEqual(prepared.cut,oracle.cut);
  assert.deepEqual(normalizeIds(prepared.preparedPromptIds,entries),oracle.ids,'prepared fork recovery IDs vs official SDK');
  if(!prepared.fresh){
   const title=entries.findIndex(row=>row.type==='custom-title');assert(title>=0);
   // Native CLI appends to the prepared prefix. Compare all inherited metadata
   // in memory, including provenance and opaque latch, without logging values.
   assert(isDeepStrictEqual(metadataProjection(entries.slice(0,title),prepared.sessionId),oracle.metadata),'prepared metadata vs official SDK');
   // Compare in memory only; actual native latch values never enter evidence/errors.
   assert(entries.some(row=>row.type==='atis-latch'&&row.sessionId===prepared.sessionId&&row.atis===oracle.latch),'fork must inherit native latch');
  }
 }
 assert(lastLatch(entries,prepared.sessionId)!==undefined,'real turn must write a valid latch');
 return entries;
}
const results=[];
try{
 for(const input of cases){
  const home=path.join(temp,input.name);await mkdir(home,{mode:0o700});
  const dir=path.join(home,'.claude/projects',home.replace(/[^a-zA-Z0-9]/g,'-'));await mkdir(dir,{recursive:true,mode:0o700});
  const bytes=input.entries.map(e=>JSON.stringify({...e,cwd:home,...(e.relocatedCwd==='@synthetic-home'?{relocatedCwd:home}:{})})+'\n').join('');const sourceFile=path.join(dir,`${source}.jsonl`);await writeFile(sourceFile,bytes,{mode:0o600});
  const offset=requests.length;
  const firstPrompt=repeatRewind?'RP3H_SYNTHETIC_TURN_0':'RP3H_SYNTHETIC_NEXT_PROMPT';
  const secondPrompt=repeatRewind?'RP3H_SYNTHETIC_TURN_1':'RP3H_SYNTHETIC_NEXT_PROMPT';
  const initialOracle=repeatRewind?await oracleRewind(dir,home,source,input.target):null;
  let first;try{first=await runProbe(dir,home,source,input.target,'query',firstPrompt);}catch(error){throw new Error(`${input.name}: ${error.message}`);}
  assert.equal(apiFailure,null);assert.equal(first.completed,true);assert.equal(first.observedIdentity,true);
  const prompt=requests.slice(offset).find(r=>JSON.stringify(r.messages).includes(firstPrompt));
  assert(prompt,`${input.name}: no main prompt at local API`);
  const messages=JSON.stringify(prompt.messages);
  for(const n of input.retained)assert(messages.includes(token(n)),`${input.name}: missing retained ${n}`);
  for(const n of input.excluded)assert(!messages.includes(token(n)),`${input.name}: leaked retired ${n}`);
  const forkFile=path.join(dir,`${first.sessionId}.jsonl`);
  const persisted=await readFile(forkFile,'utf8');assert(persisted.includes(firstPrompt));assert(persisted.includes('RP3H_SYNTHETIC_REPLY'));
  if(repeatRewind){
   // A synthetic source can have no latch; compare IDs without requiring an
   // inherited latch in that case, then assert the actual first turn wrote one.
   const entries=await compareRecovery(dir,home,first,null);
   assert.equal(first.fresh,initialOracle.fresh);assert.deepEqual(first.cut,initialOracle.cut);
   assert.deepEqual(normalizeIds(first.preparedPromptIds,entries),initialOracle.ids);
   if(metadataCases||compactionCases){
    const title=entries.findIndex(row=>row.type==='custom-title');assert(title>=0);
    assert(isDeepStrictEqual(metadataProjection(entries.slice(0,title),first.sessionId),initialOracle.metadata),'initial metadata vs official SDK');
   }
  }
  const secondOffset=requests.length;
  const second=await runProbe(dir,home,first.sessionId,'unused','resume-query',secondPrompt);
  assert.equal(second.completed,true);assert.equal(second.sessionId,first.sessionId);
  const resumed=requests.slice(secondOffset).find(r=>JSON.stringify(r.messages).includes(secondPrompt));
  assert(resumed);assert(JSON.stringify(resumed.messages).includes('RP3H_SYNTHETIC_REPLY'),'restart must see previous reply');
  const rewinds=[];
  if(repeatRewind){
   let current=second;
   let entries=await compareRecovery(dir,home,current,null);
   const snapshots=new Map([[sourceFile,bytes]]);
   for(let turn=2;turn<=3;turn++){
    const previousPrompt=`RP3H_SYNTHETIC_TURN_${turn-1}`;
    const currentFile=fileFor(dir,current.sessionId);const priorBytes=await readFile(currentFile,'utf8');snapshots.set(currentFile,priorBytes);
    const target=entries.findLast(row=>row.type==='user'&&JSON.stringify(row.message?.content).includes(previousPrompt));
    assert(target?.uuid,'real completed native prompt UUID');
    const oracle=await oracleRewind(dir,home,current.sessionId,target.uuid);
    const turnOffset=requests.length;
    const next=await runProbe(dir,home,current.sessionId,target.uuid,'query',`RP3H_SYNTHETIC_TURN_${turn}`);
    assert(next.completed&&next.observedIdentity);assert.notEqual(next.sessionId,current.sessionId);
    entries=await compareRecovery(dir,home,next,oracle);
    const request=requests.slice(turnOffset).find(r=>JSON.stringify(r.messages).includes(`RP3H_SYNTHETIC_TURN_${turn}`));
    assert(request,'rewind turn must reach local API');const context=JSON.stringify(request.messages);
    assert(context.includes('RP3H_SYNTHETIC_TURN_0'),'retain the first completed native turn');
    for(let retired=1;retired<turn;retired++)assert(!context.includes(`RP3H_SYNTHETIC_TURN_${retired}`),'exclude every retired native suffix');
    for(const n of input.retained)assert(context.includes(token(n)),`${input.name}: preserve selected native branch`);
    for(const n of input.excluded)assert(!context.includes(token(n)),`${input.name}: excluded branch stays absent`);
    for(const [file,snapshot] of snapshots)assert((await readFile(file,'utf8'))===snapshot,'rewind must not mutate any source');
    rewinds.push({iteration:turn-1,fresh:next.fresh,cut:next.cut,providerRecoveryIds:next.providerPromptIds.length,officialSdkIdsMatch:true,...(metadataCases||compactionCases?{officialSdkMetadataMatch:true}:{}),sourceLatchInherited:true,observedIdentity:true,retainedFirstNativeTurn:true,retiredSuffixAbsent:true,allSourcesUnchanged:true});
    current=next;
   }
   if(input.name==='fresh'){
    const earliest=entries.find(row=>row.type==='user'&&JSON.stringify(row.message?.content).includes('RP3H_SYNTHETIC_TURN_0'));
    assert(earliest?.uuid);const oracle=await oracleRewind(dir,home,current.sessionId,earliest.uuid);
    const currentFile=fileFor(dir,current.sessionId);snapshots.set(currentFile,await readFile(currentFile,'utf8'));
    const freshOffset=requests.length;
    const empty=await runProbe(dir,home,current.sessionId,earliest.uuid,'query','RP3H_SYNTHETIC_TURN_4');
    assert(empty.fresh);await compareRecovery(dir,home,empty,oracle);
    const request=requests.slice(freshOffset).find(r=>JSON.stringify(r.messages).includes('RP3H_SYNTHETIC_TURN_4'));
    assert(request);assert(!JSON.stringify(request.messages).includes('RP3H_SYNTHETIC_TURN_0'));
    for(const [file,snapshot] of snapshots)assert((await readFile(file,'utf8'))===snapshot,'fresh rewind must not mutate any source');
    rewinds.push({iteration:3,fresh:true,cut:empty.cut,officialSdkIdsMatch:true,firstNativeTurnAbsent:true,allSourcesUnchanged:true});
    current=empty;
   }
   const restart=await runProbe(dir,home,current.sessionId,'unused','resume-query','RP3H_SYNTHETIC_RESTART');
   assert(restart.completed&&restart.observedIdentity);assert.equal(restart.sessionId,current.sessionId);
   await compareRecovery(dir,home,restart,null);
  }
  assert.equal(await readFile(sourceFile,'utf8'),bytes);
  results.push({case:input.name,fresh:first.fresh,cut:first.cut,retainedMessages:input.retained.length,excludedMessages:input.excluded.length,completed:true,observedIdentity:true,restartedSameIdentity:true,persistedContinuation:true,runtimeTypedHistoryMatches:true,submittedUuidPersisted:true,sourceUnchanged:true,generationRequests:requests.length-offset,...(repeatRewind?{rewinds,finalRestartIdsMatch:true}: {})});
 }
 const out={reference_prd:compactionCases?'docs/prd/rp-3h-latest-v021-compat.md §49':metadataCases?'docs/prd/rp-3h-latest-v021-compat.md §48':repeatRewind?'docs/prd/rp-3h-latest-v021-compat.md §47':'docs/prd/rp-3h-latest-v021-compat.md §46',revision:(await import('node:child_process')).execFileSync('git',['rev-parse','HEAD'],{encoding:'utf8'}).trim(),cliSha256:await sha256(cli),probeSha256:await sha256(probe),scope:repeatRewind?'Rust native actor typed complete history and submitted UUID, real Claude CLI: two consecutive rewinds after native turns, SDK cut/replay-ID differential, fresh reset and final restart, synthetic loopback SSE':'Rust ProviderRegistry/SessionHandle resumes prepared forks through real Claude CLI, synthetic loopback SSE, subsequent restart',external_models:false,production_access:false,temporary_home:true,passed:true,localGenerationRequests:requests.length,otherLocalRequests:otherRequests,cases:results,limitations:[...(repeatRewind?[compactionCases?'Selected compaction topology covered; fold, target aliases and Daemon rewind transaction are not covered':metadataCases?'Session-wide metadata covered; compaction/fold and Daemon rewind transaction are not covered':'Only atis-latch metadata is covered; compaction/data-flow and Daemon rewind transaction are not covered']:['Advanced transcript metadata and Daemon query rebind/rewind transaction are not covered']),'Synthetic local API only; no external model or performance measurement']};
 const evidence=process.env.RP3H_CLAUDE_QUERY_EVIDENCE??(compactionCases?'docs/validation/rp-3h-round33-native.json':metadataCases?'docs/validation/rp-3h-round31-native.json':repeatRewind?'docs/validation/rp-3h-round30-chain.json':'docs/validation/rp-3h-round29-query.json');
 if(process.argv.includes('--write'))await writeFile(evidence,JSON.stringify(out,null,2)+'\n');
 console.log(JSON.stringify(out));
}finally{
 for(const child of children){try{process.kill(-child.pid,'SIGKILL');}catch{}}
 server.closeAllConnections();await new Promise(resolve=>server.close(resolve));await rm(temp,{recursive:true,force:true});
}
