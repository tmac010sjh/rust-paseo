#!/usr/bin/env node
// Real published Claude SDK transcript fork. Synthetic files, no query/model.
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,readFile,writeFile,readdir,rm} from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import {pathToFileURL} from 'node:url';
import {createRequire} from 'node:module';
import {publishedPromptIds} from './rp-3h-claude-history-oracle.mjs';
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

// Whole-session metadata is read even when appended after the fork target.
const metadataCase=(name,metadata,extra={})=>cases.push({name:`metadata-${name}`,entries:[...linear,...metadata],target:id(2),...extra});
const meta=(type,extra={})=>({type,sessionId,...extra});
const flow=(records,extra={})=>meta('data-flow-records',{v:1,records,...extra});
const derived=(sessions,extra={})=>meta('derived-from',{v:1,sessions,...extra});
metadataCase('all-kinds',[
 meta('history-suppression',{cause:'synthetic',ts:'ignored'}),
 meta('content-replacement',{replacements:[{uuid:id(2),text:'synthetic replacement'},null,42,[],{}, {uuid:id(5),text:'after target'}]}),
 meta('atis-latch',{atis:'synthetic-valid'}),
 meta('tools-used',{tools:['Read','',42,'Read','Bash']}),
 flow([{tool_use_id:'call-one',tool_name:'Read',carried:true}]),
 derived([{type:'claude_code_session',id:id(900),via:'fork'}]),
 meta('relocated',{relocatedCwd:'/synthetic/project'}),
]);
metadataCase('suppression-foreign',[{type:'history-suppression',sessionId:id(99)}]);
metadataCase('tools-last-array',[meta('tools-used',{tools:['Read']}),meta('tools-used',{tools:['Bash','Read','',1,'Read']}),meta('tools-used',{tools:null})]);
metadataCase('tools-empty',[meta('tools-used',{tools:['Read']}),meta('tools-used',{tools:[]}),meta('tools-used',{tools:['foreign'],sessionId:id(99)})]);
metadataCase('tools-unfiltered-strings',[meta('tools-used',{tools:[' ','\u0000','é','🙂','Read']})]);
metadataCase('replacements-accumulate',[meta('content-replacement',{replacements:[{uuid:id(1),text:'first'},{}]}),meta('content-replacement',{replacements:[{uuid:id(1),text:'last'}]}),meta('content-replacement',{replacements:[{foreign:true}],sessionId:id(99)})]);
metadataCase('relocated-last-valid',[meta('relocated',{relocatedCwd:'/old'}),meta('relocated',{relocatedCwd:'/new'}),meta('relocated',{relocatedCwd:''}),meta('relocated',{relocatedCwd:'/foreign',sessionId:id(99)})]);
metadataCase('foreign-ignored',[meta('atis-latch',{atis:'foreign',sessionId:id(99)}),meta('tools-used',{tools:['foreign'],sessionId:id(99)}),flow([{event_id:'event'}],{sessionId:id(99)}),derived([{type:'claude_code_session',id:id(900),via:'fork'}],{sessionId:id(99)}),meta('relocated',{relocatedCwd:'/foreign',sessionId:id(99)})]);
metadataCase('subagent-flow-ignored',[flow([{event_id:'subagent'}],{agentId:'agent'}),meta('data-flow-incomplete',{agentId:'agent'}),flow([{event_id:'null-agent'}],{agentId:null})]);
metadataCase('flow-empty',[flow([],{snapshot:true})]);
metadataCase('flow-explicit-incomplete',[meta('data-flow-incomplete',{v:1})]);
for(const [name,value] of [['version',flow([{event_id:'ignored'}],{v:99})],['shape',flow(null)],['invalid',flow([null,42,[],{}, {tool_use_id:''}])]])metadataCase(`flow-${name}`,[value]);
const call={tool_name:'Read',tool_use_id:'call-one',carried:true,implicit:true};
metadataCase('flow-incremental',[flow([call,{response_id:'msg_one',listed:[]},{response_id:'msg_two',listed:[]}]),flow([{...call,tool_name:'Bash',carried:false,no_message:true},{event_id:'event',tool_name:'Read'},{response_id:'msg_three',listed:['msg_one']},{response_id:'msg_two',mark_sent_by:'native'}]),flow([{...call,tool_name:'ignored',carried:true},{event_id:'event',tool_name:'Read',no_message:true}])]);
metadataCase('flow-snapshot-reset',[flow([{event_id:'old'},{response_id:'msg_one'}]),flow([{event_id:'new'},{event_id:'new',no_message:true},{response_id:'msg_new'}],{snapshot:true})]);
metadataCase('flow-incomplete-sticky',[flow([null]),flow([{event_id:'new'}],{snapshot:true})]);
metadataCase('flow-response-only',[flow([{response_id:'msg_one',listed:['msg_invalid!'],mark_sent_by:'native'},{response_id:'msg_local_A1'},{response_id:'msg_staging_A2'}]),flow([{response_id:'msg_one',listed:['msg_one','msg_local_A1']},{response_id:'msg_three'}]),flow([{response_id:'msg_staging_A2',listed:['msg_three']}])]);
metadataCase('flow-response-invalid',[flow([{response_id:'invalid'}, {response_id:'msg_'}, {response_id:'msg_'+ 'a'.repeat(65)}, {response_id:null}, {response_id:'msg_ok',listed:[null,3,'msg_ok'],mark_sent_by:'bad\n'}])]);
metadataCase('flow-identities',[flow([{tool_use_id:'call',tool_name:'Read'},{tool_use_id:'call',tool_name:'Bash'}, {tool_use_id:'call',tool_name:'Read',inner_call_index:0},{tool_use_id:'call',tool_name:'Bash',inner_call_index:0},{event_id:'event',tool_name:'Read'},{event_id:'event',tool_name:'Bash'},{tool_use_id:'call',event_id:'event',tool_name:'Read',source:{type:'type',id:null},touched:{kind:'memory',id:'item',action:'read'}}],{snapshot:true})]);
const records=[
 {tool_use_id:'id'}, {event_id:'event'}, {event_id:'event',tool_name:'',arbitrary:'drop'},
 {tool_name:'Read',tool_use_id:'id',inner_call_index:0.0,no_message:true,implicit:true,carried:true,server:{type:'anthropic',id:'server',extra:'drop'},mcp_tool_name:'tool',source:{type:'native',id:null,extra:'drop'},touched:{kind:'artifact',id:null,action:'copy',to:'destination',extra:'drop'}},
 ...[-1,0.5,2147483648,null,'0',2147483647].map(inner_call_index=>({event_id:'event',inner_call_index})),
 ...[null,{}, {type:'anthropic',id:'ok'}, {type:'anthropic',id:''}, {type:'client_configured',transport:'stdio',plugin_id_hash:'hash'}, {type:'client_configured',transport:'http'}, {type:'client_configured',transport:'in_process'}, {type:'client_configured',transport:'bad'}, {type:'claude_ai_connector',id:'connector',directory_id:null}, {type:'claude_ai_connector',id:'mcp_011111111111111111111112',directory_id:'dir'}].map(server=>({event_id:'event',server})),
 ...[null,{}, {type:'native',id:null}, {type:'native',id:'ok'}, {type:'native',id:''}].map(source=>({event_id:'event',source})),
 ...[null,{}, {kind:'memory',id:'item',action:'read'}, {kind:'session',id:null,action:'write'}, {kind:'artifact',id:'item',action:'copy',to:'dest'}, {kind:'artifact',id:'item',action:'bad'}, {kind:'artifact',id:'item',action:'copy',to:null}].map(touched=>({event_id:'event',touched})),
 ...['','\u0000','\u007f','é','🙂'.repeat(128),'🙂'.repeat(129)].map(event_id=>({event_id})),
];
for(const [index,record] of records.entries())metadataCase(`sanitizer-${index}`,[flow([record])]);
const lineage={type:'claude_code_session',id:id(900),via:'fork',started:'native-start'};
metadataCase('lineage-only',[derived([lineage,lineage,{type:'unknown',id:null,via:'import'}])]);
metadataCase('lineage-replace',[derived([lineage]),derived([{type:'claude_code_session',id:id(901),via:'clear'}])]);
metadataCase('lineage-loss-accumulate',[derived([lineage]),derived([null,{type:'claude_code_session',id:id(901),via:'branch'}]),derived([{type:'claude_code_session',id:id(902),via:'fork'}],{v:99})]);
metadataCase('lineage-loss-then-replace',[derived([null]),derived([lineage])]);
metadataCase('lineage-ancestors-all-source',[flow([]),derived([lineage])],{entries:[...linear.slice(0,2),entry(3,'user',2,{forkedFrom:{sessionId:id(901),messageUuid:id(99)}}),entry(4,'assistant',3,{forkedFrom:{sessionId:id(902),messageUuid:id(99)}}),entry(5,'user',4,{isSidechain:true,forkedFrom:{sessionId:id(903),messageUuid:id(99)}}),flow([]),derived([lineage])]});
// Compaction is topology, not a raw file-prefix cut (compat PRD §49).
const compactCase=(name,entries,target)=>cases.push({name:`compact-${name}`,entries,target});
for(const mode of ['simple','segment','messages','micro']){
 const metadata=mode==='simple'?{trigger:'auto'}:mode==='segment'?{trigger:'auto',preservedSegment:{anchorUuid:id(3),headUuid:id(1),tailUuid:id(2)}}:{trigger:'auto',...(mode==='micro'?{durationMs:0}:{}),preservedMessages:{anchorUuid:id(3),uuids:[id(1),id(2)],allUuids:[id(1),id(2)]},runningTurnSends:[id(1)],postTokens:42};
 const entries=[...linear.slice(0,2),entry(3,'system',null,{subtype:'compact_boundary',logicalParentUuid:id(2),compactMetadata:metadata}),entry(4,'user',3,{isCompactSummary:true}),entry(5,'assistant',4),entry(6,'user',5),entry(7,'assistant',6)];
 for(const target of [id(2),id(3),id(4),id(5),id(6),id(7),null])compactCase(`${mode}-${target??'all'}`,entries,target);
 compactCase(`${mode}-boundary-trailing`,entries.slice(0,3),id(3));
 compactCase(`${mode}-branch`,[...entries,entry(8,'user',2),entry(9,'assistant',8)],id(9));
}
for(const suffix of [false,true])compactCase(`stale-${suffix}`, [...linear.slice(0,2),entry(6,'system',2,{subtype:'compact_boundary',compactMetadata:{trigger:'auto',preservedMessages:{anchorUuid:id(6),uuids:[id(1),id(2)]}}}),...linear.slice(2),...(suffix?[entry(7,'system',5,{subtype:'compact_boundary',logicalParentUuid:id(4),compactMetadata:{trigger:'auto'}})]:[])],suffix?id(7):id(5));
compactCase('flow-boundary-uncovered',[...linear.slice(0,2),flow([],{snapshot:true}),entry(3,'system',null,{subtype:'compact_boundary',logicalParentUuid:id(2),compactMetadata:{trigger:'auto'}}),entry(4,'user',3),entry(5,'assistant',4)],id(5));
compactCase('flow-boundary-covered',[...linear.slice(0,2),entry(3,'system',null,{subtype:'compact_boundary',logicalParentUuid:id(2),compactMetadata:{trigger:'auto'}}),entry(4,'user',3),entry(5,'assistant',4),flow([],{snapshot:true})],id(5));
const boundary=(n,parent,metadata={trigger:'auto'},extra={})=>entry(n,'system',parent,{subtype:'compact_boundary',compactMetadata:metadata,...extra});
for(const [name,durationMs,anchor] of [['zero-without-self-anchor',0,2],['string-zero','0',3],['boolean-zero',false,3],['nonzero',1,3],['null',null,3],['negative-zero',-0,3]]){
 compactCase(name,[...linear.slice(0,2),boundary(3,null,{durationMs,preservedMessages:{anchorUuid:id(anchor),uuids:[id(1),id(2)]}},{logicalParentUuid:id(2)})],id(3));
}
for(const mode of ['segment','messages','micro']){
 const preserved=mode==='segment'?{preservedSegment:{headUuid:id(1),anchorUuid:id(4),tailUuid:id(2)}}:{...(mode==='micro'?{durationMs:0}:{}),preservedMessages:{anchorUuid:id(4),uuids:[id(1),id(2)],allUuids:[id(1),id(2),id(99)]}};
 // The cut is the preserved anchor, not the boundary's own ID.
 compactCase(`cut-clears-${mode}`,[...linear.slice(0,2),boundary(3,null,{...preserved,postTokens:42,runningTurnSends:[id(2)]}),entry(4,'user',3)],id(4));
}
const stale=[...linear.slice(0,2),boundary(3,null),entry(4,'user',3,{isCompactSummary:true}),entry(5,'assistant',4),entry(6,'user',2),entry(7,'assistant',6)];
compactCase('stale-progress-descendants',[...stale.slice(0,5),entry(8,'progress',5),entry(9,'attachment',8,{attachment:{type:'synthetic'}}),...stale.slice(5)],id(7));
compactCase('stale-second-boundary',[...stale.slice(0,5),boundary(8,null),entry(9,'user',8),entry(10,'assistant',9),...stale.slice(5)],id(7));
compactCase('stale-before-first-live',[boundary(8,null),entry(9,'user',8),entry(10,'assistant',9),...linear],id(5));
compactCase('progress-preserved-reference',[entry(1,'user',null),entry(2,'progress',1),entry(3,'assistant',2),boundary(4,null,{preservedMessages:{anchorUuid:id(4),uuids:[id(1),id(2),id(3)],allUuids:[id(1),id(2),id(3)]},durationMs:0}),entry(5,'user',4)],id(5));
compactCase('messages-missing-reference',[...linear.slice(0,2),boundary(3,null,{preservedMessages:{anchorUuid:id(3),uuids:[id(1),id(99)]}}),entry(4,'user',3)],id(4));
compactCase('segment-missing-reference',[...linear.slice(0,2),boundary(3,null,{preservedSegment:{anchorUuid:id(3),headUuid:id(99),tailUuid:id(2)}}),entry(4,'user',3)],id(4));
// Sibling fragments of one native assistant response remain part of replay even
// when their raw parent chains differ. A stale boundary may own such a fragment.
for(const variant of ['assistant','tool-parent','tool-source','tool-id']){
 const assistant=entry(5,'assistant',4,{message:{role:'assistant',id:'shared-native',content:[{type:'tool_use',id:'synthetic-call',name:'Read',input:{}}]}});
 const selected=entry(7,'assistant',6,{message:{role:'assistant',id:'shared-native',content:[{type:'text',text:'synthetic selected'}]}});
 const result=entry(8,'user',variant==='tool-parent'?5:99,{...(variant==='tool-source'?{sourceToolAssistantUUID:id(5)}:{}),message:{role:'user',content:[{type:'tool_result',tool_use_id:'synthetic-call',content:'offline result'}]}});
 compactCase(`sibling-${variant}`,[...stale.slice(0,4),assistant,stale[5],selected,...(variant==='assistant'?[]:[result]),entry(9,'user',7)],id(9));
}
compactCase('cycle-parent-graph',[entry(1,'user',2),entry(2,'assistant',1),boundary(3,null),entry(4,'user',2)],id(4));
compactCase('cycle-preserved-graph',[...linear.slice(0,2),boundary(3,2,{preservedMessages:{anchorUuid:id(3),uuids:[id(1),id(2)]}}),entry(4,'user',2)],id(4));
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
   output={kind:'forked',providerPromptIds:normalize(await publishedPromptIds(path.join(folder,`${result.sessionId}.jsonl`))),servedMessages:normalize(served),normalizedEntries:normalize(fork),rows:fork.filter(e=>e.forkedFrom).map(e=>({type:e.type,original:e.forkedFrom.messageUuid,parent:e.parentUuid?originals.get(e.parentUuid)??'unknown':null,isSidechain:e.isSidechain,forkedFromSource:e.forkedFrom.sessionId===sessionId,remappedUuid:e.uuid!==e.forkedFrom.messageUuid,sessionRebound:e.sessionId===result.sessionId,...(e.attachment?{attachment:normalize(e.attachment)}:{})})),metadata:fork.filter(e=>!e.forkedFrom).map(e=>e.type)};
  }catch(error){output={kind:'error',error:error.name};}
  assert.equal(await readFile(file,'utf8'),source);
  results.push({input:JSON.parse(JSON.stringify(input)),output,sourceUnchanged:true});
 }
 const out={reference:'@getpaseo/server@0.21.0 realClaudeRewindSdk and bundled @anthropic-ai/claude-agent-sdk',scope:'actual SDK fork of synthetic isolated transcript; normalized generated UUIDs and metadata only, no query/model',external_models:false,network:false,cases:results};
 const fixture=process.env.RP3H_CLAUDE_FORK_FIXTURE??'tests/fixtures/rp-3h-v021/claude-fork-oracle.json';
 if(process.argv.includes('--write'))await writeFile(fixture,JSON.stringify(out,null,2)+'\n');else assert.deepEqual(out,JSON.parse(await readFile(fixture,'utf8')));
 console.log(JSON.stringify({passed:true,cases:results.length,forked:results.filter(r=>r.output.kind==='forked').length,errors:results.filter(r=>r.output.kind==='error').length}));
}finally{await rm(temp,{recursive:true,force:true});}
