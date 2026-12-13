#!/usr/bin/env node
// Released Claude replay conversion + manager, synthetic bounded files only.
import assert from 'node:assert/strict';
import {mkdtemp,readFile,writeFile,rm} from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import {pathToFileURL} from 'node:url';
const root='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent';
const {ClaudeAgentClient,convertClaudeHistoryEntry}=await import(pathToFileURL(`${root}/providers/claude/agent.js`));
const {withClaudeReplayHistory}=await import(pathToFileURL(`${root}/providers/claude/transcript-history.js`));
const {AgentManager}=await import(pathToFileURL(`${root}/agent-manager.js`));
export async function publishedPromptIds(file){
 return withClaudeReplayHistory(file,async history=>{
  const session={async *streamHistory(){
   for await(const entry of history.parentEntries){
    if(entry.isSidechain)continue;
    // Only user_message items are consumed by readProviderPromptIds; block
    // mapping can only produce assistant/tool items and stays a pure seam.
    for(const item of await convertClaudeHistoryEntry(entry,async()=>[]))yield {type:'timeline',item};
   }
  }};
  return AgentManager.prototype.readProviderPromptIds.call({},session);
 });
}
const source='00000000-0000-4000-8000-000000000100';
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
const row=(n,type='user',extra={})=>({type,uuid:id(n),parentUuid:n>1?id(n-1):null,sessionId:source,message:{role:type,content:'offline synthetic'},...extra});
const content=value=>({message:{role:'user',content:value}});
const inputs=[
 {name:'file-order-keeps-abandoned-branch',entries:[row(1),row(2,'assistant'),row(3),row(4),row(5,'user',{parentUuid:id(2)}),row(6,'assistant')]},
 {name:'adjacent-only-duplicates',entries:[row(1),row(1),row(2,'assistant'),row(1),row(3),row(1),row(1)]},
 {name:'summary-truthy',entries:[false,true,1,'yes',[],{},0,'',null].map((isCompactSummary,index)=>row(index+1,'user',{isCompactSummary}))},
 {name:'sidechain-truthy',entries:[false,true,1,'yes',[],{},0,'',null].map((isSidechain,index)=>row(index+1,'user',{isSidechain}))},
];
for(const field of ['isSynthetic','isMeta','noCommandRan','toolUseResult'])for(const value of [false,true,0,1,'','yes',null,[],{}]){
 for(const tool of [false,true])inputs.push({name:`${field}-${JSON.stringify(value)}-tool-${tool}`,entries:[row(1,'user',{[field]:value,...content(tool?[{type:'text',text:'kept mixed user text'},{type:'tool_result',tool_use_id:'synthetic',content:'offline'}]:'ordinary user text')})]});
}
const contents=[null,42,{},[],['text'],[null],true,'','   ','\ufeff','\u0085','ordinary text','[Request interrupted by user]','[Request interrupted by user for tool use]','[Request interrupted by user] suffix','[Request interrupted by user]extra]','No response requested.','<local-command-stdout>offline</local-command-stdout>','  <local-command-stdout>offline\noutput</local-command-stdout>  ','<command-message></command-message>','<command-message> </command-message><command-name>valid</command-name>','<command-message>echo</command-message><command-args>offline</command-args>','<command-message>missing close',
 [{type:'tool_result',tool_use_id:'offline',content:'not user text'}],
 [{type:'image',source:{type:'base64',data:'synthetic'}}],
 [{type:'text',text:'No response requested.'},{type:'text',text:'ordinary text'}],
 [{type:'text',text:'No response requested.'},{type:'text',text:'[Request interrupted by user]'}],
 [{type:'text',text:'',input:'fallback input'}],
 [{type:'text',text:'No response requested.',input:'ignored input'}],
 [{type:'unknown',input:'kept input'}],
 [{text:42,input:'kept fallback'}],
 '<task-notification><task-id>offline</task-id></task-notification>',
 '<TASK-NOTIFICATION>case sensitive marker</TASK-NOTIFICATION>',
 [{type:'text',text:'<task-notification>offline</task-notification>'}],
 [{text:'ordinary text',input:'<task-notification>offline</task-notification>'}],
 [{text:'<task-notification>offline</task-notification>'},null],
 [{text:'<task-notification>offline</task-notification>',input:42}],
];
contents.forEach((value,index)=>inputs.push({name:`content-${index}`,entries:[row(1,'user',content(value))]}));
for(const mode of [undefined,'prompt','task-notification','notification','',null])for(const value of ['steered prompt','','No response requested.','<task-notification>synthetic</task-notification>']){
 inputs.push({name:`steer-${mode}-${value}`,entries:[row(1),row(2,'attachment',{attachment:{type:'queued_command',...(mode===undefined?{}:{commandMode:mode}),source_uuid:'  steered-id  ',prompt:value}}),row(3,'assistant')]});
}
inputs.push({name:'steer-without-uuid-and-duplicate',entries:[row(1),{type:'attachment',sessionId:source,attachment:{type:'queued_command',commandMode:'prompt',source_uuid:id(1),prompt:'same ID'}},row(3)]});
inputs.push({name:'user-raw-id-keeps-whitespace',entries:[row(1,'user',{uuid:' whitespace-id '})]});
inputs.push({name:'metadata-no-prompt',entries:[row(1),{type:'atis-latch',sessionId:source,atis:'offline-valid'},{type:'custom-title',sessionId:source,customTitle:'offline'},{type:'api-request-blob',message:{content:'not a prompt'}}]});
const logger={child(){return this;},info(){},warn(){},error(){},debug(){},trace(){}};
if(process.argv[1]===new URL(import.meta.url).pathname){
 const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-history-'));const cases=[];
 try{
  const file=path.join(temp,`${source}.jsonl`);
  for(const input of inputs){
   const bytes=input.entries.map(e=>JSON.stringify(e)+'\n').join('');await writeFile(file,bytes,{mode:0o600});
   const ids=await publishedPromptIds(file);
   const client=new ClaudeAgentClient({logger,resolveVersion:async()=> '2.1.0'});
   const session=await client.createSession({provider:'claude',cwd:temp,providerOptions:{}});
   session.claudeSessionId=source;session.historySessionId=source;session.resolveHistoryPath=async()=>file;
   try{
    const actual=await AgentManager.prototype.readProviderPromptIds.call({},session);
    assert.deepEqual(actual,ids,input.name);
   }finally{await session.close();}
   assert.equal(await readFile(file,'utf8'),bytes);
   cases.push({input,ids,publishedSessionMatches:true,sourceUnchanged:true});
  }
  const out={reference:'@getpaseo/server@0.21.0 Claude streamHistory / convertClaudeHistoryEntry / AgentManager.readProviderPromptIds',scope:'complete raw main-file replay IDs, adjacent duplicate collapse only, no query/model',external_models:false,network:false,cases};
  const fixture='tests/fixtures/rp-3h-v021/claude-history-oracle.json';
  if(process.argv.includes('--write'))await writeFile(fixture,JSON.stringify(out,null,2)+'\n');else assert.deepEqual(out,JSON.parse(await readFile(fixture,'utf8')));
  console.log(JSON.stringify({passed:true,cases:cases.length,publishedSessionMatches:true}));
 }finally{await rm(temp,{recursive:true,force:true});}
}
