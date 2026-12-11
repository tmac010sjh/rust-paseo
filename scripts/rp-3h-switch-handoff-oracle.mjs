#!/usr/bin/env node
// Released pure handoff helper; fixture data only, no daemon/model/filesystem dependency.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/provider-switch/handoff-context.js';
const {buildProviderSwitchHandoff,prependHandoffAttachment,renderProviderPromptText}=await import(pathToFileURL(upstream));
const cases=[];
const row=item=>({item});
const input=rows=>({rows:rows.map(row),hasOlder:false,fromProvider:'claude',toProvider:'pi',agentTitle:'  Test conversation  ',cwd:' /offline/project '});
const add=(name,value)=>{
 const result=buildProviderSwitchHandoff(value);
 const prompt='target prompt';
 const blocks=prependHandoffAttachment(prompt,result.attachment);
 cases.push({name,input:value,result,renderedPrompt:renderProviderPromptText(blocks)});
};
add('empty',input([]));
add('excluded-only',input([{type:'reasoning',text:'private thought'},{type:'error',message:'error'},{type:'todo',items:[]},{type:'compaction',status:'completed'}]));
add('empty-with-older',{...input([]),hasOlder:true});
const history=[{type:'user_message',text:'  first prompt\nline two  '},{type:'assistant_message',text:'  first answer  '},{type:'assistant_message',text:'  '},
 {type:'provider_switch',fromProvider:'pi',toProvider:'claude'},{type:'user_message',text:'  '},{type:'assistant_message',text:'中文 😀 end'}];
add('labels-and-switches',input(history));
for(const size of [79,80,81,161])add(`tail-${size}`,input(Array.from({length:size},(_,i)=>({type:'user_message',text:`message ${i}`}))));
for(const budget of [0,1,100,220,260,320,500,1000])add(`budget-${budget}`,{...input([...history,{type:'assistant_message',text:'Recent message '.repeat(60)}]),budgetChars:budget});
add('long-title',{...input(history),agentTitle:' T'.repeat(1200),cwd:' /dir'.repeat(400)});
add('no-metadata',{...input(history),agentTitle:'  ',cwd:''});
const tool=(name,detail,extra={})=>({type:'tool_call',name,callId:'offline-call',status:'completed',detail,error:null,...extra});
const details=[['shell','Bash',{command:'echo  hello\n\tworld',cwd:'/offline',output:null,exitCode:0}],['read','read',{filePath:'/offline/file.rs'}],['edit','Edit',{filePath:'/offline/file.rs'}],['write','Write',{filePath:'/offline/new.rs'}],['search','Grep',{query:'fn main'}],['fetch','WebFetch',{url:'https://offline.invalid/path'}],['worktree_setup','worktree',{branchName:'compat'}],['sub_agent','Task',{subAgentType:'explore',description:'read code'}],['plain_text','custom_action',{label:'Summary label',text:'must not include ordinary tool body'}],['plan','plan',{}],['unknown','my_custom-tool',{input:{secret:'must not copy'},output:null}],['unknown','task',{input:{},output:null}],['unknown','thinking',{input:{},output:null}]];
for(const [kind,name,fields] of details)add(`tool-${kind}-${name}`,input([tool(name,{type:kind,...fields})]));
add('tool-summary-truncation',input([tool('Bash',{type:'shell',command:'long '.repeat(70),output:null})]));
add('external-tool-input-hidden',input([tool('mcp__db__query',{type:'unknown',input:{secret:'must not copy'},output:'large result'}, {mcp:{server:'db',tool:'query'}})]));
add('delivered-agent-message',input([tool('agent_message',{type:'plain_text',label:'from source',text:' full delivered body '})]));
add('agent-message-metadata',input([tool('agent_message',{type:'plain_text',label:'unused',text:'unused'},{agentMessage:{event:'message',sender:{id:'source-id',title:'Source title'},text:'received full body'}})]));
for(const name of ['create_agent','send_agent_prompt','get_agent_status','get_agent_activity','list_agents','cancel_agent','create_workspace','list_workspaces','capture_terminal','new_core_tool'])add(`paseo-${name}`,input([tool(`mcp__paseo__${name}`,{type:'unknown',input:{title:'title',prompt:'prompt',agentId:'target-id',query:'query',path:'/offline/project',terminalId:'terminal-id'},output:null},{mcp:{server:'paseo',tool:name}})]));
// Expand the frozen matrix across every core presentation entry. No tools execute.
const coreNames=['create_agent','send_agent_prompt','get_agent_status','get_agent_activity','list_agents','update_agent','set_agent_mode','cancel_agent','archive_agent','kill_agent','list_pending_permissions','respond_to_permission','create_workspace','list_hosts','list_workspaces','inspect_workspace','rename_workspace','update_workspace','archive_workspace','list_workspace_scripts','start_workspace_script','stop_workspace_script','create_terminal','list_terminals','capture_terminal','send_terminal_keys','kill_terminal','subscribe_change_request','unsubscribe_change_request','change_request_update'];
for(const name of coreNames)add(`core-${name}`,input([tool(`mcp__paseo__${name}`,{type:'unknown',input:{title:' title ',initialPrompt:'fallback',prompt:' prompt ',agentId:'target-id',query:' query ',modeId:'plan',name:' renamed ',path:'/offline/project/',workspaceId:'workspace-id',terminalId:'terminal-id',keys:['Enter','Escape'],scriptName:'test',url:'https://offline.invalid/change'},output:null})]));
for(const event of ['finished','errored','permission-required','closed'])add(`legacy-${event}`,input([tool('agent_message',{type:'plain_text',label:'unused',text:'unused'},{agentMessage:{event,sender:{id:'source-id'},text:'full lifecycle body'}})]));
for(const name of ['heartbeat','agent_finished','agent_errored','agent_needs_permission','agent_closed','agent_needs_approval','terminal','   ','CamelCase-Tool','paseo.create_agent','mcp__paseo_local__create_agent','paseo_create_agent','paseo__create_agent'])add(`name-${name}`,input([tool(name,{type:name.startsWith('agent_')||name==='heartbeat'?'plain_text':'unknown',label:'display label',text:'body',input:{title:'namespace title'}})]));
add('paseo-summary-surrogate',input([tool('paseo_create_agent',{type:'unknown',input:{title:'a'.repeat(118)+'😀'+'rest'.repeat(100)}})]));
add('paseo-summary-array',input([tool('paseo_send_terminal_keys',{type:'unknown',input:{keys:['x'.repeat(160),'Escape','Enter']}})]));
add('paseo-summary-first-present-not-first-renderable',input([tool('paseo_create_agent',{type:'unknown',input:{title:[false],initialPrompt:'should not fall through'}})]));
add('paseo-agent-id-whitespace',input([tool('paseo_get_agent_status',{type:'unknown',input:{agentId:'   '}})]));
add('unicode-whitespace',input([{type:'user_message',text:'\ufeff\u0085\u2003trim\u2029\ufeff'},tool('Bash',{type:'shell',command:'\ufeffa\u2003\u0085b\u2029c'})]));
for(const budget of [260,261,262,320,321,500])add(`unicode-budget-${budget}`,{...input([{type:'assistant_message',text:'😀中文'.repeat(120)}]),budgetChars:budget});
// JS can slice into a surrogate pair; freeze a safe-Unicode projection of such
// strings because serde_json/Rust deliberately cannot represent lone surrogates.
const safe=value=>typeof value==='string'?value.toWellFormed():Array.isArray(value)?value.map(safe):value&&typeof value==='object'?Object.fromEntries(Object.entries(value).map(([key,item])=>[key,safe(item)])):value;
const output={reference:'0.21.0',scope:'pure released handoff helper, projected core history only; lone JS surrogates normalized to U+FFFD',cases:safe(cases)};
const text=JSON.stringify(output,null,2)+'\n';
const file=new URL('../tests/fixtures/rp-3h-v021/switch-handoff-oracle.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,external_models:false,network:false}));
