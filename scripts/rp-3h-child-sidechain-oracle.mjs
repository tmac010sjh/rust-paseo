#!/usr/bin/env node
// PRD §64: actual released pure task source + sidechain tracker; child track only.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude';
const {ClaudeTaskProtocolSource}=await import(pathToFileURL(`${base}/subagents/live-source.js`));
const {foldSubagentObservations}=await import(pathToFileURL(`${base}/subagents/observation.js`));
const {ClaudeSidechainTracker}=await import(pathToFileURL(`${base}/sidechain-tracker.js`));
const start=(patch={})=>({type:'system',subtype:'task_started',task_id:'task',tool_use_id:'child',task_type:'local_agent',subagent_type:'Explore',...patch});
const done=status=>({type:'system',subtype:'task_notification',task_id:'task',status});
const assistant=(content,patch={})=>({type:'assistant',parent_tool_use_id:'child',message:{id:'child-message',content},...patch});
const user=content=>({type:'user',parent_tool_use_id:'child',message:{content}});
const tool=(id='read',name='Read',input={file_path:'/offline-fixture'})=>({type:'tool_use',id,name,input});
const result=(id='read',patch={})=>({type:'tool_result',tool_use_id:id,content:'offline output',...patch});
const stream=(block,patch={})=>({type:'stream_event',parent_tool_use_id:'child',event:{type:'content_block_start',index:0,content_block:block},...patch});
const root=content=>assistant(content,{parent_tool_use_id:null,message:{id:'root-message',content}});
const cases=[];
for(const [name,frames]of [
 ['legacy-long-summary',[root([tool('child','Task',{name:'x'.repeat(161),description:'line\n'.repeat(50)})]),assistant([{type:'text',text:'bounded summary'}])]],
 ['child-message-identity-optional',[start(),assistant([{type:'text',text:'no id'},{type:'thinking',thinking:'no id thought'}],{message:{content:[{type:'text',text:'no id'},{type:'thinking',thinking:'no id thought'}]}})]],
 ['tool-heartbeat-is-not-a-child',[{type:'tool_progress',parent_tool_use_id:'main-tool',tool_name:'Bash',heartbeat:true}]],
 ['filtered-reannouncement-cannot-add-an-alias',[start(),start({tool_use_id:'filtered',skip_transcript:true}),assistant([{type:'text',text:'ignored'}],{parent_tool_use_id:'filtered'}),assistant([{type:'text',text:'retained'}])]],
 ['null-result-still-completes',[start(),assistant([tool('empty','offline-null',{})]),user([result('empty',{content:null})]),assistant([tool('empty','offline-null',{})])]],
 ['text-reasoning',[start(),assistant([{type:'text',text:'  child text  '},{type:'thinking',thinking:' child thought '}])]],
 ['text-delta-is-not-duplicated',[start(),{type:'stream_event',parent_tool_use_id:'child',event:{type:'content_block_delta',index:0,delta:{type:'text_delta',text:'partial'}}},assistant([{type:'text',text:'partial final'}])]],
 ['running-input-completion-dedup',[start(),stream(tool('read','Read',{})),stream(tool('read','Read',{})),assistant([tool()]),assistant([tool()]),user([result()]),user([result()]),assistant([tool()])]],
 ['failure-and-out-of-order-results',[start(),user([result('unknown')]),user([result('named',{tool_name:'Read'})]),assistant([tool('failed','Bash',{command:'exit 1'})]),user([result('failed',{is_error:true,content:'offline failure'})])]],
 ['unknown-and-filtered-parent',[start(),assistant([{type:'text',text:'filtered'}],{parent_tool_use_id:'undeclared'}),start({task_id:'shell',tool_use_id:'shell',task_type:'local_bash'}),assistant([tool()],{parent_tool_use_id:'shell'})]],
 ['filtered-announcement-disables-legacy',[start({task_type:'local_bash'}),assistant([{type:'text',text:'not a child'}])]],
 ['skip-transcript-disables-legacy',[start({skip_transcript:true}),assistant([{type:'text',text:'not a child'}])]],
 ['legacy-child',[assistant([{type:'text',text:'legacy child'}]),assistant([{type:'thinking',thinking:'legacy thought'}])]],
 ['canonical-alias',[start(),done('completed'),start({tool_use_id:'alias',subagent_type:'Plan'}),assistant([{type:'text',text:'via alias'}],{parent_tool_use_id:'alias'}),assistant([{type:'text',text:'via original'}])]],
 ['nested-task-owner',[start(),assistant([tool('nested','Task',{name:'Named nested',subagent_type:'Plan',description:'nested fixture'})]),start({task_id:'nested-task',tool_use_id:'nested',subagent_type:'Plan'}),assistant([{type:'text',text:'nested output'}],{parent_tool_use_id:'nested'}),done('completed')]],
 ['explicit-task-name',[root([tool('child','Task',{name:' Named child ',subagent_type:'Explore',description:'named fixture'})]),start(),assistant([{type:'text',text:'named output'}])]],
 ['handback',[start(),assistant([tool('handback','SubagentHandback',{message:' final report '})]),user([result('handback')]),done('completed')]],
 ['blank-handback-and-whitespace',[start(),assistant([{type:'text',text:'\uFEFF '},{type:'thinking',thinking:'\u0085'},tool('handback','SubagentHandback',{message:'  '})]),user([result('handback')])]],
 ['workflow-child',[start({task_type:'local_workflow',description:'workflow summary',prompt:'private program'}),assistant([{type:'text',text:'workflow result'}])]],
 ['progress-and-fallback-call-ids',[start(),{type:'tool_progress',parent_tool_use_id:'child',tool_name:'Bash'},assistant([{type:'tool_use',name:'Read',input:{file_path:'offline'}}]),user([result('progress:Bash',{content:'done'})])]],
 ['mcp-unknown-detail',[start(),assistant([tool('mcp','mcp__offline__lookup',{q:'offline'})]),user([result('mcp')])]],
 ['unknown-tool-preserves-data',[start(),assistant([tool('custom','offline-custom',{a:[1,'x']})]),user([result('custom',{content:{answer:42}})])]],
 ['shell-input-and-output',[start(),assistant([tool('shell','Bash',{cmd:[' echo ','offline'],directory:'/offline'})]),user([result('shell',{content:{output:'offline\n',exit_code:0}})])]],
 ['write-input-and-completion',[start(),assistant([tool('write-1','Write',{file_path:'/offline/new.txt',content:'hello\n'})]),user([result('write-1',{content:'File created successfully'})])]],
 ['read-gutter',[start(),assistant([tool('read','Read',{path:' /offline ',limit:2})]),user([result('read',{content:'  7\tfirst\r\n  8\tsecond'})])]],
 ['read-offset-and-result-shapes',[start(),assistant([tool('read','read_file',{filePath:'/offline',offset:3,limit:2})]),user([result('read',{content:[{type:'text',text:'first'},{type:'text',text:'second'}]})])]],
 ['read-nonsequential-gutter',[start(),assistant([tool()]),user([result('read',{content:'  1\tfirst\n  3\tthird'})])]],
 ['malformed-blocks',[start(),assistant([null,1,{}, {type:'text',text:1},{type:'thinking',thinking:null},{type:'tool_use',name:1}]),user([{type:'tool_result',tool_use_id:'  '},null])]],
 ['tool-kinds-and-fallbacks',[start(),assistant([{...tool('mcp2','mcp__offline__query',{}),type:'mcp_tool_use'},{...tool('server','offline_server',[]),type:'server_tool_use'}]),stream({...tool(undefined,'offline-stream',{}),id:undefined}),user([result('mcp2'),result('server')])]],
 ['terminal-clears-tool-dedup',[start(),assistant([tool()]),done('completed'),start({tool_use_id:'alias'}),assistant([tool()],{parent_tool_use_id:'alias'}),user([result()])]],
 ['legacy-input-summary',[root([tool('child','Task',{name:' Named  child ',subagent_type:'  Explore\nfiles ',description:'  Local\tfixture '})]),assistant([{type:'text',text:'legacy'}]),assistant([{type:'text',text:'next'}])]],
 ['whitespace-tool-and-parent',[start({tool_use_id:'\uFEFFchild '}),assistant([tool(' read ',' Read ',{})],{parent_tool_use_id:' child '}),assistant([tool(' read ',' Read ',{})]),user([result(' read ')])]],
 ...['Edit','MultiEdit','multi_edit','edit','apply_patch','apply_diff','str_replace_editor'].map(name=>[
  `edit-alias-${name}`,[start(),assistant([tool('edit',name,{file_path:'/offline/edit.txt',old_string:'old\n',new_string:'new\n'})]),user([result('edit',{content:{diff:'@@ fixture'}})]),assistant([tool('edit',name,{file_path:'/offline/edit.txt',new_string:'ignored after completion'})])]
 ]),
 ...[
  ['edit-streamed-arguments',{}, {path:' /offline/edit ',old_str:'before',new_str:'after'}, {patch:'@@ result'}, true],
  ['edit-input-priority',{path:' /offline/input ',oldContent:'before',newContent:'from input',diff:'@@ input'},null,{path:'/offline/output',new_content:'from output',patch:'@@ output'}],
  ['edit-output-files',{filePath:'/offline/input'},null,{files:[{file_path:'/offline/first',unified_diff:'@@ first'},{path:'/offline/second',patch:'@@ second'}]}],
  ['edit-output-only',{},null,{path:' /offline/output ',newContent:'from output',unifiedDiff:'@@ output'}],
  ['edit-output-field-aliases',{file_path:'/offline/edit',old_content:'old',new_content:'new'},null,{content:'result',unified_diff:'@@ output'}],
  ['edit-output-new-string-is-ignored',{path:'/offline/edit'},null,{new_string:'not output content',new_str:'also ignored'}],
  ['edit-empty-strings',{path:'/offline/edit',old_string:'',old_str:'fallback old',new_string:'',new_str:'fallback new',patch:'',diff:'@@ fallback'},null,{}],
  ['edit-whitespace-is-content',{path:'/offline/edit',old_string:' ',new_string:'\uFEFF',patch:' '},null,{}],
  ['edit-blank-input-path-does-not-use-output',{path:'\uFEFF '},null,{path:'/offline/output',content:'output'}],
  ['edit-string-output-is-unknown',{path:'/offline/edit',old_string:'old',new_string:'new'},null,'File edited successfully'],
  ['edit-malformed-input',{path:'/offline/edit',old_string:1},null,{diff:'@@ result'}],
  ['edit-malformed-output',{path:'/offline/edit',new_string:'new'},null,{diff:1}],
  ['edit-files-branch-ignores-other-bad-text',{path:'/offline/edit'},null,{files:[{path:'/offline/first',diff:'@@ first'}],old_string:1}],
  ['edit-bad-files-falls-through-to-generic',{path:'/offline/edit'},null,{files:[{path:'/offline/first',diff:1}],new_content:'valid generic content'}],
  ['edit-no-path-multi-edits-remains-loading',{edits:[{path:'/offline/edit',old_string:'old',new_string:'new'}]},null,{files:[{path:'/offline/edit',diff:'@@ result'}]}],
  ['edit-failed-result',{path:'/offline/edit',old_string:'old',new_string:'new'},null,{patch:'@@ failed'},false,true],
  ['edit-diff-truncation',{path:'/offline/edit',patch:'x'.repeat(12002)},null,{diff:'ignored output'}],
  ['edit-diff-utf16-truncation',{path:'/offline/edit',diff:'x'.repeat(11998)+'😀'+'tail'},null,{}],
 ].map(([name,input,full,output,streamed=false,is_error=false])=>[name,[start(),streamed?stream(tool('edit','Edit',input)):assistant([tool('edit','Edit',input)]),...(streamed?[stream(tool('edit','Edit',input)),assistant([tool('edit','Edit',full)])]:[]),user([result('edit',{content:output,is_error})])]]),
 ['edit-result-name-without-running-call',[start(),user([result('edit',{tool_name:'Edit',content:{filePath:'/offline/output',content:'output',patch:'@@ output'}})])]],
]){
 const inputs=new Map(),getToolInput=id=>inputs.get(id)??null;
 const source=new ClaudeTaskProtocolSource({getToolInput});
 const tracker=new ClaudeSidechainTracker({getToolInput,isDescriptorOwnedElsewhere:()=>source.isActive,needsSyntheticParentToolCard:id=>source.needsSyntheticParentToolCard(id)});
 const steps=[];
 for(const frame of frames){
  const parent=!(frame.type==='tool_progress'&&frame.heartbeat===true)&&typeof frame.parent_tool_use_id==='string'&&frame.parent_tool_use_id.length>0?frame.parent_tool_use_id:undefined;
  let events=[];
  if(parent){
   const canonical=source.resolveSubagentId(parent);
   if(!(source.announcesTasks&&!canonical)){
    events=[...foldSubagentObservations(source.observeSidechainFrame(frame,canonical??parent)).map(event=>({type:'provider_subagent',provider:'claude',event})),...tracker.handleMessage(frame,canonical??parent)];
   }
  }else{
   const observations=source.observe(frame);
   events=foldSubagentObservations(observations).map(event=>({type:'provider_subagent',provider:'claude',event}));
   for(const o of observations)if(o.kind==='status'&&o.status!=='running')tracker.delete(o.id);
  }
  // Match the Agent's tool input cache for subsequent task_started/context lookup.
  if(!parent&&frame.type==='assistant'&&Array.isArray(frame.message?.content)){
   for(const b of frame.message.content)if(b?.type==='tool_use'&&typeof b.id==='string'&&typeof b.name==='string')inputs.set(b.id,b.input??null);
  }
  steps.push({frame,events:events.filter(e=>e.type==='provider_subagent').map(e=>e.event),excludedParentEvents:events.filter(e=>e.type!=='provider_subagent').length});
 }
 cases.push({name,steps});
}
const named=name=>cases.find(c=>c.name===name);
assert(named('filtered-announcement-disables-legacy').steps.every(s=>s.events.length===0));
assert(named('canonical-alias').steps.flatMap(s=>s.events).every(e=>e.id==='child'));
assert.equal(named('nested-task-owner').steps[2].events[0].parentSubagentId,'child');
assert.equal(named('explicit-task-name').steps[1].events[0].title,'Named child');
assert.equal(named('read-gutter').steps[2].events[0].item.detail.content,'first\nsecond');
for(const [index,status] of [[1,'running'],[2,'completed']]){
 assert.deepEqual(named('write-input-and-completion').steps[index].events[0].item,{type:'tool_call',callId:'write-1',name:'Write',detail:{type:'write',filePath:'/offline/new.txt',content:'hello\n'},status,error:null});
}
for(const name of ['Edit','MultiEdit','multi_edit','edit','apply_patch','apply_diff','str_replace_editor']){
 const steps=named(`edit-alias-${name}`).steps;
 assert.deepEqual(steps[1].events[0].item.detail,{type:'edit',filePath:'/offline/edit.txt',oldString:'old\n',newString:'new\n'});
 assert.deepEqual(steps[2].events[0].item.detail,{type:'edit',filePath:'/offline/edit.txt',oldString:'old\n',newString:'new\n',unifiedDiff:'@@ fixture'});
 assert.equal(steps[3].events.length,0);
}
assert.equal(named('edit-string-output-is-unknown').steps[2].events[0].item.detail.type,'unknown');
assert.equal(named('edit-diff-truncation').steps[1].events[0].item.detail.unifiedDiff,'x'.repeat(12000)+'\n...[truncated 2 chars]');
assert.equal(named('edit-diff-utf16-truncation').steps[1].events[0].item.detail.unifiedDiff,'x'.repeat(11998)+'😀\n...[truncated 4 chars]');
const report={reference:'@getpaseo/server@0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §§64–65',scope:'Child events from actual released pure task+sidechain composition; parent Task cards counted but excluded. Edit aliases/schema/UTF-16 truncation and prior Read/Write/Shell vectors. No full AgentSession, complete specialized tool details, presentation, restore or background lifecycle claim.',cases,network:false,external_models:false,production_access:false};
const file=new URL('../tests/fixtures/rp-3h-v021/child-sidechain-oracle.json',import.meta.url),text=JSON.stringify(report)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,steps:cases.reduce((n,c)=>n+c.steps.length,0),network:false,external_models:false,production_access:false}));
