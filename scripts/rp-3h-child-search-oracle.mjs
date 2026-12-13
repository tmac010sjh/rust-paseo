#!/usr/bin/env node
// Compat PRD §66: released pure task + sidechain composition, Search/Fetch cards only.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile,writeFile} from 'node:fs/promises';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude';
const {ClaudeTaskProtocolSource}=await import(pathToFileURL(`${base}/subagents/live-source.js`));
const {foldSubagentObservations}=await import(pathToFileURL(`${base}/subagents/observation.js`));
const {ClaudeSidechainTracker}=await import(pathToFileURL(`${base}/sidechain-tracker.js`));
const start={type:'system',subtype:'task_started',task_id:'task',tool_use_id:'child',task_type:'local_agent',subagent_type:'Explore'};
const tool=(name,input)=>({type:'tool_use',id:'call',name,input});
const assistant=block=>({type:'assistant',parent_tool_use_id:'child',message:{id:'child-message',content:[block]}});
const stream=block=>({type:'stream_event',parent_tool_use_id:'child',event:{type:'content_block_start',index:0,content_block:block}});
const result=(content,patch={})=>({type:'user',parent_tool_use_id:'child',message:{content:[{type:'tool_result',tool_use_id:'call',content,...patch}]}});
const grep={mode:'content',numFiles:2,filenames:['/offline/a','/offline/b'],content:'fixture matches',numLines:3,numMatches:4,appliedLimit:5,appliedOffset:0};
const glob={durationMs:1.5,numFiles:2,filenames:['/offline/a','/offline/b'],truncated:false};
const web={query:'output query',results:['annotation',{tool_use_id:'web-id',content:[{title:'Fixture',url:'https://offline.invalid/fixture',extra:'preserved'}]},''],durationSeconds:0.25};
const fetch={bytes:12,code:200,codeText:'OK',result:'offline fixture',durationMs:1.5,url:'https://offline.invalid/output'};
const definitions=[];
function add(name,toolName,input,output,options={}){
 const call=assistant(tool(toolName,input));
 const frames=[start,...(options.streamed?[stream(tool(toolName,{})),stream(tool(toolName,{}))]:[]),call,result(output,options.failed?{is_error:true}:{}),result(output),call];
 if(options.retry||name==='web-passthrough-truncated-selects-glob'||name==='web-passthrough-null-filenames-rejects')frames.push(result(web),result(web),call);
 definitions.push({name,toolName,frames});
}
for(const [name,output]of [['WebSearch',web],['web_search',web],['search',{ignored:'result'}],['Grep',grep],['grep',grep],['Glob',glob],['glob',glob]]){
 add(`alias-${name}`,name,{pattern:'fixture'},output,{streamed:true});
 add(`failed-${name}`,name,{q:'fixture'},output,{failed:true});
}
for(const name of ['WebFetch','web_fetch','WebFetchTool','web_fetch_tool','webfetch']){
 add(`alias-${name}`,name,{url:'https://offline.invalid/input',prompt:'summarize'},fetch,{streamed:true});
 add(`failed-${name}`,name,{url:'https://offline.invalid/input'},fetch,{failed:true});
}
for(const [name,toolName,input,output]of [
 ['search-query-priority','Grep',{query:'query',q:'q',pattern:'pattern'},grep],
 ['search-empty-query-does-not-fallback','Grep',{query:'',q:'fallback'},grep],
 ['search-invalid-query-uses-q','Grep',{query:3,q:'fallback',pattern:'later'},grep],
 ['search-invalid-q-uses-pattern','Glob',{q:3,pattern:'fallback'},glob],
 ['search-whitespace-is-query','WebSearch',{query:'\uFEFF '},web],
 ['search-no-query','Grep',{},grep],
 ['search-null-input','Grep',null,grep],
 ['search-string-input','Glob','fixture',glob],
 ['search-array-input','WebSearch',['fixture'],web],
 ['search-unchecked-output','search',{q:'fixture'},{filenames:['ignored'],results:['ignored']}],
 ['search-ignores-null-output','search',{query:'fixture'},null],
 ['grep-output-fallback','Grep',{pattern:'fixture'},{output:'raw fixture'}],
 ['grep-malformed-falls-back','grep',{q:'fixture'},{...grep,numFiles:-1,output:'fallback fixture'}],
 ['grep-empty-fallback-output','grep',{q:'fixture'},{output:''}],
 ['grep-passthrough-truncated-classifies-as-glob','Grep',{query:'fixture'},{...grep,truncated:true,durationMs:9}],
 ['grep-passthrough-extra-is-ignored','Grep',{query:'fixture'},{...grep,unknown:'not copied'}],
 ['grep-zero-empty-fields','Grep',{query:'fixture'},{numFiles:0,filenames:[],content:'',numMatches:0}],
 ['glob-passthrough-grep-fields-ignored','Glob',{query:'fixture'},{...glob,content:'ignored',numMatches:4,mode:'content'}],
 ['glob-zero-empty-fields','Glob',{query:'fixture'},{durationMs:0,numFiles:0,filenames:[],truncated:true}],
 ['web-empty-results','WebSearch',{query:'fixture'},{query:'output',results:[],durationSeconds:0}],
 ['web-output-query-not-used-as-input','WebSearch',null,web],
 ['web-hit-passthrough','web_search',{q:'fixture'},web],
 ['web-passthrough-filenames-selects-grep','WebSearch',{query:'fixture'},{...web,filenames:['/offline/a'],numFiles:1,mode:'count',numMatches:0}],
 ['web-passthrough-truncated-selects-glob','WebSearch',{query:'fixture'},{...web,truncated:false,numFiles:0,durationMs:0}],
 ['web-passthrough-null-filenames-rejects','WebSearch',{query:'fixture'},{...web,filenames:null}],
 ['web-passthrough-string-filenames','WebSearch',{query:'fixture'},{...web,filenames:'fixture-path',content:'matches',numFiles:1}],
 ['web-passthrough-filenames-numeric-zero','WebSearch',{query:'fixture'},{...web,filenames:0,numFiles:0}],
 ['web-passthrough-grep-truthy-fields','WebSearch',{query:'fixture'},{...web,filenames:[],content:42,mode:{custom:'mode'},numMatches:null}],
 ['web-passthrough-null-truncated','WebSearch',{query:'fixture'},{...web,filenames:[],truncated:null,numFiles:0,durationMs:0}],
 ['grep-safe-integer-boundary','Grep',{query:'fixture'},{...grep,numFiles:Number.MAX_SAFE_INTEGER,numMatches:Number.MAX_SAFE_INTEGER}],
 ['grep-unsafe-integer-rejected','Grep',{query:'fixture'},{...grep,numFiles:Number.MAX_SAFE_INTEGER+1}],
 ['fetch-negative-status-and-duration','WebFetch',{url:'fixture'},{...fetch,code:-1,durationMs:-0.5}],
 ['fetch-safe-integer-boundary','WebFetch',{url:'fixture'},{...fetch,bytes:Number.MAX_SAFE_INTEGER,code:-Number.MAX_SAFE_INTEGER}],
 ['fetch-unsafe-integer-rejected','WebFetch',{url:'fixture'},{...fetch,bytes:Number.MAX_SAFE_INTEGER+1}],
 ['fetch-output-url-fallback','WebFetch',null,fetch],
 ['fetch-empty-url-blocks-fallback','WebFetch',{url:'',prompt:'kept?'},fetch],
 ['fetch-whitespace-url-and-prompt','WebFetch',{url:'\uFEFF ',prompt:' '},fetch],
 ['fetch-empty-optional-fields','WebFetch',{url:'https://offline.invalid/input',prompt:''},{...fetch,code:0,codeText:'',result:'',durationMs:0,bytes:0}],
 ['fetch-invalid-prompt','WebFetch',{url:'https://offline.invalid/input',prompt:3},fetch],
 ['fetch-non-url-string','webfetch',{url:'not a URL'},fetch],
 ['fetch-unknown-input-fields','webfetch',{url:'https://offline.invalid/input',other:1},{...fetch,extra:'ignored'}],
 ['fetch-array-input','WebFetch',['https://offline.invalid/input'],fetch],
 ['fetch-result-string-is-unknown','WebFetch',{url:'https://offline.invalid/input'},'offline result'],
 ['fetch-empty-output-object','WebFetch',{url:'https://offline.invalid/input'},{}],
 ['fetch-null-input-and-output','WebFetch',null,null],
 ['grep-null-input-and-output','Grep',null,null],
 ['glob-null-input-and-output','Glob',null,null],
 ['web-null-input-and-output','WebSearch',null,null],
])add(name,toolName,input,output);
for(const [toolName,output,badFields]of [
 ['Grep',grep,{mode:'other',numFiles:-1,filenames:[1],content:null,numLines:1.5,numMatches:-1,appliedLimit:null,appliedOffset:-1}],
 ['Glob',glob,{durationMs:'1',numFiles:1.5,filenames:[1],truncated:0}],
 ['WebSearch',web,{query:1,results:[{tool_use_id:'x',content:[{title:1,url:'x'}]}],durationSeconds:null}],
 ['WebFetch',fetch,{bytes:-1,code:200.5,codeText:null,result:3,durationMs:'1',url:3}],
])for(const [field,value]of Object.entries(badFields))add(`bad-${toolName}-${field}`,toolName,toolName==='WebFetch'?{url:'https://offline.invalid/input'}:{query:'fixture'},{...output,[field]:value});
for(const [toolName,output]of [['Grep',grep],['Glob',glob],['WebSearch',web],['WebFetch',fetch]]){
 for(const field of Object.keys(output))add(`missing-${toolName}-${field}`,toolName,toolName==='WebFetch'?{url:'https://offline.invalid/input'}:{query:'fixture'},Object.fromEntries(Object.entries(output).filter(([key])=>key!==field)));
 for(const output of [null,'raw',[],42])add(`shape-${toolName}-${JSON.stringify(output)}`,toolName,toolName==='WebFetch'?{url:'https://offline.invalid/input'}:{query:'fixture'},output);
 definitions.push({name:`result-only-${toolName}`,toolName,frames:[start,result(output,{tool_name:toolName})]});
}
const lengthCases=[
 ['boolean-true',true,true],['boolean-false',false,false],['number',2,true],['negative',-1,false],
 ['null',null,false],['decimal-string',' 2 ',true],['zero-string','0',false],['negative-string','-1',false],
 ['hex-string','0x10',true],['octal-string','0O10',true],['binary-string','0B10',true],
 ['empty-string','',false],['whitespace-string','\uFEFF ',false],['non-js-space','\u00851',false],
 ['infinity-string','Infinity',true],['signed-infinity-string','+Infinity',true],['rust-inf-string','inf',false],
 ['scientific-string','.5e+1',true],['overflow-string','1e999',true],['underflow-string','1e-999',false],
 ['invalid-exponent','1e',false],['invalid-hex-sign','+0x10',false],['invalid-hex','0xG',false],
 ['array-number',[2],true],['array-string',['2'],true],['array-many',[1,2],false],
 ['array-null',[null],false],['nested-array',[['0x2']],true],['empty-array',[],false],
 ['object',{},false],['array-object',[{}],false],['object-valueOf',{valueOf:2},false],
 ['object-toString',{toString:null},null],['object-both',{toString:2,valueOf:2},null],
 ['array-bad-object',[{toString:null}],null],
];
for(const [label,length,positive]of lengthCases){
 add(`web-length-${label}`,'WebSearch',{query:'fixture'},{...web,filenames:{length,fixture:'preserved'}},{retry:positive===null});
}
const cases=[];
for(const {name,toolName,frames}of definitions){
 const source=new ClaudeTaskProtocolSource({getToolInput:()=>null});
 const tracker=new ClaudeSidechainTracker({getToolInput:()=>null,isDescriptorOwnedElsewhere:()=>source.isActive,needsSyntheticParentToolCard:id=>source.needsSyntheticParentToolCard(id)});
 const steps=[];
 for(const frame of frames){
  const parent=frame.parent_tool_use_id,canonical=parent&&source.resolveSubagentId(parent);
  try{
   const events=parent?[...foldSubagentObservations(source.observeSidechainFrame(frame,canonical??parent)).map(event=>({type:'provider_subagent',provider:'claude',event})),...tracker.handleMessage(frame,canonical??parent)]:foldSubagentObservations(source.observe(frame)).map(event=>({type:'provider_subagent',provider:'claude',event}));
   steps.push({frame,events:events.filter(e=>e.type==='provider_subagent').map(e=>e.event),excludedParentEvents:events.filter(e=>e.type!=='provider_subagent').length});
  }catch(error){
   assert.equal(error.name,'TypeError');
   steps.push({frame,events:[],rejected:true,errorType:error.name});
  }
 }
 cases.push({name,toolName,steps});
}
const named=name=>cases.find(c=>c.name===name);
const detail=name=>named(name).steps.find(s=>s.events.some(e=>e.item?.status==='completed')).events.find(e=>e.item?.status==='completed').item.detail;
assert.deepEqual(detail('alias-Grep'),{type:'search',query:'fixture',toolName:'grep',content:'fixture matches',filePaths:['/offline/a','/offline/b'],numFiles:2,numMatches:4,mode:'content'});
assert.deepEqual(detail('alias-WebFetch'),{type:'fetch',url:'https://offline.invalid/input',prompt:'summarize',result:'offline fixture',code:200,codeText:'OK',bytes:12,durationMs:1.5});
assert.equal(detail('search-empty-query-does-not-fallback').type,'unknown');
assert.equal(detail('search-invalid-query-uses-q').query,'fallback');
assert.equal(detail('grep-malformed-falls-back').content,'fallback fixture');
assert.equal(detail('fetch-empty-url-blocks-fallback').type,'unknown');
assert.equal(detail('grep-unsafe-integer-rejected').type,'unknown');
assert.equal(detail('fetch-unsafe-integer-rejected').type,'unknown');
assert.equal(detail('fetch-negative-status-and-duration').code,-1);
assert.equal(detail('fetch-output-url-fallback').url,'https://offline.invalid/output');
assert.deepEqual(detail('web-hit-passthrough').webResults,web.results[1].content);
for(const c of cases.filter(c=>c.name.startsWith('alias-'))){
 assert.equal(c.steps[1].events[0].item.status,'running');
 assert.equal(c.steps[2].events.length,0);
 assert.equal(c.steps.at(-1).events.length,0);
 assert.equal(c.steps.at(-2).events.length,0);
}
for(const [label,length,positive]of lengthCases){
 const c=named(`web-length-${label}`);
 if(positive===null){assert.equal(c.steps.filter(s=>s.rejected).length,2);assert.deepEqual(detail(c.name).webResults,web.results[1].content);}
 else assert.deepEqual(detail(c.name).filePaths,positive?{length,fixture:'preserved'}:undefined);
}
const rejected=cases.flatMap(c=>c.steps.filter(s=>s.rejected).map(()=>c.name));
assert.deepEqual(rejected,['web-passthrough-truncated-selects-glob','web-passthrough-truncated-selects-glob','web-passthrough-null-filenames-rejects','web-passthrough-null-filenames-rejects',...lengthCases.filter(c=>c[2]===null).flatMap(c=>[`web-length-${c[0]}`,`web-length-${c[0]}`])]);
const source_sha256=Object.fromEntries(await Promise.all(['tool-call-mapper.js','tool-call-detail-parser.js','sidechain-tracker.js','subagents/live-source.js','subagents/observation.js','../tool-call-detail-primitives.js'].map(async file=>[file,createHash('sha256').update(await readFile(`${base}/${file}`)).digest('hex')])));
const report={reference:'@getpaseo/server@0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §66',source_sha256,scope:'Search/Fetch child events from actual released pure task+sidechain composition. Parent events counted but excluded. No network tool execution, full AgentSession, presentation, restore, background or public rewind claim.',cases,network:false,external_models:false,production_access:false};
const file=resolve(process.cwd(),'tests/fixtures/rp-3h-v021/child-search-oracle.json'),text=JSON.stringify(report)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,steps:cases.reduce((n,c)=>n+c.steps.length,0),network:false,external_models:false,production_access:false}));
