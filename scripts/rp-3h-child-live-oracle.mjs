#!/usr/bin/env node
// Native Claude task lifecycle and progress subtitles from the released pure live source.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const base='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/providers/claude/subagents';
const {ClaudeTaskProtocolSource}=await import(pathToFileURL(`${base}/live-source.js`));
const {foldSubagentObservations}=await import(pathToFileURL(`${base}/observation.js`));
const start=(patch={})=>({type:'system',subtype:'task_started',task_id:'native-task',tool_use_id:'spawn',task_type:'local_agent',subagent_type:' Explore ',description:' offline task ',prompt:' read local files ',...patch});
const updated=status=>({type:'system',subtype:'task_updated',task_id:'native-task',patch:{status}});
const notification=status=>({type:'system',subtype:'task_notification',task_id:'native-task',status});
const progress=(total_tokens,task_id='native-task')=>({type:'system',subtype:'task_progress',task_id,usage:{total_tokens}});
const cases=[];
for(const [name,frames] of [
 ['lifecycle',[start(),updated('paused'),notification('completed'),notification('completed'),start({tool_use_id:'alias',prompt:' next '}),notification('killed')]],
 ['statuses',[start(),...['pending','running','paused','failed','invalid','stopped','completed','running'].map(updated)]],
 ['legacy-task-type',[start({task_type:undefined}),notification('failed')]],
 ['missing-type',[start({task_type:undefined,subagent_type:undefined}),notification('completed')]],
 ['background-shell',[start({task_type:'local_bash'}),updated('running'),notification('completed')]],
 ['housekeeping',[start({skip_transcript:true}),notification('failed')]],
 ['missing-tool',[start({tool_use_id:''}),notification('completed')]],
 ['unknown-task',[notification('completed'),updated('running')]],
 ['descriptionless',[start({description:undefined,prompt:undefined,subagent_type:'general-purpose'}),notification('completed')]],
 ['blank-title',[start({subagent_type:' ',description:' ',prompt:' '})]],
 ['workflows',[start({task_type:'local_workflow',subagent_type:undefined,prompt:'private-source',description:' workflow summary '}),notification('completed')]],
 ['two-tasks',[start(),start({task_id:'second',tool_use_id:'second',subagent_type:'Plan'}),notification('failed'),{...notification('completed'),task_id:'second'}]],
 ['ecmascript-whitespace',[start({tool_use_id:'\uFEFFspawn\uFEFF',subagent_type:'\uFEFF Explore \uFEFF',description:'\u0085offline\u0085',prompt:'\uFEFF local \uFEFF'}),notification('completed')]],
 ['ecmascript-blank-tool',[start({tool_use_id:'\uFEFF \uFEFF'}),notification('completed')]],
 ['task-progress',[progress(1000),start({description:undefined,prompt:undefined}),...[
  undefined,null,'1000',true,0,-1,0.4,0.5,999.5,1000,1000,1001,1049,1050,1e22,1e23,1e24,1e100,1e308,1e-300,0,0,
 ].map(n=>progress(n)),start({subagent_type:'Plan',prompt:undefined}),progress(1200),
  start({task_id:'shell',tool_use_id:'shell',task_type:'local_bash'}),progress(1000,'shell'),
  start({task_id:'untitled',tool_use_id:'untitled',subagent_type:undefined,prompt:undefined}),progress(1000,'untitled'),
  start({task_id:'workflow',tool_use_id:'workflow',task_type:'local_workflow',description:undefined}),progress(1000,'workflow')]],
 ['notification-usage',[
  {...notification('completed'),usage:{total_tokens:1000}},start({description:undefined,prompt:undefined}),
  ...[['completed',1000],['completed',1000],['completed',2000],['invalid',3000],['running','4000'],['completed',null],['completed',0],['completed',0]].map(([status,n])=>({...notification(status),usage:{total_tokens:n}})),
  start({task_id:'untitled',tool_use_id:'untitled',subagent_type:undefined,prompt:undefined,description:undefined}),
  ...[1000,0].map(n=>({...notification('failed'),task_id:'untitled',usage:{total_tokens:n}})),progress(1,'untitled')]],
]){
 const source=new ClaudeTaskProtocolSource();const steps=[];
 for(const frame of frames) steps.push({frame,events:foldSubagentObservations(source.observe(frame))});
 cases.push({name,steps});
}
const report={reference:'0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §62',scope:'native task lifecycle and task_progress usage subtitles only; sidechains, full presentation, restored identities and background runtime lifetime remain gated',cases,network:false,external_models:false,production_access:false};
const file=new URL('../tests/fixtures/rp-3h-v021/child-live-oracle.json',import.meta.url),text=JSON.stringify(report)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,steps:cases.reduce((n,c)=>n+c.steps.length,0),network:false,external_models:false,production_access:false}));
