#!/usr/bin/env node
// Real v0.21 AgentManager guard + AgentConfigSession response adapter; in-memory
// native session only. This freezes stale-provider admission, not provider launch.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server';
const {AgentManager}=await import(pathToFileURL(`${upstream}/agent/agent-manager.js`));
const {AgentConfigSession}=await import(pathToFileURL(`${upstream}/session/agent-config/agent-config-session.js`));
const cases=[];
for(const [type,method,operation,field,value] of [
 ['set_agent_mode','handleSetAgentModeRequest','setMode','modeId','default'],
 ['set_agent_model','handleSetAgentModelRequest','setModel','modelId','synthetic-model'],
 ['set_agent_thinking','handleSetAgentThinkingRequest','setThinking','thinkingOptionId','high'],
])for(const [variant,expectedProvider] of [['stale','claude'],['matching','pi'],['legacy',undefined]]) {
 const agentId='00000000-0000-4000-8000-000000000017';
 const request={type:`${type}_request`,requestId:`${type}-${variant}`,agentId,[field]:value,...(expectedProvider?{expectedProvider}:{})};
 let applied=0;const frames=[];
 const context={pendingCancellations:new Map(),ensureInteractiveSessionUnlocked:async()=>({id:agentId,provider:'pi'})};
 const mutate=async(id,value,options)=>AgentManager.prototype.withLiveInteractiveSessionUnlocked.call(context,id,async()=>{applied++;},options);
 const session=new AgentConfigSession({host:{emit:message=>frames.push(message)},operations:{ensureLoaded:async()=>{},[operation]:mutate},logger:{info(){},error(){}}});
 await session[method](request);
 const response=JSON.parse(JSON.stringify(frames.at(-1)));
 assert.equal(response.type,`${type}_response`);
 assert.equal(response.payload.accepted,variant!=='stale');
 assert.equal(applied,variant==='stale'?0:1);
 cases.push({name:`${type}-${variant}`,request,response,applied});
}
const evidence={scope:'real v0.21 manager expectedProvider guard + session adapter; no provider launch',cases};
const file=new URL('../tests/fixtures/rp-3h-v021/agent-config-guard.json',import.meta.url);
if(process.argv.includes('--write'))await writeFile(file,JSON.stringify(evidence,null,2)+'\n');
else {assert(process.argv.includes('--check'));assert.deepEqual(evidence,JSON.parse(await readFile(file,'utf8')));}
console.log(JSON.stringify({oracle:'agent-config expectedProvider',cases:cases.length,passed:true,external_models:false}));
