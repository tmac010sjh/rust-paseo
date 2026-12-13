#!/usr/bin/env node
// Released Claude session methods, fake fork SDK, no query launch or model.
import assert from 'node:assert/strict';
import {mkdtemp,rm,writeFile,readFile} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
const root='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const {ClaudeAgentClient}=await import(pathToFileURL(`${root}/dist/server/server/agent/providers/claude/agent.js`));
const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-plan-'));
const logger={child(){return this;},info(){},warn(){},error(){},debug(){},trace(){}};
const normal=[{userMessageId:'u1',assistantMessageId:'a1'},{userMessageId:'u2',assistantMessageId:'a2'},{userMessageId:'u3',assistantMessageId:'a3'}];
const inputs=[];
for(const anchors of [normal,[{userMessageId:'u1',assistantMessageId:'a1'},{userMessageId:'u2',assistantMessageId:null},{userMessageId:'u3',assistantMessageId:null},{userMessageId:'u4',assistantMessageId:'a4'}],[{userMessageId:'u1',assistantMessageId:null},{userMessageId:'u2',assistantMessageId:null}],[]])for(const target of ['u1','u2','u3','u4','missing'])inputs.push({anchors,target});
for(const failure of ['prepare','fork','bind_before','bind_after'])inputs.push({anchors:normal,target:'u2',failure});
inputs.push({anchors:normal,target:'steer',attachmentParent:'attachment-parent'});
inputs.push({anchors:normal,target:'steer',attachmentParent:'',badAttachment:true});
inputs.push({anchors:normal,target:'u2',forkSession:'source'});
const cases=[];
try {
 for(const input of inputs){
  const calls=[];
  const client=new ClaudeAgentClient({logger,resolveVersion:async()=> '2.1.0',rewindSdk:{async forkSession(sessionId,options){calls.push({method:'fork',sessionId,upToMessageId:options.upToMessageId});if(input.failure==='fork')throw new Error('synthetic');return {sessionId:input.forkSession??'forked'};}}});
  const session=await client.createSession({provider:'claude',cwd:temp,providerOptions:{}});
  // Seed a ready, in-memory transcript index; all target/failure logic stays in
  // the published session's actual methods. Only SDK/query/storage seams fake.
  session.claudeSessionId='source';session.rewindTurnAnchors=structuredClone(input.anchors);
  session.ensureHistoryReady=async()=>{calls.push({method:'history-ready'});if(input.failure==='prepare')throw new Error('synthetic');};
  const transcript=path.join(temp,'source.jsonl');
  await writeFile(transcript,(input.badAttachment?'not json\n':'')+JSON.stringify({type:'attachment',parentUuid:input.attachmentParent??'unrelated',attachment:{type:'queued_command',source_uuid:input.attachmentParent!==undefined?'steer':'other'}})+'\n');
  session.resolveHistoryPath=async()=>transcript;
  session.rebindConversationSession=async id=>{calls.push({method:'bind',sessionId:id});if(input.failure==='bind_before')throw new Error('synthetic');session.claudeSessionId=id;if(input.failure==='bind_after')throw new Error('synthetic');};
  session.startFreshConversationSession=()=>{calls.push({method:'fresh'});session.claudeSessionId='fresh';};
  let result;
  try {result={cut:await session.revertConversation({messageId:input.target})};} catch(error){result={error:error.name};}
  cases.push({input,calls,result,sessionId:session.claudeSessionId});
  await session.close();
 }
 const out={reference:'0.21.0',scope:'released ClaudeAgentSession target planner and conversation failure boundary with fake SDK/storage/query seams; not native Rust implementation',network:false,external_models:false,cases};
 const file=process.env.RP3H_CLAUDE_FIXTURE??'tests/fixtures/rp-3h-v021/claude-rewind-oracle.json';
 if(process.argv.includes('--write'))await writeFile(file,JSON.stringify(out,null,2)+'\n');else assert.deepEqual(out,JSON.parse(await readFile(file,'utf8')));
 console.log(JSON.stringify({passed:true,cases:cases.length,errors:cases.filter(c=>c.result.error).length,fresh:cases.filter(c=>c.sessionId==='fresh').length}));
}finally{await rm(temp,{recursive:true,force:true});}
