#!/usr/bin/env node
// Compat PRD §58: Rust actor and released adapter -> real Pi; no model prompts.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {createHash} from 'node:crypto';
import {mkdir, readFile, realpath, writeFile} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath, pathToFileURL} from 'node:url';
import {makeSandbox, runProcess} from '../tests/node_compat/harness.mjs';

const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const base=`${upstream}/dist/server/server/agent/providers/pi`;
const pi=await realpath('/home/ubuntu/.local/bin/pi');
const script=fileURLToPath(import.meta.url);
const target=process.env.CARGO_TARGET_DIR;
const sessionId='00000000-0000-4000-8000-000000000200';
const stamp='2026-01-01T00:00:00.000Z';
const quiet={info(){},warn(){},error(){},debug(){},trace(){},child(){return this;}};
const variants=[
 {name:'last-user',targets:['u3'],retained:['u1','u2'],markers:1},
 {name:'middle-user',targets:['u2'],retained:['u1'],markers:1},
 {name:'first-user',targets:['u1'],retained:[],markers:1},
 {name:'branch-user',targets:['u4'],branch:true,retained:['u1'],markers:1},
 {name:'earlier-branch-user',targets:['u3'],branch:true,retained:['u1','u2'],markers:1},
 {name:'repeat',targets:['u3','u2'],retained:['u1'],markers:2},
 {name:'repeat-same-target',targets:['u2','u2'],retained:['u1'],markers:2},
 {name:'missing-user',targets:['missing'],reject:true,retained:['u1','u2','u3'],markers:0},
 {name:'whitespace-user',targets:[' u3 '],reject:true,retained:['u1','u2','u3'],markers:0},
 {name:'empty-user',targets:[''],reject:true,retained:['u1','u2','u3'],markers:0},
 {name:'assistant-entry',targets:['a2'],reject:true,retained:['u1','u2','u3'],markers:0},
 {name:'command-injection-id',targets:['u2\n/paseo_rewind'],reject:true,retained:['u1','u2','u3'],markers:0},
 {name:'cancelled-navigation',targets:['u3'],guard:'cancel',reject:true,rustOnly:true,retained:['u1','u2','u3'],markers:0},
 {name:'cancel-then-retry',targets:['u3','u3'],guard:'cancel-once',rustOnly:true,retained:['u1','u2'],markers:1},
 {name:'wrong-leaf',targets:['u3'],guard:'wrong-leaf',unknown:true,rustOnly:true,retained:['u1','u2'],markers:0},
 {name:'cancel-with-mutation',targets:['u3'],guard:'cancel-mutated',unknown:true,rustOnly:true,retained:['u1','u2','u3'],markers:0},
];

function rowsFor(cwd,branch){
 const rows=[{type:'session',version:3,id:sessionId,timestamp:stamp,cwd}];
 for(let n=1;n<=3;n++){
  rows.push({type:'message',id:`u${n}`,parentId:n===1?null:`a${n-1}`,timestamp:stamp,
   message:{role:'user',content:`offline ${n}`,timestamp:1}});
  rows.push({type:'message',id:`a${n}`,parentId:`u${n}`,timestamp:stamp,message:{role:'assistant',
   content:[{type:'text',text:'offline'}],api:'openai-responses',provider:'xc',model:'synthetic',
   usage:{input:1,output:1,cacheRead:0,cacheWrite:0,totalTokens:2,cost:{input:0,output:0,cacheRead:0,cacheWrite:0,total:0}},stopReason:'stop',timestamp:1}});
 }
 if(branch)rows.push({type:'message',id:'u4',parentId:'a1',timestamp:stamp,message:{role:'user',content:'offline branch',timestamp:1}});
 return rows;
}
async function directRestart(cwd,file){
 // Only history/state commands, never a model prompt. EOF closes this isolated RPC.
 const child=spawn(pi,['--mode','rpc','--session',file],{cwd,env:process.env,stdio:['pipe','pipe','pipe']});
 let output='';let bytes=0;
 const timer=setTimeout(()=>child.kill('SIGKILL'),10000);
 child.stdout.on('data',chunk=>{bytes+=chunk.length;if(bytes>1024*1024)child.kill('SIGKILL');else output+=chunk;});
 child.stderr.resume();
 child.stdin.end('{"id":"history","type":"get_messages"}\n');
 try{
  const [code]=await once(child,'close');assert.equal(code,0,'direct Pi restart failed');
  const frame=output.trim().split('\n').map(JSON.parse).find(x=>x.id==='history'&&x.type==='response');
  assert.equal(frame?.success,true);return frame.data.messages.filter(x=>x.role==='user').map(x=>x.content);
 } finally {clearTimeout(timer);if(child.exitCode===null)child.kill('SIGKILL');}
}
async function nodeWorker(cwd,file,name){
 const input=variants.find(x=>x.name===name);assert(input&&!input.rustOnly);
 assert.equal(JSON.parse(await readFile(`${upstream}/package.json`,'utf8')).version,'0.21.0');
 const {PiRpcAgentClient}=await import(pathToFileURL(`${base}/agent.js`));
 const {PiCliRuntime}=await import(pathToFileURL(`${base}/cli-runtime.js`));
 const client=new PiRpcAgentClient({logger:quiet,runtime:new PiCliRuntime({command:[pi],logger:quiet,requestTimeoutMs:8000})});
 const handle={provider:'pi',sessionId,nativeHandle:file,metadata:{cwd}};
 const before=await readFile(file);let session;
 try{
  session=await client.resumeSession(handle);const outcomes=[];
  for(const messageId of input.targets){
   try{outcomes.push({cut:await session.revertConversation({messageId})});}
   catch(error){assert.equal(error.name,'RewindNotAppliedError');outcomes.push({rejection:'not_applied'});}
  }
  assert.equal(session.describePersistence().sessionId,sessionId);assert.equal(session.describePersistence().nativeHandle,file);
  await session.close();session=null;const persisted=await readFile(file);assert(persisted.subarray(0,before.length).equals(before));
  session=await client.resumeSession(handle);const ids=[];
  for await(const e of session.streamHistory())if(e.type==='timeline'&&e.item.type==='user_message')ids.push(e.item.messageId);
  assert.deepEqual(ids,input.retained);assert.equal(session.describePersistence().sessionId,sessionId);
  assert((await readFile(file)).subarray(0,persisted.length).equals(persisted));
  return {outcomes,replayPromptIds:ids,appendOnly:true,stableIdentity:true,reopened:true,unknownProcessReclaimed:false};
 } finally {await session?.close();}
}

if(process.argv[2]==='--node-worker'){
 console.log(JSON.stringify(await nodeWorker(...process.argv.slice(3))));
} else if(process.argv[2]==='--restart-worker'){
 console.log(JSON.stringify(await directRestart(...process.argv.slice(3))));
} else {
 assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
 const probe=path.resolve(target,'debug/examples/pi_rewind_probe');
 const {readPiTranscript}=await import(pathToFileURL(`${base}/transcript.js`));
 const cases=[];
 for(const input of variants){
  const observations=[];
  for(const kind of input.rustOnly?['rust']:['rust','node']){
   const sandbox=await makeSandbox();
   try{
    const home=path.join(sandbox.root,'home'),cwd=path.join(sandbox.root,'project'),file=path.join(cwd,'pi.jsonl');
    sandbox.env.PI_OFFLINE='1';sandbox.env.PI_CODING_AGENT_DIR=path.join(home,'.pi/agent');
    const agent=sandbox.env.PI_CODING_AGENT_DIR;await mkdir(agent,{recursive:true,mode:0o700});
    // Fail closed if a missing bridge ever falls through to generation.
    const guard=path.join(agent,'guard.mjs');
    const hook=input.guard==='cancel'?'pi.on("session_before_tree",()=>({cancel:true}));':
     input.guard==='cancel-once'?'let n=0; pi.on("session_before_tree",()=>({cancel:n++===0}));':
     input.guard==='cancel-mutated'?'pi.on("session_before_tree",()=>{pi.appendEntry("test_interference",{});return {cancel:true};});':
     input.guard==='wrong-leaf'?'pi.on("session_tree",()=>pi.appendEntry("test_interference",{}));':'';
    await writeFile(guard,`export default function(pi){pi.on("before_agent_start",()=>{throw new Error("model requests forbidden in rewind probe");});${hook}}`,{mode:0o600});
    await writeFile(path.join(agent,'settings.json'),JSON.stringify({extensions:[guard],compaction:{enabled:false},retry:{enabled:false},cacheWarming:'off'}),{mode:0o600});
    await writeFile(file,rowsFor(cwd,input.branch).map(x=>JSON.stringify(x)+'\n').join(''),{mode:0o600});
    const before=await readFile(file);
    const binary=kind==='rust'?probe:process.execPath;
    const args=kind==='rust'?[pi,cwd,home,file,...input.targets]:[script,'--node-worker',cwd,file,input.name];
    const result=await runProcess(binary,args,{sandbox,timeoutMs:40000});
    assert.equal(result.code,0,`${kind}/${input.name}: rewind failed; child diagnostics withheld`);
    const observed=JSON.parse(result.stdout);
    const expectedOutcomes=input.targets.map((_,index)=>input.unknown?{rejection:'unknown'}:
     input.reject||input.guard==='cancel-once'&&index===0?{rejection:'not_applied'}:{cut:{kind:'at_target'}});
    assert.deepEqual(observed.outcomes,expectedOutcomes,`${kind}/${input.name}: control outcome`);
    assert.equal(observed.appendOnly,true);assert.equal(observed.stableIdentity,true);assert.equal(observed.reopened,true);
    assert.equal(observed.unknownProcessReclaimed,Boolean(input.unknown));
    const persisted=await readFile(file);assert(persisted.subarray(0,before.length).equals(before));
    const rows=persisted.toString('utf8').trim().split('\n').map(JSON.parse);
    assert.equal(rows[0].id,sessionId);
    const markers=rows.filter(x=>x.type==='custom'&&x.customType==='paseo_rewind');assert.equal(markers.length,input.markers);
    if(markers.length){
     const finalTarget=input.targets.at(-1);const entry=rows.find(x=>x.id===finalTarget);
     assert.equal(markers.at(-1).data.targetId,finalTarget);assert.equal(markers.at(-1).parentId,entry.parentId);
    }
    assert.deepEqual(observed.replayPromptIds,input.retained,`${kind}/${input.name}: full active branch`);
    assert.deepEqual(readPiTranscript(persisted.toString('utf8')).userEntries.map(x=>x.id),input.retained);
    // Independent real Pi reload + get_messages confirms actual future context, beyond file shape.
    const reopened=await runProcess(process.execPath,[script,'--restart-worker',cwd,file],{sandbox,timeoutMs:15000});
    assert.equal(reopened.code,0,`${kind}/${input.name}: direct restart failed`);
    assert.deepEqual(JSON.parse(reopened.stdout),input.retained.map(id=>id==='u4'?'offline branch':`offline ${id.slice(1)}`));
    observations.push({kind,...observed});
   } finally {await sandbox.cleanup();}
  }
  if(!input.rustOnly){const [{kind:a,...rust},{kind:b,...node}]=observations;assert.deepEqual(rust,node);}
  cases.push({name:input.name,retained:input.retained,markerCount:input.markers,differential:!input.rustOnly,observations,restartedCut:true});
 }
 const sha=async file=>createHash('sha256').update(await readFile(file)).digest('hex');
 const report={passed:true,reference:'0.21.0',referencePackageSha256:await sha(`${upstream}/package.json`),piSha256:await sha(pi),probeSha256:await sha(probe),
  actualPi:true,rustControl:true,differentialCases:cases.filter(x=>x.differential).length,rustGuardCases:cases.filter(x=>!x.differential).length,
  cases,external_models:false,production_access:false,scope:'Provider internal control only; public timeline rewind feature remains disabled'};
 if(process.env.RP3H_PI_REWIND_EVIDENCE)await writeFile(process.env.RP3H_PI_REWIND_EVIDENCE,JSON.stringify(report,null,2)+'\n');
 console.log(JSON.stringify(report));
}
