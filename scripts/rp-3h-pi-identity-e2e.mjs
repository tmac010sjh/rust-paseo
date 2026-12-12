#!/usr/bin/env node
// Compat PRD §59: real Pi/reference SDK identity and ancestry; synthetic local API only.
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {createHash} from 'node:crypto';
import {once} from 'node:events';
import {mkdir,readFile,realpath,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
import {makeSandbox,runProcess} from '../tests/node_compat/harness.mjs';

const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const base=`${upstream}/dist/server/server/agent/providers/pi`;
const script=fileURLToPath(import.meta.url);
const pi=await realpath('/home/ubuntu/.local/bin/pi');
const quiet={info(){},warn(){},error(){},debug(){},trace(){},child(){return this;}};
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));

async function nodeWorker(cwd,file,mode){
 const {PiRpcAgentClient}=await import(pathToFileURL(`${base}/agent.js`));
 const {PiCliRuntime}=await import(pathToFileURL(`${base}/cli-runtime.js`));
 const client=new PiRpcAgentClient({logger:quiet,runtime:new PiCliRuntime({command:[pi],logger:quiet,requestTimeoutMs:8000})});
 const session=await client.createSession({cwd,model:'offline/synthetic',thinkingOptionId:'off'});
 const events=[];const unsubscribe=session.subscribe(e=>events.push(e));
 try{
  for(let n=0;n<2;n++){
   const from=events.length;
   const started=await session.startTurn('repeat offline',{clientMessageId:`receipt-${n}`});
   let steered=false;
   const deadline=Date.now()+20000;
   while(!events.slice(from).some(e=>e.type==='turn_completed')){
    if(Date.now()>deadline)throw new Error('reference Pi timed out');
    assert(!events.slice(from).some(e=>e.type==='turn_failed'||e.type==='turn_canceled'));
    if(n===0&&mode==='steer'&&!steered&&events.slice(from).some(e=>e.type==='timeline'&&e.item.type==='assistant_message')){
     const result=await session.steerActiveTurn('offline steering',{expectedTurnId:started.turnId,clientMessageId:'steer'});assert.equal(result.status,'accepted');steered=true;
    }
    await sleep(5);
   }
  }
  const handle=session.describePersistence();
  await writeFile(file,await readFile(handle.nativeHandle),{mode:0o600});
  const users=events.filter(e=>e.type==='timeline'&&e.item.type==='user_message');
  const identities=[0,1].map(n=>users.find(e=>e.item.clientMessageId===`receipt-${n}`&&e.item.text!=='offline steering')?.item.messageId);
  assert(identities.every(x=>typeof x==='string'));
  return {identities};
 }finally{unsubscribe();await session.close();}
}

if(process.argv[2]==='--node-worker'){
 console.log(JSON.stringify(await nodeWorker(...process.argv.slice(3))));
}else{
 const target=process.env.CARGO_TARGET_DIR;
 assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
 const probe=path.resolve(target,'debug/examples/pi_identity_probe');
 const {readPiTranscript}=await import(pathToFileURL(`${base}/transcript.js`));
 const requests=[];let other=0;
 const server=createServer(async(req,res)=>{
  if(req.method!=='POST'||req.url!=='/v1/chat/completions'){other++;res.writeHead(404).end();return;}
  let body='';for await(const chunk of req)body+=chunk;
  const payload=JSON.parse(body);assert.equal(payload.model,'synthetic');requests.push(payload);
  const serial=requests.length;
  res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache'});
  const chunk=(delta,finish=null)=>({id:`chat_offline_${serial}`,object:'chat.completion.chunk',created:1,model:'synthetic',choices:[{index:0,delta,finish_reason:finish}]});
  res.write(`data: ${JSON.stringify(chunk({role:'assistant',content:'offline reply'}))}\n\n`);
  // Leave time to submit a steer while the native turn is actively streaming.
  await sleep(180);
  res.write(`data: ${JSON.stringify(chunk({},'stop'))}\n\n`);res.end('data: [DONE]\n\n');
 });
 server.listen(0,'127.0.0.1');await once(server,'listening');assert.notEqual(server.address().port,6767);
 const cases=[];
 try{
  for(const mode of ['plain','rewrite','steer']){
   const observations=[];
   for(const kind of ['rust','node']){
    const box=await makeSandbox();
    try{
     const cwd=path.join(box.root,'project'),home=box.env.HOME,file=path.join(cwd,'history.jsonl');
     const agent=path.join(home,'.pi/agent');await mkdir(agent,{recursive:true,mode:0o700});
     box.env.PI_CODING_AGENT_DIR=agent;box.env.PI_OFFLINE='1';box.env.NO_PROXY='127.0.0.1,localhost';
     const extensions=[];
     if(mode==='rewrite'){
      const guard=path.join(agent,'rewrite.mjs');
      // Changes both source text and finalized object through Pi's supported hook.
      await writeFile(guard,'export default function(pi){pi.on("message_end",e=>e.message.role==="user"?{message:{...e.message,content:"rewritten offline"}}:undefined);}',{mode:0o600});extensions.push(guard);
     }
     await writeFile(path.join(agent,'settings.json'),JSON.stringify({extensions,compaction:{enabled:false},retry:{enabled:false},cacheWarming:'off'}),{mode:0o600});
     await writeFile(path.join(agent,'models.json'),JSON.stringify({providers:{offline:{baseUrl:`http://127.0.0.1:${server.address().port}/v1`,api:'openai-completions',apiKey:'offline-synthetic',models:[{id:'synthetic',name:'synthetic offline',reasoning:false,input:['text'],contextWindow:64000,maxTokens:128,cost:{input:0,output:0,cacheRead:0,cacheWrite:0}}]}}}),{mode:0o600});
     if(kind==='rust')await writeFile(file,'',{mode:0o600,flag:'wx'});
     const start=requests.length;
     const result=await runProcess(kind==='rust'?probe:process.execPath,kind==='rust'?[pi,cwd,home,file,mode==='steer'?'steer':'plain']:[script,'--node-worker',cwd,file,mode],{sandbox:box,timeoutMs:55000});
     assert.equal(result.code,0,`${kind}/${mode}: native probe failed (diagnostics withheld)`);
     const observed=JSON.parse(result.stdout);const rows=(await readFile(file,'utf8')).trim().split('\n').map(JSON.parse);
     const users=rows.filter(e=>e.type==='message'&&e.message.role==='user');
     const text=mode==='rewrite'?'rewritten offline':'repeat offline';
     const primary=users.filter(e=>e.message.content===text||Array.isArray(e.message.content)&&e.message.content.some(p=>p.type==='text'&&p.text===text));
     assert.equal(primary.length,2);assert.deepEqual(observed.identities,primary.map(e=>e.id));assert.notEqual(...observed.identities);
     const expectedFull=users.map(e=>e.id);const second=users.indexOf(primary[1]);
     const retained=users.slice(0,second).map(e=>e.id);
     if(kind==='rust'){
      assert.deepEqual(observed.full,expectedFull);assert.deepEqual(observed.retained,retained);assert.deepEqual(observed.cut,{kind:'at_target'});
      assert.equal(observed.reopened,true);assert.equal(observed.stableIdentity,true);assert.equal(observed.appendOnly,true);
      assert.deepEqual(readPiTranscript(await readFile(file,'utf8')).userEntries.map(e=>e.id),retained);
     }else assert.deepEqual(readPiTranscript(await readFile(file,'utf8')).userEntries.map(e=>e.id),expectedFull);
     assert.equal(users.length,mode==='steer'?3:2);
     assert.equal(requests.length-start,mode==='steer'?3:2);
     observations.push({kind,exactIdentities:true,primaryPrompts:primary.length,steerPrompts:users.length-primary.length,localGenerations:requests.length-start,...(kind==='rust'?{rewoundAndReopened:true}:{} )});
    }finally{await box.cleanup();}
   }
   cases.push({name:mode,observations});
  }
 }finally{server.close();await once(server,'close');}
 const sha=async file=>createHash('sha256').update(await readFile(file)).digest('hex');
 const report={passed:true,reference:'0.21.0',reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §59',cases,localGenerationRequests:requests.length,otherLocalRequests:other,probeSha256:await sha(probe),piSha256:await sha(pi),referencePackageSha256:await sha(`${upstream}/package.json`),external_models:false,production_access:false,scope:'internal Pi native identity, bounded branch recovery, exact rewind and same-file restart; public feature remains disabled'};
 assert.equal(other,0);
 if(process.env.RP3H_PI_IDENTITY_EVIDENCE)await writeFile(process.env.RP3H_PI_IDENTITY_EVIDENCE,JSON.stringify(report,null,2)+'\n');
 console.log(JSON.stringify(report));
}
