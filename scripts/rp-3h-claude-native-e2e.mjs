#!/usr/bin/env node
// Actual Claude CLI initialization of Rust forks, isolated config and loopback API.
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,writeFile,readFile,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {createServer} from 'node:http';
import {once} from 'node:events';
import {createInterface} from 'node:readline';
import {createHash} from 'node:crypto';
const target=path.resolve(process.env.CARGO_TARGET_DIR||'/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat');
const probe=path.join(target,'debug/examples/claude_rewind_probe');
const probeSha256=createHash('sha256').update(await readFile(probe)).digest('hex');
const cli=process.env.RP3H_CLAUDE_BINARY??'/home/ubuntu/.local/bin/claude';
const cliSha256=createHash('sha256').update(await readFile(cli)).digest('hex');
const source='00000000-0000-4000-8000-000000000100';
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-native-'));
const deny=createServer((req,res)=>{requests++;if(req.url.includes('/messages'))generationRequests++;req.resume();res.writeHead(503,{'content-type':'application/json'});res.end('{"error":{"type":"offline","message":"offline validation"}}');});
let requests=0,generationRequests=0;
await new Promise(resolve=>deny.listen(0,'127.0.0.1',resolve));
const api=`http://127.0.0.1:${deny.address().port}`;
const children=new Set();
const envFor=home=>({PATH:process.env.PATH,LANG:'C.UTF-8',HOME:home,XDG_CONFIG_HOME:path.join(home,'.config'),XDG_CACHE_HOME:path.join(home,'.cache'),CLAUDE_CONFIG_DIR:path.join(home,'.claude'),ANTHROPIC_BASE_URL:api,ANTHROPIC_API_KEY:'offline-synthetic-only',CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC:'1',DISABLE_TELEMETRY:'1',DISABLE_ERROR_REPORTING:'1',CLAUDE_CODE_DISABLE_AUTO_MEMORY:'1',DISABLE_AUTOUPDATER:'1',CLAUDE_CODE_REMOTE:'true',NO_PROXY:'127.0.0.1,localhost',no_proxy:'127.0.0.1,localhost'});
async function stop(child){
 if(child.exitCode===null&&child.signalCode===null){try{process.kill(-child.pid,'SIGTERM');}catch{};await Promise.race([once(child,'exit').catch(()=>{}),new Promise(resolve=>setTimeout(resolve,1000))]);}
 try{process.kill(-child.pid,'SIGKILL');}catch{}
 children.delete(child);
}
async function runProbe(dir,home,targetId){
 const child=spawn(probe,[dir,home,source,targetId],{cwd:home,env:envFor(home),stdio:['ignore','pipe','pipe'],detached:true});children.add(child);
 let text='';child.stdout.on('data',b=>{text+=b;if(text.length>8192)child.kill();});child.stderr.resume();
 const timer=setTimeout(()=>{try{process.kill(-child.pid,'SIGKILL');}catch{}},10000);
 const [code]=await once(child,'exit');clearTimeout(timer);children.delete(child);assert.equal(code,0,'Rust transcript probe failed');return JSON.parse(text);
}
async function initialize(home,session){
 const argv=['--print','--output-format','stream-json','--verbose','--input-format','stream-json','--include-partial-messages','--permission-prompt-tool=stdio','--permission-mode','default',session.fresh?'--session-id':'--resume',session.sessionId];
 const child=spawn(cli,argv,{cwd:home,env:envFor(home),stdio:['pipe','pipe','pipe'],detached:true});children.add(child);
 let diagnostics='';child.stderr.on('data',b=>{if(diagnostics.length<2048)diagnostics+=b;});
 const lines=createInterface({input:child.stdout});
 const result=new Promise((resolve,reject)=>{
  const timer=setTimeout(()=>reject(new Error('Claude initialize deadline')),20000);
  const fail=()=>{clearTimeout(timer);reject(new Error(`Claude exited before initialize: ${diagnostics.replaceAll(home,'@home')}`));};child.once('exit',fail);
  lines.on('line',line=>{if(line.length>4*1024*1024)return reject(new Error('Claude frame budget'));let frame;try{frame=JSON.parse(line);}catch{return;}
   if(frame.type==='control_response'&&frame.response?.request_id==='offline-initialize'){
    clearTimeout(timer);child.off('exit',fail);
    if(frame.response.subtype==='success')resolve({initialized:true,sessionId:frame.response.response?.session_id??null});else reject(new Error('Claude initialize rejected'));
   }
  });
 });
 child.stdin.write(JSON.stringify({type:'control_request',request_id:'offline-initialize',request:{subtype:'initialize'}})+'\n');
 try{return await result;}finally{lines.close();await stop(child);}
}
const results=[];
try{
 const fixture=JSON.parse(await readFile('tests/fixtures/rp-3h-v021/claude-fork-oracle.json','utf8'));
 for(const [index,name] of ['linear-00000000-0000-4000-8000-000000000004','progress-parent','queued-source-remap','forked-branch','fresh'].entries()){
  const home=path.join(temp,String(index));await mkdir(home,{mode:0o700});
  const dir=path.join(home,'.claude/projects',home.replace(/[^a-zA-Z0-9]/g,'-'));await mkdir(dir,{recursive:true,mode:0o700});
  const input=name==='fresh'?fixture.cases[0].input:fixture.cases.find(c=>c.input.name===name).input;
  const entries=input.entries.map(e=>({...e,cwd:home}));const bytes=entries.map(e=>JSON.stringify(e)+'\n').join('');
  const sourceFile=path.join(dir,`${source}.jsonl`);await writeFile(sourceFile,bytes,{mode:0o600});
  const userEntries=entries.filter(e=>e.type==='user');
  const targetId=name==='fresh'?id(1):userEntries.at(-1).uuid;
  let prepared;
  try {prepared=await runProbe(dir,home,targetId);} catch {throw new Error(`Rust probe failed: ${name}`);}
  const preparedFile=path.join(dir,`${prepared.sessionId}.jsonl`);
  if(prepared.fresh){let exists=true;try{await readFile(preparedFile);}catch(error){if(error.code==='ENOENT')exists=false;else throw error;}assert.equal(exists,false,'fresh identity must not pre-create a transcript');}
  let native;
  try {native=await initialize(home,prepared);} catch(error){throw new Error(`${name}: ${error.message}`);}
  assert.equal(await readFile(sourceFile,'utf8'),bytes);
  // Some CLI releases omit session_id on initialize; do not fabricate it.
  if(native.sessionId!==null)assert.equal(native.sessionId,prepared.sessionId);
  results.push({case:name,fresh:prepared.fresh,cut:prepared.cut,initialized:native.initialized,identityInInitialize:native.sessionId!==null,sourceUnchanged:true});
 }
 assert.equal(generationRequests,0);
 const out={reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §45',cliSha256,probeSha256,scope:'actual local Claude CLI initialize only, no prompt or model; not Daemon rebind',limitations:['CLI initialize omits session_id, so actual bound identity is not claimed','No generation or running query rebind'],external_models:false,production_access:false,temporary_home:true,requestsToLocalDenyServer:requests,generationRequests,passed:true,cases:results};
 if(process.argv.includes('--write'))await writeFile('docs/validation/rp-3h-round28-native.json',JSON.stringify(out,null,2)+'\n');
 console.log(JSON.stringify(out));
}finally{for(const child of children)await stop(child);await new Promise(resolve=>deny.close(resolve));await rm(temp,{recursive:true,force:true});}
