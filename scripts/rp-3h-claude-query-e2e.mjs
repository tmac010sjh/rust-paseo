#!/usr/bin/env node
// Real Rust runtime + installed Claude CLI + synthetic loopback Anthropic SSE.
// Never inherits credentials. Request headers/bodies and native output stay in memory.
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,writeFile,readFile,rm} from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {createServer} from 'node:http';
import {once} from 'node:events';
import {createHash} from 'node:crypto';
const target='/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat';
const probe=path.join(target,'debug/examples/claude_rewind_probe');
const cli=process.env.RP3H_CLAUDE_BINARY??'/home/ubuntu/.local/bin/claude';
const sha256=async file=>createHash('sha256').update(await readFile(file)).digest('hex');
const source='00000000-0000-4000-8000-000000000100';
const id=n=>`00000000-0000-4000-8000-${String(n).padStart(12,'0')}`;
const token=n=>`RP3H_HISTORY_${n}_ONLY`;
const row=(n,type,parent,extra={})=>({type,uuid:id(n),parentUuid:parent===null?null:id(parent),sessionId:source,timestamp:'2026-01-01T00:00:00.000Z',isSidechain:false,...(type==='user'?{message:{role:'user',content:token(n)}}:type==='assistant'?{message:{role:'assistant',content:[{type:'text',text:token(n)}],id:`msg_synthetic_${n}`,model:'claude-sonnet-4-6',stop_reason:'end_turn',stop_sequence:null,type:'message',usage:{input_tokens:1,output_tokens:1}}}:{}),...extra});
const linear=[row(1,'user',null),row(2,'assistant',1),row(3,'user',2),row(4,'assistant',3),row(5,'user',4)];
const cases=[
 {name:'linear',entries:linear,target:id(5),retained:[1,2,3,4],excluded:[5]},
 {name:'unanswered',entries:[...linear.slice(0,3),row(4,'user',3)],target:id(4),retained:[1,2],excluded:[3,4]},
 {name:'progress',entries:[row(1,'user',null),row(2,'progress',1,{data:{type:'synthetic'}}),row(3,'assistant',2),row(4,'user',3)],target:id(4),retained:[1,3],excluded:[4]},
 {name:'steer',entries:[...linear.slice(0,2),row(6,'attachment',2,{attachment:{type:'queued_command',source_uuid:id(7),prompt:token(7)}}),row(8,'assistant',6)],target:id(7),retained:[1,2],excluded:[7,8]},
 {name:'branch',entries:[...linear,row(6,'user',2),row(7,'assistant',6),row(8,'user',7)],target:id(8),retained:[1,2,6,7],excluded:[3,4,5,8]},
 {name:'sidechain',entries:[...linear,row(6,'assistant',2,{isSidechain:true,parentToolUseID:'synthetic-tool'})],target:id(5),retained:[1,2,3,4],excluded:[5,6]},
 {name:'fresh',entries:linear,target:id(1),retained:[],excluded:[1,2,3,4,5]},
];
const temp=await mkdtemp(path.join(os.tmpdir(),'rp3h-claude-query-'));
const children=new Set();
const requests=[];
let otherRequests=0,apiFailure=null;
const server=createServer(async(req,res)=>{
 try{
  let bytes=0;const chunks=[];
  for await(const chunk of req){bytes+=chunk.length;if(bytes>4*1024*1024)throw new Error('fake API input budget');chunks.push(chunk);}
  if(!req.url.startsWith('/v1/messages')){otherRequests++;res.writeHead(404);res.end('{}');return;}
  const body=JSON.parse(Buffer.concat(chunks).toString('utf8'));
  assert(Array.isArray(body.messages));
  requests.push(body);
  const message={id:`msg_offline_${requests.length}`,type:'message',role:'assistant',model:'claude-sonnet-4-6',content:[{type:'text',text:'RP3H_SYNTHETIC_REPLY'}],stop_reason:'end_turn',stop_sequence:null,usage:{input_tokens:1,output_tokens:1}};
  if(!body.stream){res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify(message));return;}
  res.writeHead(200,{'content-type':'text/event-stream','cache-control':'no-cache','connection':'keep-alive'});
  const event=(type,value)=>res.write(`event: ${type}\ndata: ${JSON.stringify({type,...value})}\n\n`);
  event('message_start',{message:{...message,content:[],stop_reason:null,usage:{input_tokens:1,output_tokens:0}}});
  event('content_block_start',{index:0,content_block:{type:'text',text:''}});
  event('content_block_delta',{index:0,delta:{type:'text_delta',text:'RP3H_SYNTHETIC_REPLY'}});
  event('content_block_stop',{index:0});
  event('message_delta',{delta:{stop_reason:'end_turn',stop_sequence:null},usage:{output_tokens:1}});
  event('message_stop',{});res.end();
 }catch{apiFailure='local fake API failed';res.writeHead(400);res.end('{}');}
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const api=`http://127.0.0.1:${server.address().port}`;
const envFor=home=>({PATH:process.env.PATH,LANG:'C.UTF-8',HOME:home,XDG_CONFIG_HOME:path.join(home,'.config'),XDG_CACHE_HOME:path.join(home,'.cache'),CLAUDE_CONFIG_DIR:path.join(home,'.claude'),ANTHROPIC_BASE_URL:api,ANTHROPIC_API_KEY:'offline-synthetic-only',CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC:'1',DISABLE_TELEMETRY:'1',DISABLE_ERROR_REPORTING:'1',CLAUDE_CODE_DISABLE_AUTO_MEMORY:'1',DISABLE_AUTOUPDATER:'1',CLAUDE_CODE_REMOTE:'true',NO_PROXY:'127.0.0.1,localhost',no_proxy:'127.0.0.1,localhost'});
async function runProbe(dir,home,session,targetId,mode){
 const child=spawn(probe,[dir,home,session,targetId,mode,cli],{cwd:home,env:envFor(home),stdio:['ignore','pipe','pipe'],detached:true});children.add(child);
 let text='',error='';child.stdout.on('data',b=>{text+=b;if(text.length>8192)child.kill();});child.stderr.on('data',b=>{if(error.length<4096)error+=b;});
 const timer=setTimeout(()=>{try{process.kill(-child.pid,'SIGKILL');}catch{}},45000);
 const [code]=await once(child,'exit');clearTimeout(timer);children.delete(child);
 assert.equal(code,0,`Rust native query probe failed (${mode}): ${error.replaceAll(home,'@home')}`);
 return JSON.parse(text);
}
const results=[];
try{
 for(const input of cases){
  const home=path.join(temp,input.name);await mkdir(home,{mode:0o700});
  const dir=path.join(home,'.claude/projects',home.replace(/[^a-zA-Z0-9]/g,'-'));await mkdir(dir,{recursive:true,mode:0o700});
  const bytes=input.entries.map(e=>JSON.stringify({...e,cwd:home})+'\n').join('');const sourceFile=path.join(dir,`${source}.jsonl`);await writeFile(sourceFile,bytes,{mode:0o600});
  const offset=requests.length;
  let first;try{first=await runProbe(dir,home,source,input.target,'query');}catch(error){throw new Error(`${input.name}: ${error.message}`);}
  assert.equal(apiFailure,null);assert.equal(first.completed,true);assert.equal(first.observedIdentity,true);
  const prompt=requests.slice(offset).find(r=>JSON.stringify(r.messages).includes('RP3H_SYNTHETIC_NEXT_PROMPT'));
  assert(prompt,`${input.name}: no main prompt at local API`);
  const messages=JSON.stringify(prompt.messages);
  for(const n of input.retained)assert(messages.includes(token(n)),`${input.name}: missing retained ${n}`);
  for(const n of input.excluded)assert(!messages.includes(token(n)),`${input.name}: leaked retired ${n}`);
  const forkFile=path.join(dir,`${first.sessionId}.jsonl`);
  const persisted=await readFile(forkFile,'utf8');assert(persisted.includes('RP3H_SYNTHETIC_NEXT_PROMPT'));assert(persisted.includes('RP3H_SYNTHETIC_REPLY'));
  const secondOffset=requests.length;
  const second=await runProbe(dir,home,first.sessionId,'unused','resume-query');
  assert.equal(second.completed,true);assert.equal(second.sessionId,first.sessionId);
  const resumed=requests.slice(secondOffset).find(r=>JSON.stringify(r.messages).includes('RP3H_SYNTHETIC_NEXT_PROMPT'));
  assert(resumed);assert(JSON.stringify(resumed.messages).includes('RP3H_SYNTHETIC_REPLY'),'restart must see previous reply');
  assert.equal(await readFile(sourceFile,'utf8'),bytes);
  results.push({case:input.name,fresh:first.fresh,cut:first.cut,retainedMessages:input.retained.length,excludedMessages:input.excluded.length,completed:true,observedIdentity:true,restartedSameIdentity:true,persistedContinuation:true,sourceUnchanged:true,generationRequests:requests.length-offset});
 }
 const out={reference_prd:'docs/prd/rp-3h-latest-v021-compat.md §46',revision:(await import('node:child_process')).execFileSync('git',['rev-parse','HEAD'],{encoding:'utf8'}).trim(),cliSha256:await sha256(cli),probeSha256:await sha256(probe),scope:'Rust ProviderRegistry/SessionHandle resumes prepared forks through real Claude CLI, synthetic loopback SSE, subsequent restart',external_models:false,production_access:false,temporary_home:true,passed:true,localGenerationRequests:requests.length,otherLocalRequests:otherRequests,cases:results,limitations:['Advanced transcript metadata and Daemon query rebind/rewind transaction are not covered','Synthetic local API only; no external model or performance measurement']};
 if(process.argv.includes('--write'))await writeFile('docs/validation/rp-3h-round29-query.json',JSON.stringify(out,null,2)+'\n');
 console.log(JSON.stringify(out));
}finally{
 for(const child of children){try{process.kill(-child.pid,'SIGKILL');}catch{}}
 server.closeAllConnections();await new Promise(resolve=>server.close(resolve));await rm(temp,{recursive:true,force:true});
}
