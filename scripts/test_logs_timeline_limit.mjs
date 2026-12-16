#!/usr/bin/env node
// PRD: docs/prd/rust-paseo-core.md §5.4 (bug-20261216-a3a006).
// Caller-specified binary, temporary home, random port, synthetic history only.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtemp,readFile,writeFile,mkdir,rm} from 'node:fs/promises';
import {createRequire} from 'node:module';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
const upstream = process.env.PASEO_ORACLE_ROOT ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const require = createRequire(join(upstream, 'client/package.json'));
const WebSocket = require('ws');
const binary = process.argv[2];
const expectedCode = Number(process.argv[3] ?? 0);
const resultPath = process.argv[4];
assert.ok(binary, 'usage: node scripts/test_logs_timeline_limit.mjs <binary> [expected-exit=0] [result.json]');
assert.ok([0, 1].includes(expectedCode), 'expected-exit must be 0 or 1');
const agent = '00000000-0000-4000-8000-000000000618';
const home = await mkdtemp(join(tmpdir(),'logs-a3a006-'));
const env = {HOME:home,PATH:'/usr/bin:/bin'};
const command = (...args) => spawn(binary,['--home',home,...args],{env,cwd:home,stdio:['ignore','pipe','pipe']});
let daemon, exited, socket;
const deadline = (promise,ms=10000) => {
  let timer;
  return Promise.race([promise,new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('fixture deadline')),ms);})]).finally(()=>clearTimeout(timer));
};
const invoke = async (...args) => {
  const child=command(...args); let stdout='',stderr='';
  child.stdout.on('data',b=>stdout+=b); child.stderr.on('data',b=>stderr+=b);
  const [code]=await deadline(once(child,'exit'));
  return {code,stdout,stderr};
};
async function call(ws,message) {
  const response=new Promise((resolve,reject)=>{
    const handler=data=>{
      const frame=JSON.parse(data.toString());
      if (frame.message?.requestId === message.requestId || frame.message?.payload?.requestId === message.requestId) {
        ws.off('message',handler);resolve(frame.message);
      }
    }; ws.on('message',handler); ws.once('error',reject);
  });
  ws.send(JSON.stringify({type:'session',message}));
  return deadline(response);
}
try {
  daemon=command('daemon','start','--foreground','--listen','127.0.0.1:0','--json');
  exited=once(daemon,'exit'); daemon.stderr.resume(); daemon.stdout.resume();
  const until=Date.now()+10000;let instance;
  while(Date.now()<until) {
    try {instance=JSON.parse(await readFile(join(home,'paseo.pid'),'utf8'));} catch {}
    if(instance?.listen && !instance.listen.endsWith(':0')) break;
    await new Promise(r=>setTimeout(r,20));
  }
  assert.match(instance.listen,/^127\.0\.0\.1:\d+$/);
  assert.notEqual(instance.listen,'127.0.0.1:6767');
  const token=(await readFile(join(home,'local-credential'),'utf8')).trim();
  socket=new WebSocket(`ws://${instance.listen}/ws`);
  await deadline(once(socket,'open'));
  const hello=once(socket,'message');
  socket.send(JSON.stringify({type:'hello',clientId:'isolated-regression',clientType:'cli',protocolVersion:1,auth:{kind:'localCredential',token}}));
  assert.equal(JSON.parse((await deadline(hello))[0].toString()).message.type,'status');
  const created=await call(socket,{type:'agent.create.request',requestId:'create',agentId:agent,config:{provider:'pi',cwd:home}});
  assert.equal(created.type,'agent.create.response');
  const message=i=>({type:'assistant_message',messageId:`message-${i}`,text:`log-${i}`});
  const tool={type:'tool_call',callId:'interleaved-tool',name:'shell',detail:{type:'shell',command:'true'},status:'running',error:null};
  const items=Array.from({length:5},(_,i)=>message(i+1));
  items.push(tool,...Array.from({length:21},(_,i)=>message(i+6)),{...tool,status:'completed'});
  await mkdir(join(home,'timelines'),{recursive:true});
  await writeFile(join(home,'timelines',`${agent}.jsonl`),items.map((item,i)=>JSON.stringify({seq:i+1,provider:'pi',timestamp:'2026-12-16T00:00:00Z',item})+'\n').join(''));
  const page=await call(socket,{type:'fetch_agent_timeline_request',requestId:'page',agentId:agent,projection:'projected',direction:'tail',limit:18});
  assert.equal(page.type,'fetch_agent_timeline_response');
  const p=page.payload;
  assert.equal(p.entries.length,22);
  const result=await invoke('logs',agent,'--tail','18');
  assert.equal(result.code,expectedCode);
  if(expectedCode===0) {
    assert.equal(result.stderr,'');
    assert.deepEqual(result.stdout.trimEnd().split('\n'),Array.from({length:18},(_,i)=>`log-${i+9}`));
  } else {
    assert.match(result.stderr,/Timeline returned more entries than requested/);
    assert.equal(result.stdout,'');
  }
  const summary={binary,expected_exit:expectedCode,actual_exit:result.code,requested_limit:18,actual_entries:p.entries.length,start_seq:p.startCursor.seq,end_seq:p.endCursor.seq,stdout_lines:result.stdout.trimEnd()?result.stdout.trimEnd().split('\n').length:0,stderr:result.stderr.trim(),data:'synthetic 28 source rows; 27 projected items; tool interleaved with 21 messages',deployment:'foreground single binary; temporary home; random loopback TCP port'};
  if (resultPath) await writeFile(resultPath,JSON.stringify(summary,null,2)+'\n');
  console.log(JSON.stringify(summary));
} finally {
  if(socket)socket.terminate();
  if(daemon && daemon.exitCode===null) {
    daemon.kill('SIGTERM');
    try {await deadline(exited);} catch {daemon.kill('SIGKILL');await exited;}
  }
  await rm(home,{recursive:true,force:true});
}
