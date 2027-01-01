#!/usr/bin/env node
// PRD: docs/prd/rust-paseo-core.md §5.4–5.5 (a3a006 / f1e487).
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
const fixture = process.argv[5] ?? 'small';
assert.ok(binary, 'usage: node scripts/test_logs_timeline_limit.mjs <binary> [expected-exit=0] [result.json] [fixture=small|pagination|transitive|boundaries]');
assert.ok([0, 1].includes(expectedCode), 'expected-exit must be 0 or 1');
assert.ok(['small', 'pagination', 'transitive', 'boundaries'].includes(fixture), 'unknown fixture');
assert.ok(!['pagination', 'boundaries'].includes(fixture) || expectedCode === 0, 'pagination and boundaries fixtures require expected-exit 0');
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
  try {
    const [code]=await deadline(once(child,'close'));
    return {code,stdout,stderr};
  } finally {
    if(child.exitCode===null) child.kill('SIGKILL');
  }
};
async function call(ws,message) {
  let handler,onError;
  const response=new Promise((resolve,reject)=>{
    onError=reject;
    handler=data=>{
      const frame=JSON.parse(data.toString());
      if (frame.message?.requestId === message.requestId || frame.message?.payload?.requestId === message.requestId) {
        resolve(frame.message);
      }
    };
    ws.on('message',handler);
    ws.once('error',onError);
  });
  try {
    ws.send(JSON.stringify({type:'session',message}));
    return await deadline(response);
  } finally {
    ws.off('message',handler);
    ws.off('error',onError);
  }
}
async function verify() {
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
  const prefix = fixture === 'pagination' ? 430 : fixture === 'transitive' ? 7 : 5;
  const span = fixture === 'pagination' ? 220 : fixture === 'transitive' ? 23 : 22;
  const olderPlugin = {type:'plugin',pluginId:'external',id:'older-plugin',kind:'test',version:1,data:'running'};
  const items=Array.from({length:prefix},(_,i)=>message(i+1));
  let expected;
  if (fixture === 'transitive') {
    // Same two overlapping lifecycles as timeline_projection_tests.rs:
    // A spans 8..24, B spans 16..32; 32 sources -> 30 projected items.
    const a = {...tool, callId:'a'}, b = {...tool, callId:'b'};
    const messages = (start, end) => Array.from({length:end-start+1},(_,i)=>message(start+i));
    items.push(a,...messages(8,14),b,...messages(15,21),{...a,status:'completed'},
      ...messages(22,28),{...b,status:'completed'});
    expected = [...items.slice(0,prefix),{...a,status:'completed'},...messages(8,14),
      {...b,status:'completed'},...messages(15,28)];
  } else {
    items.push(tool,...Array.from({length:span-1},(_,i)=>message(i+prefix+1)),{...tool,status:'completed'});
    if (fixture === 'pagination') items.unshift(olderPlugin);
    expected = items.slice(0,-1);
    expected[prefix + (fixture === 'pagination' ? 1 : 0)] = items.at(-1);
  }
  await mkdir(join(home,'timelines'),{recursive:true});
  await writeFile(join(home,'timelines',`${agent}.jsonl`),items.map((item,i)=>JSON.stringify({seq:i+1,provider:'pi',timestamp:'2026-12-16T00:00:00Z',item})+'\n').join(''));
  let requestId=0;
  const timeline = async options => {
    const response=await call(socket,{type:'fetch_agent_timeline_request',requestId:`page-${++requestId}`,agentId:agent,projection:'projected',...options});
    assert.equal(response.type,'fetch_agent_timeline_response');
    return response.payload;
  };
  const append = async item => {
    const response=await call(socket,{type:'agent.timeline.append.request',requestId:`append-${++requestId}`,agentId:agent,item});
    assert.equal(response.type,'agent.timeline.append.response');
  };
  const snapshot = async tail => {
    const args=['logs',agent,'--json'];
    if(tail!==null) args.push('--tail',String(tail));
    const result=await invoke(...args);
    assert.equal(result.code,0,result.stderr);
    assert.equal(result.stderr,'');
    return JSON.parse(result.stdout).items;
  };
  if (fixture === 'boundaries') {
    const counts = [0, 1, 17, 18, 19, 201];
    const cases = [];
    for (const [caseIndex, count] of counts.entries()) {
      const boundaryAgent = `00000000-0000-4000-8000-${String(0x620 + caseIndex).padStart(12, '0')}`;
      const createdBoundary = await call(socket,{type:'agent.create.request',requestId:`create-${caseIndex}`,agentId:boundaryAgent,config:{provider:'pi',cwd:home}});
      assert.equal(createdBoundary.type,'agent.create.response');
      const expectedItems = Array.from({length:count},(_,index)=>message(index+1));
      await writeFile(join(home,'timelines',`${boundaryAgent}.jsonl`),expectedItems.map((item,index)=>JSON.stringify({seq:index+1,provider:'pi',timestamp:'2026-12-16T00:00:00Z',item})+'\n').join(''));
      const tailPage = await call(socket,{type:'fetch_agent_timeline_request',requestId:`boundary-page-${caseIndex}`,agentId:boundaryAgent,projection:'projected',direction:'tail',limit:18});
      assert.equal(tailPage.type,'fetch_agent_timeline_response');
      assert.equal(tailPage.payload.entries.length,Math.min(18,count));
      const text = await invoke('logs',boundaryAgent,'--tail','18');
      assert.equal(text.code,0,`text tail count=${count}: ${text.stderr}`);
      assert.equal(text.stderr,'');
      const expectedTail = expectedItems.slice(-18);
      assert.deepEqual(text.stdout.trimEnd() ? text.stdout.trimEnd().split('\n') : [],expectedTail.map(item=>item.text));
      const jsonOutput = await invoke('logs',boundaryAgent,'--json','--tail','18');
      assert.equal(jsonOutput.code,0,`JSON tail count=${count}: ${jsonOutput.stderr}`);
      assert.equal(jsonOutput.stderr,'');
      const snapshot = JSON.parse(jsonOutput.stdout);
      assert.equal(snapshot.agentId,boundaryAgent);
      assert.deepEqual(snapshot.items,expectedTail);
      cases.push({source_rows:count,response_entries:tailPage.payload.entries.length,displayed_items:snapshot.items.length,text_exit:text.code,json_exit:jsonOutput.code,latest_items_match:true});
    }
    const summary={binary,fixture,expected_exit:expectedCode,requested_limit:18,cases,all_text_and_json_pass:true,deployment:'foreground single binary; temporary home; random loopback TCP port'};
    if(resultPath) await writeFile(resultPath,JSON.stringify(summary,null,2)+'\n');
    console.log(JSON.stringify(summary));
    return;
  }
  const p=await timeline({direction:'tail',limit:18});
  assert.equal(p.entries.length,span);
  const result=await invoke('logs',agent,'--tail','18');
  assert.equal(result.code,expectedCode);
  let displayedItems = 0;
  if(expectedCode===0) {
    assert.equal(result.stderr,'');
    const snapshotItems = await snapshot(18);
    assert.deepEqual(snapshotItems,expected.slice(-18));
    displayedItems = snapshotItems.length;
    const lines = result.stdout.trimEnd().split('\n');
    const expectedTail = expected.slice(-18);
    assert.equal(lines.length,expectedTail.length);
    expectedTail.forEach((item,index) => {
      if (typeof item.text === 'string') assert.equal(lines[index],item.text);
      else if (item.type === 'tool_call' && item.detail?.type === 'shell') {
        // Plain logs label shell activity. The snapshot above checks all JSON fields.
        assert.equal(lines[index], `[Shell] ${item.detail.command}`);
      } else assert.deepEqual(JSON.parse(lines[index]),item);
    });
  } else {
    assert.match(result.stderr,/Timeline returned more entries than requested/);
    assert.equal(result.stdout,'');
  }
  let paginationCases=[], concurrentPages=0;
  if (fixture === 'pagination') {
    paginationCases=[200,220,221,405,650,651,652,null];
    for(const tail of paginationCases) {
      assert.deepEqual(await snapshot(tail),tail===null?expected:expected.slice(-tail));
    }
    const first=await timeline({direction:'tail',limit:200});
    const chunks=[first.entries.map(entry=>entry.item)];
    let previous=first;
    concurrentPages=1;
    const completed={...olderPlugin,data:'completed'};
    await append(completed);
    const appended=[];
    while(previous.hasOlder) {
      assert.ok(concurrentPages<5,'pagination must terminate despite concurrent appends');
      const item={type:'plugin',pluginId:'external',id:`new-${concurrentPages}`,kind:'test',version:1,data:concurrentPages};
      const [page]=await Promise.all([
        timeline({direction:'before',limit:200,cursor:previous.startCursor}),
        append(item),
      ]);
      assert.ok(page.entries.length<=200,'before pages retain their entry limit');
      assert.equal(page.epoch,first.epoch);
      assert.ok(page.startCursor.seq<previous.startCursor.seq);
      let anchor=0;
      for(const entry of page.entries) {
        assert.ok(entry.seqStart>anchor && entry.seqStart<previous.startCursor.seq);
        anchor=entry.seqStart;
      }
      chunks.unshift(page.entries.map(entry=>entry.item));
      appended.push(item);
      previous=page;
      concurrentPages++;
    }
    assert.equal(concurrentPages,4);
    expected[0]=completed;
    assert.deepEqual(chunks.flat(),expected,'concurrent updates retain stable anchors without duplicates or omissions');
    assert.deepEqual(await snapshot(null),[...expected,...appended]);
  }
  const summary={binary,fixture,expected_exit:expectedCode,actual_exit:result.code,requested_limit:18,actual_entries:p.entries.length,start_seq:p.startCursor.seq,end_seq:p.endCursor.seq,displayed_items:displayedItems,stdout_lines:result.stdout.trimEnd()?result.stdout.trimEnd().split('\n').length:0,stderr:result.stderr.trim(),source_rows:items.length,projected_items:expected.length,pagination_cases:paginationCases.map(tail=>tail??'all'),concurrent_pages:concurrentPages,concurrent_appends:concurrentPages?concurrentPages-1:0,old_entry_updated:concurrentPages>0,deployment:'foreground single binary; temporary home; random loopback TCP port'};
  if (resultPath) await writeFile(resultPath,JSON.stringify(summary,null,2)+'\n');
  console.log(JSON.stringify(summary));
}
try {
  await verify();
} finally {
  if(socket)socket.terminate();
  if(daemon && daemon.exitCode===null) {
    daemon.kill('SIGTERM');
    try {await deadline(exited);} catch {daemon.kill('SIGKILL');await exited;}
  }
  await rm(home,{recursive:true,force:true});
}
