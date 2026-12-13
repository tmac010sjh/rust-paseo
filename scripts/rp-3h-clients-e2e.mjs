#!/usr/bin/env node
// Official v0.21 SDK against unmodified Node and Rust, random loopback only.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile,mkdir} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {startControlledRust,prepareProject,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const req=createRequire(`${upstream}/cli/package.json`);
const reference={client:await import(pathToFileURL(req.resolve('@getpaseo/client/node')))};
const results=[];
const {WebSocket}=req('ws');
async function wireObserver(daemon) {
 const ws=new WebSocket(`ws://${daemon.endpoint}/ws`);const messages=[];const waiters=[];
 ws.on('error',()=>{});
 ws.on('message',data=>{const frame=JSON.parse(data.toString());if(frame.type!=='session')return;
  const m=frame.message;messages.push(m);for(const w of [...waiters])if(w.p(m)){waiters.splice(waiters.indexOf(w),1);w.resolve(m);}});
 const wait=p=>withinDeadline(new Promise(resolve=>{const prior=messages.find(p);if(prior)resolve(prior);else waiters.push({p,resolve});}),10000);
 await new Promise((resolve,reject)=>{ws.once('open',resolve);ws.once('error',reject);});
 ws.send(JSON.stringify({type:'hello',clientId:'presence-wire',clientType:'browser',protocolVersion:1,
  auth:{kind:'localCredential',token:daemon.clientOptions.localCredential()}}));
 await wait(m=>m.type==='status'&&m.payload.status==='server_info');
 ws.send(JSON.stringify({type:'session',message:{type:'daemon.clients.list.request',requestId:'wire-observe',observe:true,includeInternal:true}}));
 const ready=(await wait(m=>m.type==='daemon.clients.list.response'&&m.payload.requestId==='wire-observe')).payload;
 return {ready,messages,release:async()=>{
  ws.send(JSON.stringify({type:'session',message:{type:'subscription.release.request',requestId:'wire-release',subscriptionId:ready.subscriptionId}}));
  await wait(m=>m.type==='subscription.release.response'&&m.payload.requestId==='wire-release');
 },close:()=>new Promise(resolve=>{if(ws.readyState===WebSocket.CLOSED)return resolve();ws.once('close',resolve);ws.close();})};
}
const outputs=[];
for(const kind of ['node','rust']) {
 const sandbox=await makeSandbox();let daemon,observation;const clients=[];
 try {
  await prepareProject(sandbox);
  if(kind==='rust') daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
  else {
   daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
   const token=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();
   daemon.clientOptions={localCredential:()=>token};
  }
  const connect=async(id,type='browser',extra={})=>{
   const c=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,clientId:id,clientType:type,connectTimeoutMs:10000,...extra});clients.push(c);return c;
  };
  const list=async(c,includeInternal=false)=>(await withinDeadline(c.listConnectedClients({includeInternal}),10000)).sessions;
  const current=await connect('presence-main','browser',{appVersion:'0.21.0',clientInfo:{name:'  Main\n\u202eDevice\u0000 ',platform:'linux',appKind:'web',osName:'Linux'}});
  const initial=await list(current);
  assert.equal(initial.length,1);assert.equal(initial[0].isCurrentSession,true);
  assert.equal(initial[0].name,'Main Device');assert.equal(initial[0].transport,'local');
  assert.equal(initial[0].remoteIp,'127.0.0.1');assert.equal(initial[0].authMethod,'local_credential');
  const original=initial[0];
  const second=await connect('presence-main','browser',{clientInfo:{name:'updated',platform:'linux'},appVersion:'0.21.1'});
  const multiple=await list(current);
  assert.equal(multiple.length,1);assert.equal(multiple[0].socketCount,2);assert.equal(multiple[0].sessionId,original.sessionId);
  assert.equal(multiple[0].name,'updated');assert.equal(multiple[0].appVersion,'0.21.1');
  const cli=await connect('internal-cli','cli');
  assert.equal((await list(current)).length,1);
  assert.equal((await list(current,true)).length,2);
  assert.equal((await list(cli))[0].clientType,'cli');
  observation=await wireObserver(daemon);
  const snapshot=observation.ready;
  const updates=observation.messages;
  assert.equal(typeof snapshot.subscriptionId,'string');
  const observer=await connect('observer','browser',{clientInfo:{name:'observer',platform:'web'}});
  await until(async()=>updates,rows=>rows.some(r=>r.type==='daemon.clients.changed'&&r.payload.sessions.some(s=>s.deviceKey==='client:owner:observer'&&s.socketCount===1)),5000);
  await observer.close();
  await until(async()=>list(current,true),rows=>rows.some(r=>r.deviceKey==='client:owner:observer'&&r.socketCount===0),5000);
  const dormant=(await list(current,true)).find(r=>r.deviceKey==='client:owner:observer');
  const resumed=await connect('observer');
  const live=(await list(current,true)).find(r=>r.deviceKey==='client:owner:observer');
  assert.equal(live.sessionId,dormant.sessionId);assert.equal(live.connectedAt,dormant.connectedAt);
  await observation.release();
  await resumed.close();
  const afterRelease=updates.filter(m=>m.type==='daemon.clients.changed').length;
  // A subsequent mutation followed by correlated list crosses the release fence.
  const last=await connect('after-release');await list(last,true);
  await new Promise(r=>setTimeout(r,250));
  assert.equal(updates.filter(m=>m.type==='daemon.clients.changed').length,afterRelease);
  // Keep the wire socket present for the final Node/Rust summary comparison.
  const select=rows=>rows.filter(r=>r.deviceKey!=='client:owner:observer').map(({sessionId,connectedAt,...rest})=>rest);
  outputs.push(select(await list(current,true)));
  results.push({kind,passed:true,sdk_cases:10,wire_cases:4,scope:'strict metadata, grouping, internal visibility, raw ACK/update/release, 90s reconnect grace',official_sdk_observation_gate:'pending ownedSubscriptions'});
 } finally {try{await observation?.close();}finally{for(const c of clients.reverse())await c.close();try{await daemon?.close();}finally{await sandbox.cleanup();}}}
}
assert.deepEqual(outputs[1],outputs[0],'Node/Rust client summaries after volatile IDs and times removed');
const out={schema_version:1,reference:'0.21.0',results,differential_equal:true,network:'random loopback only',production_access:false};
await mkdir(path.join(ROOT,'target/rp-3h-round3'),{recursive:true});
await writeFile(path.join(ROOT,'target/rp-3h-round3/clients-e2e.json'),JSON.stringify(out,null,2)+'\n');
console.log(JSON.stringify(out));
