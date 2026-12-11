#!/usr/bin/env node
// Real v021 SDK for create/send/cancel, strict public wire queue RPCs. No gate bypass.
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
const protocol=await import(pathToFileURL(req.resolve('@getpaseo/protocol')));
const {WebSocket}=req('ws');
async function wire(daemon){
 const ws=new WebSocket(`ws://${daemon.endpoint}/ws`);const messages=[];const waiters=[];let seq=0;
 ws.on('error',()=>{});
 ws.on('message',data=>{const frame=protocol.WSOutboundMessageSchema.parse(JSON.parse(data.toString()));if(frame.type!=='session')return;
  const m=frame.message;messages.push(m);for(const w of [...waiters])if(w.p(m)){waiters.splice(waiters.indexOf(w),1);w.resolve(m);}});
 const wait=p=>withinDeadline(new Promise(resolve=>{const prior=messages.find(p);if(prior)resolve(prior);else waiters.push({p,resolve});}),10000);
 await new Promise((resolve,reject)=>{ws.once('open',resolve);ws.once('error',reject);});
 ws.send(JSON.stringify({type:'hello',clientId:'queue-wire',clientType:'browser',protocolVersion:1,auth:{kind:'localCredential',token:daemon.clientOptions.localCredential()}}));
 await wait(m=>m.type==='status'&&m.payload.status==='server_info');
 return {messages,call:async(type,args={})=>{
  const requestId=`q-${++seq}`;ws.send(JSON.stringify(protocol.WSInboundMessageSchema.parse({type:'session',message:{type,requestId,...args}})));
  const response=await wait(m=>m.payload?.requestId===requestId);assert.notEqual(response.type,'rpc_error');assert.equal(response.payload.error??null,null);return response.payload;
 },close:()=>new Promise(resolve=>{if(ws.readyState===WebSocket.CLOSED)return resolve();ws.once('close',resolve);ws.close();})};
}
const results=[],summaries=[];
for(const kind of ['node','rust']) {
 const sandbox=await makeSandbox();let daemon,client,socket;
 try {
  await prepareProject(sandbox);
  if(kind==='rust')daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
  else {
   daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'queue-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
   const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();daemon.clientOptions={localCredential:()=>credential};
  }
  client=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,connectTimeoutMs:10000});socket=await wire(daemon);
  const call=p=>withinDeadline(p,15000);
  const agent=await call(client.createAgent({provider:'claude',cwd:path.join(sandbox.root,'project'),modeId:'bypassPermissions',title:'offline queue'}));
  const sync=extra=>socket.call('agent.queue.sync.request',{args:{agentId:agent.id},...extra});
  const initial=await sync({subscribe:{}});assert.equal(initial.sync.mode,'snapshot');assert.equal(initial.snapshot.items.length,0);
  await call(client.sendMessage(agent.id,'compat-hold',{messageId:'hold'}));
  await until(()=>client.fetchAgent(agent.id),r=>r.agent.status==='running');
  for(const id of ['first','second','third'])await call(client.sendMessage(agent.id,id,{messageId:id,activeTurnBehavior:'queue'}));
  const list=await sync();assert.deepEqual(list.snapshot.items.map(i=>i.value.id),['first','second','third']);assert.equal(list.snapshot.meta.held,false);
  const cursor={epoch:list.sync.epoch,afterSeq:list.sync.headSeq};
  const replay=await call(client.sendMessage(agent.id,'first',{messageId:'first',activeTurnBehavior:'queue'}));
  assert.equal((await sync()).snapshot.items.length,3);
  await until(async()=>socket.messages,rows=>rows.some(m=>m.type==='agent.queue.update'&&m.payload.event.upserts.some(i=>i.value.id==='third')));
  const updates=socket.messages.filter(m=>m.type==='agent.queue.update');let previous=initial.sync.headSeq;
  for(const m of updates){assert.equal(m.payload.prevSeq,previous);assert(m.payload.seq>previous);previous=m.payload.seq;}
  const withdrawn=await socket.call('agent.queue.withdraw.request',{agentId:agent.id,messageId:'third'});assert.equal(withdrawn.withdrawn,true);assert.equal(withdrawn.item.id,'third');
  assert.equal((await socket.call('agent.queue.withdraw.request',{agentId:agent.id,messageId:'absent'})).reason,'not_found');
  const delta=await sync({sync:cursor});assert.equal(delta.sync.mode,'changes');assert(delta.delta.removals.some(r=>r.id==='third'));
  await call(client.cancelAgent(agent.id));
  const held=await sync();assert.equal(held.snapshot.meta.held,true);assert(held.snapshot.items.every(i=>i.value.held));
  const promoted=await socket.call('agent.queue.promote.request',{agentId:agent.id,messageId:'second',activeTurnBehavior:'interrupt'});
  assert.equal(promoted.promoted,true);assert.deepEqual(promoted.dispatchedIds,['first','second']);
  await until(async()=>sync(),r=>r.snapshot.items.length===0);
  assert.equal((await socket.call('agent.queue.promote.request',{agentId:agent.id,messageId:'second',activeTurnBehavior:'interrupt'})).reason,'not_found');
  await socket.call('subscription.release.request',{subscriptionId:initial.subscriptionId});
  const before=socket.messages.filter(m=>m.type==='agent.queue.update').length;
  await call(client.sendMessage(agent.id,'compat-hold',{messageId:'hold-again'}));await call(client.sendMessage(agent.id,'after-release',{messageId:'after-release',activeTurnBehavior:'queue'}));
  await sync();await new Promise(r=>setTimeout(r,100));assert.equal(socket.messages.filter(m=>m.type==='agent.queue.update').length,before);
  await call(client.cancelAgent(agent.id));await socket.call('agent.queue.withdraw.request',{agentId:agent.id,messageId:'after-release'});
  summaries.push({ids:list.snapshot.items.map(i=>i.value.id),states:list.snapshot.items.map(i=>i.value.state),promoted:promoted.dispatchedIds,withdrawn:withdrawn.item.text,held:held.snapshot.meta.held});
  results.push({kind,passed:true,sdk_lifecycle:true,wire_queue_cases:12,observation:'raw ACK/update/release; official SDK queue feature gated pending ownedSubscriptions'});
 }finally{try{await socket?.close();await client?.close();}finally{try{await daemon?.close();}finally{await sandbox.cleanup();}}}
}
assert.deepEqual(summaries[1],summaries[0]);
const out={schema_version:1,reference:'0.21.0',results,differential_equal:true,network:'random loopback only',production_access:false};
await mkdir(path.join(ROOT,'target/rp-3h-round4'),{recursive:true});await writeFile(path.join(ROOT,'target/rp-3h-round4/queue-e2e.json'),JSON.stringify(out,null,2)+'\n');console.log(JSON.stringify(out));
