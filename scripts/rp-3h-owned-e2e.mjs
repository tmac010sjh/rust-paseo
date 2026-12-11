#!/usr/bin/env node
// Real, unmodified SDKs; isolated Node/Rust daemons and offline providers only.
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
const sdks=[];
for(const [version,root] of [['0.21.0',`${upstream}/cli`],['0.18.2','/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli']]) {
 const require=createRequire(`${root}/package.json`);
 sdks.push({version,reference:{client:await import(pathToFileURL(require.resolve('@getpaseo/client/node')))}});
}
const call=p=>withinDeadline(p,15000);
const pause=ms=>new Promise(r=>setTimeout(r,ms));
const results=[];
for(const kind of ['node','rust']) {
 const sandbox=await makeSandbox();let daemon;const clients=[],handles=[];const disposers=[];
 const watch=handle=>{handles.push(handle);const updates=[],snapshots=[];handle.subscribe({snapshot:s=>snapshots.push(s),update:m=>updates.push(m)});return {handle,updates,snapshots,ready:()=>call(handle.ready)};};
 try {
  await prepareProject(sandbox);
  const cwd=path.join(sandbox.root,'project');
  if(kind==='rust')daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
  else {
   daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'queue-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
   const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();
   daemon.clientOptions={localCredential:()=>credential};
  }
  for(const {version,reference} of sdks) {
   const connect=async id=>{const c=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,clientId:id,clientType:'browser',connectTimeoutMs:10000});clients.push(c);return c;};
   const client=await connect(`owned-${version}`);
   const stage=phase=>console.log(JSON.stringify({kind,sdk:version,phase}));
   stage('timeline');
   assert.equal(client.getLastServerInfoMessage().features.ownedSubscriptions,true);
   const createdWorkspace=await call(client.createWorkspace({source:{kind:'directory',path:cwd}}));
   assert.equal(createdWorkspace.error??null,null);const workspaceId=createdWorkspace.workspace.id;
   const agent=await call(client.createAgent({provider:'claude',cwd,workspaceId,modeId:'bypassPermissions',title:`owned ${version}`}));
   const timelines=[watch(client.observeTimeline([agent.id])),watch(client.observeTimeline([agent.id]))];
   const [t1,t2]=await Promise.all(timelines.map(t=>t.ready()));assert.notEqual(t1.subscriptionId,t2.subscriptionId);
   await call(client.sendMessage(agent.id,'owned-first',{messageId:`first-${version}`}));
   await until(async()=>timelines.every(t=>t.updates.some(m=>m.type==='agent_stream')),Boolean,10000);
   await call(timelines[0].handle.release());const releasedTimelineCount=timelines[0].updates.length;
   const secondBefore=timelines[1].updates.length;
   await until(()=>client.fetchAgent(agent.id),r=>r.agent.status!=='running',10000);
   await call(client.sendMessage(agent.id,'owned-second',{messageId:`second-${version}`}));
   await until(async()=>timelines[1].updates.length,n=>n>secondBefore,10000);
   assert.equal(timelines[0].updates.length,releasedTimelineCount);
   await call(timelines[1].handle.release());
   await until(()=>client.fetchAgent(agent.id),r=>r.agent.status!=='running',10000);

   stage('diff');
   const diffs=[watch(client.observeCheckoutDiff(cwd,{mode:'uncommitted'})),watch(client.observeCheckoutDiff(cwd,{mode:'uncommitted'}))];
   const [d1,d2]=await Promise.all(diffs.map(d=>d.ready()));assert.notEqual(d1.subscriptionId,d2.subscriptionId);
   await call(diffs[0].handle.release());const diffBefore=diffs[0].updates.length;
   const diffName=`owned-${version}.txt`;await writeFile(path.join(cwd,diffName),'offline diff\n');
   await until(async()=>diffs[1].updates,rows=>rows.some(m=>m.type==='checkout_diff_update'&&m.payload.files.some(f=>f.path===diffName)),10000);
   assert.equal(diffs[0].updates.length,diffBefore);await call(diffs[1].handle.release());

   stage('terminals');
   const directories=[watch(client.observeTerminals({cwd})),watch(client.observeTerminals({cwd}))];
   const [l1,l2]=await Promise.all(directories.map(d=>d.ready()));assert.notEqual(l1.subscriptionId,l2.subscriptionId);
   await call(directories[0].handle.release());const directoryBefore=directories[0].updates.length;
   const terminalResult=await call(client.createTerminal(cwd,`owned ${version}`,undefined,{command:'/bin/cat',workspaceId}));
   assert.equal(terminalResult.error??null,null);const terminal=terminalResult.terminal;
   assert(terminal?.id);
   await until(async()=>directories[1].updates,rows=>rows.some(m=>m.type==='terminals_changed'&&m.payload.terminals.some(t=>t.id===terminal.id)),10000);
   assert.equal(directories[0].updates.length,directoryBefore);
   const bytes=[[],[]];
   const streams=bytes.map((chunks,i)=>watch(client.observeTerminal(terminal.id,event=>{if(event.type==='output')chunks.push(Buffer.from(event.data).toString());},{restore:{mode:'live'}})));
   const [s1,s2]=await Promise.all(streams.map(s=>s.ready()));assert.notEqual(s1.slot,s2.slot);assert.notEqual(s1.subscriptionId,s2.subscriptionId);
   client.sendTerminalInput(terminal.id,{type:'input',data:'both-streams\n'});
   await until(async()=>bytes,rows=>rows.every(chunks=>chunks.join('').includes('both-streams')),10000);
   await call(streams[0].handle.release());const bytesBefore=bytes[0].join('');
   client.sendTerminalInput(terminal.id,{type:'input',data:'remaining-stream\n'});
   await until(async()=>bytes[1].join(''),text=>text.includes('remaining-stream'),10000);
   assert.equal(bytes[0].join(''),bytesBefore);
   await call(streams[1].handle.release());await call(client.killTerminal(terminal.id));
   await call(directories[1].handle.release());

   if(version==='0.21.0') {
    stage('reconnect');
    const transports=[];const factory=reference.client.createHostTransportFactory(daemon.endpoint);
    const reconnecting=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,clientId:'owned-reconnect',clientType:'browser',connectTimeoutMs:10000,
     reconnect:{enabled:true,baseDelayMs:10,maxDelayMs:50},transportFactory:options=>{const transport=factory(options);transports.push(transport);return transport;}});
    clients.push(reconnecting);
    const restored=watch(reconnecting.observeTimeline([agent.id]));const beforeRestore=await restored.ready();
    transports[0].close(1001,'isolated reconnect fixture');
    await until(async()=>restored.snapshots,s=>s.length>=2,10000);
    assert.notEqual(restored.snapshots.at(-1).subscriptionId,beforeRestore.subscriptionId);
    await call(client.sendMessage(agent.id,'after-reconnect',{messageId:'after-reconnect'}));
    await until(async()=>restored.updates,rows=>rows.some(m=>m.type==='agent_stream'),10000);
    await call(restored.handle.release());await reconnecting.close();
    await until(()=>client.fetchAgent(agent.id),r=>r.agent.status!=='running',10000);
    // Both subscriptions must remain independently routed by server-assigned IDs.
    stage('clients');
    const presence=[watch(client.observeConnectedClients({includeInternal:true})),watch(client.observeConnectedClients({includeInternal:true}))];
    const [p1,p2]=await Promise.all(presence.map(p=>p.ready()));assert.notEqual(p1.subscriptionId,p2.subscriptionId);
    await connect('owned-presence-probe');
    await until(async()=>presence,rows=>rows.every(p=>p.updates.some(m=>m.type==='daemon.clients.changed'&&m.payload.sessions.some(s=>s.deviceKey==='client:owner:owned-presence-probe'))),10000);
    await call(presence[0].handle.release());const presenceBefore=presence[0].updates.length;
    await connect('owned-presence-after-release');
    await until(async()=>presence[1].updates,rows=>rows.some(m=>m.payload.sessions.some(s=>s.deviceKey==='client:owner:owned-presence-after-release')),10000);
    assert.equal(presence[0].updates.length,presenceBefore);await call(presence[1].handle.release());

    stage('creation');
    const creations=[watch(client.observe('creation.subscribe.response',{type:'creation.subscribe.request',kind:'agent',idempotencyKey:'owned-create'})),watch(client.observe('creation.subscribe.response',{type:'creation.subscribe.request',kind:'agent',idempotencyKey:'owned-create'}))];
    const [c1,c2]=await Promise.all(creations.map(c=>c.ready()));assert.notEqual(c1.subscriptionId,c2.subscriptionId);
    await call(creations[0].handle.release());
    await call(client.createAgent({provider:'claude',cwd,workspaceId,modeId:'bypassPermissions',idempotencyKey:'owned-create'}));
    await until(async()=>creations[1].updates,rows=>rows.some(m=>m.type==='agent.create.update'&&m.payload.phase==='completed'),10000);
    assert.equal(creations[0].updates.length,0);await call(creations[1].handle.release());

    stage('queue');
    const rawQueues=[watch(client.observe('agent.queue.sync.response',{type:'agent.queue.sync.request',args:{agentId:agent.id},subscribe:{}})),watch(client.observe('agent.queue.sync.response',{type:'agent.queue.sync.request',args:{agentId:agent.id},subscribe:{}}))];
    const [q1,q2]=await Promise.all(rawQueues.map(q=>q.ready()));assert.notEqual(q1.subscriptionId,q2.subscriptionId);
    await call(rawQueues[0].handle.release());const rawReleasedCount=rawQueues[0].updates.length;
    const queue=client.agentQueue(agent.id);let queueNotifications=0;
    const unsubscribe=queue.subscribe(()=>queueNotifications++);disposers.push(unsubscribe);
    await until(async()=>queue.getSnapshot(),s=>s.status==='ready',10000);
    await call(client.sendMessage(agent.id,'compat-hold',{messageId:'owned-hold'}));
    await until(()=>client.fetchAgent(agent.id),r=>r.agent.status==='running',10000);
    for(const id of ['owned-a','owned-b','owned-c'])await call(client.sendMessage(agent.id,id,{messageId:id,activeTurnBehavior:'queue'}));
    await until(async()=>queue.getSnapshot(),s=>s.data?.items.length===3,10000);
    await until(async()=>rawQueues[1].updates,rows=>rows.some(m=>m.type==='agent.queue.update'&&m.payload.event.upserts.some(i=>i.value.id==='owned-c')),10000);
    assert.equal(rawQueues[0].updates.length,rawReleasedCount);await call(rawQueues[1].handle.release());
    assert.deepEqual((await call(client.listAgentQueue(agent.id))).items.map(i=>i.id),['owned-a','owned-b','owned-c']);
    const withdraw=await call(client.withdrawAgentQueueItem(agent.id,'owned-c'));assert.equal(withdraw.withdrawn,true);
    await until(async()=>queue.getSnapshot(),s=>s.data?.items.length===2,10000);
    await call(client.cancelAgent(agent.id));
    await until(async()=>queue.getSnapshot(),s=>s.data?.meta.held===true,10000);
    assert.deepEqual((await call(client.promoteAgentQueueItem(agent.id,'owned-b','interrupt'))).dispatchedIds,['owned-a','owned-b']);
    await until(async()=>queue.getSnapshot(),s=>s.data?.items.length===0,10000);
    unsubscribe();await pause(150);assert(queueNotifications>4);
   }
   results.push({kind,sdk:version,passed:true,timeline:true,diff:true,terminal_collection:true,terminal_binary:true,independent_release:true,...(version==='0.21.0'?{connected_clients:true,creation:true,queue:true,reconnect:true}:{})});
  }
 } finally {
  for(const dispose of disposers)dispose();
  for(const h of handles.reverse())await call(h.release()).catch(()=>{});
  for(const c of clients.reverse())await c.close();
  try {await daemon?.close();} finally {await sandbox.cleanup();}
 }
}
assert.deepEqual(results.filter(r=>r.kind==='rust').map(({kind,...r})=>r),results.filter(r=>r.kind==='node').map(({kind,...r})=>r));
const out={schema_version:1,results,differential_equal:true,home:'temporary',network:'random loopback',production_access:false,external_models:false};
await mkdir(path.join(ROOT,'target/rp-3h-round5'),{recursive:true});await writeFile(path.join(ROOT,'target/rp-3h-round5/owned-e2e.json'),JSON.stringify(out,null,2)+'\n');
console.log(JSON.stringify(out));
