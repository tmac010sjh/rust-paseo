#!/usr/bin/env node
// Unmodified released SDKs/CLIs, isolated real daemons and offline process peers.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile,mkdir,chmod} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,runProcess,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon,startRustDaemon} from '../tests/node_compat/daemon.mjs';
import {prepareProject,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const historical='/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const reference=root=>{const require=createRequire(`${root}/package.json`);return import(pathToFileURL(require.resolve('@getpaseo/client/node'))).then(client=>({client,cliEntry:`${root}/bin/paseo`}));};
const latest=await reference(`${upstream}/cli`),old=await reference(historical);
const call=promise=>withinDeadline(promise,20000);
async function startRust(sandbox) {
 const bin=path.join(sandbox.root,'bin');await mkdir(bin,{mode:0o700});
 let peer=await readFile(path.join(ROOT,'crates/paseo-daemon/tests/fixtures/provider_peer.py'),'utf8');
 peer=peer.replaceAll('text == "hang"','text == "compat-hold"')
  .replace('turn = None',"if 'compat-reject-create' in sys.argv:\n    sys.exit(2)\nturn = None")
  .replace('        elif kind in ("thread/start", "thread/resume"):', '        elif kind in ("thread/start", "thread/resume"):\n            if message.get("params", {}).get("model") == "compat-reject-create":\n                sys.exit(2)')
  .replaceAll('            log("prompt", text=text', '            if text.endswith("compat-reject-first-turn"):\n                sys.exit(2)\n            log("prompt", text=text');
 for(const provider of ['pi','claude','codex']){const file=path.join(bin,`${provider}-peer`);await writeFile(file,peer,{mode:0o700});await chmod(file,0o700);}
 sandbox.env.DAEMON_PEER_LOG=path.join(sandbox.root,'peer.jsonl');
 return startRustDaemon(`${target}/debug/paseo-daemon`,sandbox,['--pi-binary',`${bin}/pi-peer`,'--claude-binary',`${bin}/claude-peer`,'--codex-binary',`${bin}/codex-peer`]);
}
const results=[];let kind,phase;
try {
 for(kind of (process.argv.includes('--node-only')?['node']:['node','rust'])) {
  const sandbox=await makeSandbox();let daemon,client,legacy,modernSubscription,oldSubscription;
  try {
   phase='start';await prepareProject(sandbox);
   if(kind==='rust')daemon=await startRust(sandbox);
   else {
    daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'switch-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
    const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();daemon.clientOptions={localCredential:()=>credential};
   }
   client=await connectClient(latest,daemon.endpoint,{...daemon.clientOptions,clientId:'switch-latest',connectTimeoutMs:10000});
   legacy=await connectClient(old,daemon.endpoint,{...daemon.clientOptions,clientId:'switch-historical',connectTimeoutMs:10000});
   assert.equal(client.getLastServerInfoMessage().features.providerSwitching,true);
   const create=()=>call(client.createAgent({provider:'claude',cwd:path.join(sandbox.root,'project'),modeId:'bypassPermissions',title:'offline public switch'}));
   const idle=id=>until(()=>client.fetchAgent(id),value=>value.agent.status!=='running',15000);
   const timeline=async id=>(await call(client.fetchAgentTimeline(id,{limit:0}))).entries;
   const markers=entries=>entries.filter(entry=>entry.item.type==='provider_switch').map(entry=>({from:entry.item.fromProvider,to:entry.item.toProvider}));
   const prompts=entries=>entries.filter(entry=>entry.item.type==='user_message').map(entry=>entry.item.clientMessageId??entry.item.messageId??null);
   const snapshot=async id=>{const {agent}=await call(client.fetchAgent(id));return {provider:agent.provider,status:agent.status};};
   const rejected=async operation=>{try{await operation();throw new Error('unexpected accepted switch');}catch(error){if(error.name!=='AgentProviderSwitchError')console.error(JSON.stringify({kind,phase,rejectionClass:error.name,code:typeof error.code==='string'?error.code:null,acceptedUnexpectedly:error.message==='unexpected accepted switch'}));assert.equal(error.name,'AgentProviderSwitchError');return {rejected:true,hasAgent:Boolean(error.agent),...(error.agent?{agentProvider:error.agent.provider}:{})};}};
   const cases=[];
   phase='idle-switch-and-legacy-markers';
   const direct=await create();await call(client.sendMessage(direct.id,'offline source turn',{messageId:'source'}));await idle(direct.id);
   const modernEvents=[],oldEvents=[];
   modernSubscription=client.subscribeAgentTimeline(direct.id,message=>modernEvents.push(message));
   oldSubscription=legacy.subscribeAgentTimeline(direct.id,message=>oldEvents.push(message));
   await call(modernSubscription.ready);await call(oldSubscription.ready);
   const options={provider:'codex',modeId:'bypassPermissions',text:'offline target turn',messageId:'switch'};
   const switched=await call(client.switchAgentProvider(direct.id,options));await idle(direct.id);
   let entries=await timeline(direct.id);
   const marker=entries.find(entry=>entry.item.type==='provider_switch');assert(marker);
   await until(async()=>modernEvents,events=>events.some(message=>message.payload?.event?.item?.type==='provider_switch'));
   // The old subscription must still deliver the target's next user receipt.
   await until(async()=>oldEvents,events=>events.some(message=>message.payload?.event?.item?.clientMessageId==='switch'));
   assert(!oldEvents.some(message=>message.payload?.event?.item?.type==='provider_switch'));
   const oldPage=await call(legacy.fetchAgentTimeline(direct.id,{limit:1,direction:'after',cursor:{epoch:(await call(legacy.fetchAgentTimeline(direct.id))).epoch,seq:marker.seqStart-1}}));
   assert.equal(oldPage.entries.length,0);assert.equal(oldPage.startCursor.seq,marker.seqStart);assert.equal(oldPage.endCursor.seq,marker.seqEnd);assert.equal(oldPage.hasNewer,true);
   const next=await call(legacy.fetchAgentTimeline(direct.id,{limit:1,direction:'after',cursor:oldPage.endCursor}));assert.equal(next.entries[0].item.clientMessageId,'switch');
   await call(client.switchAgentProvider(direct.id,options));await idle(direct.id);
   assert.equal(markers(await timeline(direct.id)).length,1);
   cases.push({name:phase,returnedProvider:switched.agent.provider,state:await snapshot(direct.id),markers:markers(entries),promptIds:prompts(entries),sources:entries.filter(entry=>entry.item.type==='user_message').map(entry=>entry.provider),legacyMarkerOnlyPageAdvances:true,legacyLiveMarkerHidden:true,retryDoesNotRepeat:true});
   phase='same-provider-rejected';cases.push({name:phase,...await rejected(()=>call(client.switchAgentProvider(direct.id,{provider:'codex',text:'same provider',messageId:'same'}))),state:await snapshot(direct.id)});
   phase='before-marker-target-creation-failure';const before=await create();
   cases.push({name:phase,...await rejected(()=>call(client.switchAgentProvider(before.id,{provider:'codex',model:'compat-reject-create',text:'target not created',messageId:'pre-marker'}))),state:await snapshot(before.id),markers:markers(await timeline(before.id)),promptIds:prompts(await timeline(before.id))});
   phase='after-marker-first-turn-failure';const after=await create();
   const failure=await rejected(()=>call(client.switchAgentProvider(after.id,{provider:'codex',modeId:'bypassPermissions',text:'compat-reject-first-turn',messageId:'post-marker'})));
   await idle(after.id);cases.push({name:phase,...failure,state:await snapshot(after.id),markers:markers(await timeline(after.id)),promptIds:prompts(await timeline(after.id))});
   phase='queue-switch-waits-and-withdraws';const queued=await create();await call(client.sendMessage(queued.id,'compat-hold',{messageId:'held'}));
   const queuedResult=await call(client.switchAgentProvider(queued.id,{provider:'codex',modeId:'bypassPermissions',text:'queued switch',messageId:'queued-switch',activeTurnBehavior:'queue'}));
   const queue=await call(client.listAgentQueue(queued.id));const item=queue.items.find(item=>item.id==='queued-switch');assert(item);
   const withdrawn=await call(client.withdrawAgentQueueItem(queued.id,'queued-switch'));
   cases.push({name:phase,deliveryStatus:queuedResult.deliveryStatus,state:await snapshot(queued.id),queuedSwitch:item.providerSwitch,withdrawn:withdrawn.withdrawn});await call(client.cancelAgent(queued.id));
   phase='queued-switch-promote';const promoted=await create();await call(client.sendMessage(promoted.id,'compat-hold',{messageId:'held-promote'}));
   await call(client.switchAgentProvider(promoted.id,{provider:'codex',modeId:'bypassPermissions',text:'promoted target',messageId:'promote-switch',activeTurnBehavior:'queue'}));
   const promotion=await call(client.promoteAgentQueueItem(promoted.id,'promote-switch','interrupt'));
   await until(()=>timeline(promoted.id),entries=>prompts(entries).includes('promote-switch'),15000);await idle(promoted.id);
   cases.push({name:phase,promoted:promotion.promoted,state:await snapshot(promoted.id),markers:markers(await timeline(promoted.id)),promptIds:prompts(await timeline(promoted.id))});
   phase='cli-history-after-switch';
   for(const release of [latest,old]) {
    const cli=await runProcess(process.execPath,[release.cliEntry,'logs',direct.id,'--host',daemon.endpoint,'--json'],{sandbox,timeoutMs:20000});
    assert.equal(cli.code,0);assert(JSON.parse(cli.stdout));
   }
   cases.push({name:phase,officialVersions:['0.21.0','0.18.2'],passed:true});
   phase='native-provider-round-trip';const roundtrip=await create();
   for(const [index,provider] of ['codex','pi','claude'].entries()) {
    const input={provider,modeId:'bypassPermissions',text:`offline target ${provider}`,messageId:`roundtrip-${index}`};
    const result=await call(client.switchAgentProvider(roundtrip.id,input));assert.equal(result.agent.provider,provider);await idle(roundtrip.id);
    await call(client.switchAgentProvider(roundtrip.id,input));
   }
   const roundtripEntries=await timeline(roundtrip.id);
   assert.equal(markers(roundtripEntries).length,3);assert.equal(prompts(roundtripEntries).length,3);
   cases.push({name:phase,state:await snapshot(roundtrip.id),markers:markers(roundtripEntries),promptIds:prompts(roundtripEntries),sources:roundtripEntries.filter(entry=>entry.item.type==='user_message').map(entry=>entry.provider)});
   phase='native-provider-first-turn-failures';const failures=[];
   for(const provider of ['pi','claude']) {
    phase=`native-provider-first-turn-failure-${provider}`;
    const agent=await create();
    if(provider==='claude'){await call(client.switchAgentProvider(agent.id,{provider:'codex',text:'intermediate source',messageId:'intermediate'}));await idle(agent.id);}
    const failure=await rejected(()=>call(client.switchAgentProvider(agent.id,{provider,modeId:'bypassPermissions',text:'compat-reject-first-turn',messageId:'rejected-native'})));
    await idle(agent.id);assert.equal(failure.hasAgent,true);assert.equal(failure.agentProvider,provider);
    failures.push({provider,...failure,state:await snapshot(agent.id),markers:markers(await timeline(agent.id)),promptIds:prompts(await timeline(agent.id))});
   }
   cases.push({name:'native-provider-first-turn-failures',failures});
   results.push({kind,cases});
  } finally {
   modernSubscription?.();oldSubscription?.();await client?.close();await legacy?.close();
   try {await daemon?.close();}finally {await sandbox.cleanup();}
  }
 }
 if(results.length===2)assert.deepEqual(results[1].cases,results[0].cases);
 const output={schema_version:1,reference:'0.21.0',legacy:'0.18.2',scope:'public provider switching and legacy history; unmodified released SDK/CLI; real offline processes',differential_equal:results.length===2,external_models:false,network:'random loopback only',production_access:false,results};
 await mkdir(path.join(ROOT,'target/rp-3h-round16'),{recursive:true});await writeFile(path.join(ROOT,`target/rp-3h-round16/${results.length===2?'switch-e2e':'switch-node-only'}.json`),JSON.stringify(output,null,2)+'\n');
 console.log(JSON.stringify(output));
} catch(error) {console.error(JSON.stringify({passed:false,kind,phase,error_type:error.name,location:error.stack?.split('\n').find(line=>line.includes('rp-3h-switch-e2e.mjs'))?.trim(),diagnostics:'redacted'}));process.exitCode=1;}
