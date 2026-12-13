#!/usr/bin/env node
// Published SDK + real v0.21 daemon, isolated fake providers and failure hooks.
// This stage freezes upstream lifecycle semantics; it does not certify Rust RPCs.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {prepareProject,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const require=createRequire(`${upstream}/cli/package.json`);
const reference={client:await import(pathToFileURL(require.resolve('@getpaseo/client/node')))};
const call=promise=>withinDeadline(promise,20000);
const sandbox=await makeSandbox();let daemon,client,phase='start';
try {
 await prepareProject(sandbox);
 daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'switch-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
 const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();
 client=await connectClient(reference,daemon.endpoint,{localCredential:()=>credential,clientId:'switch-lifecycle-oracle',connectTimeoutMs:10000});
 const cases=[];
 const create=()=>call(client.createAgent({provider:'claude',cwd:path.join(sandbox.root,'project'),modeId:'bypassPermissions',title:'offline switch lifecycle'}));
 const idle=id=>until(()=>client.fetchAgent(id),value=>value.agent.status!=='running',15000);
 const timeline=async id=>(await call(client.fetchAgentTimeline(id,{limit:0}))).entries;
 const markers=entries=>entries.filter(entry=>entry.item.type==='provider_switch').map(entry=>({from:entry.item.fromProvider,to:entry.item.toProvider}));
 const prompts=entries=>entries.filter(entry=>entry.item.type==='user_message').map(entry=>entry.item.clientMessageId??entry.item.messageId??null);
 const snapshot=async id=>{const result=await call(client.fetchAgent(id));return {provider:result.agent.provider,status:result.agent.status};};
 const rejected=async operation=>{try{await operation();return {rejected:false};}catch(error){assert.equal(error.name,'AgentProviderSwitchError');return {rejected:true,hasAgent:Boolean(error.agent),...(error.agent?{agentProvider:error.agent.provider}:{})};}};
 phase='idle-switch';
 const direct=await create();
 await call(client.sendMessage(direct.id,'offline source turn',{messageId:'source'}));await idle(direct.id);
 const switched=await call(client.switchAgentProvider(direct.id,{provider:'codex',modeId:'bypassPermissions',text:'offline target turn',messageId:'switch'}));await idle(direct.id);
 let entries=await timeline(direct.id);
 cases.push({name:phase,returnedProvider:switched.agent.provider,state:await snapshot(direct.id),markers:markers(entries),promptIds:prompts(entries),sources:entries.filter(entry=>entry.item.type==='user_message').map(entry=>entry.provider)});
 phase='same-provider-rejected';
 const same=await rejected(()=>call(client.switchAgentProvider(direct.id,{provider:'codex',text:'same provider',messageId:'same'})));
 entries=await timeline(direct.id);cases.push({name:phase,...same,state:await snapshot(direct.id),markers:markers(entries),promptIds:prompts(entries)});
 phase='before-marker-target-creation-failure';
 const before=await create();
 const first=await rejected(()=>call(client.switchAgentProvider(before.id,{provider:'codex',model:'compat-reject-create',text:'target not created',messageId:'pre-marker'})));
 entries=await timeline(before.id);cases.push({name:phase,...first,state:await snapshot(before.id),markers:markers(entries),promptIds:prompts(entries)});
 phase='after-marker-first-turn-failure';
 const after=await create();
 const failed=await rejected(()=>call(client.switchAgentProvider(after.id,{provider:'codex',modeId:'bypassPermissions',text:'compat-reject-first-turn',messageId:'post-marker'})));
 entries=await timeline(after.id);cases.push({name:phase,...failed,state:await snapshot(after.id),markers:markers(entries),promptIds:prompts(entries)});
 phase='queue-switch-waits-and-withdraws';
 const queued=await create();await call(client.sendMessage(queued.id,'compat-hold',{messageId:'held'}));
 const result=await call(client.switchAgentProvider(queued.id,{provider:'codex',modeId:'bypassPermissions',text:'queued switch',messageId:'queued-switch',activeTurnBehavior:'queue'}));
 const queue=await call(client.listAgentQueue(queued.id));
 const item=queue.items?.find(item=>item.id==='queued-switch');
 assert(item);
 const withdrawn=await call(client.withdrawAgentQueueItem(queued.id,'queued-switch'));
 cases.push({name:phase,deliveryStatus:result.deliveryStatus,state:await snapshot(queued.id),queuedSwitch:item.providerSwitch,withdrawn:withdrawn.withdrawn});
 await call(client.cancelAgent(queued.id));
 phase='queued-switch-promote';
 const promoted=await create();await call(client.sendMessage(promoted.id,'compat-hold',{messageId:'held-promote'}));
 await call(client.switchAgentProvider(promoted.id,{provider:'codex',modeId:'bypassPermissions',text:'promoted target',messageId:'promote-switch',activeTurnBehavior:'queue'}));
 const promotion=await call(client.promoteAgentQueueItem(promoted.id,'promote-switch','interrupt'));
 await idle(promoted.id);entries=await timeline(promoted.id);
 cases.push({name:phase,promoted:promotion.promoted,dispatchedIds:promotion.dispatchedIds,state:await snapshot(promoted.id),markers:markers(entries),promptIds:prompts(entries)});
 const output={reference:'0.21.0',scope:'real published SDK and daemon provider switch fault boundaries and queue lifecycle; Rust still gated',home:'temporary',network:'random loopback',external_models:false,cases};
 const text=JSON.stringify(output,null,2)+'\n';
 const file=new URL('../tests/fixtures/rp-3h-v021/switch-lifecycle-oracle.json',import.meta.url);
 if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
 console.log(JSON.stringify({passed:true,cases:cases.length,credentials_in_evidence:false}));
}catch{console.error(JSON.stringify({passed:false,phase,diagnostics:'redacted'}));process.exitCode=1;}
finally{await client?.close();try{await daemon?.close();}finally{await sandbox.cleanup();}}
