#!/usr/bin/env node
// Released new/old SDKs, real isolated daemons and offline provider turns.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {startControlledRust,prepareProject,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const load=async root=>{const require=createRequire(`${root}/package.json`);return {client:await import(pathToFileURL(require.resolve('@getpaseo/client/node')))};};
const references=[await load(`${upstream}/cli`),await load('/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli')];
const call=promise=>withinDeadline(promise,20000);
const results=[];let kind,phase;
try {
 for(kind of (process.argv.includes('--node-only')?['node']:['node','rust'])) {
  const sandbox=await makeSandbox();let daemon,client,legacy;
  try {
   await prepareProject(sandbox);
   async function start(){
    if(kind==='rust') daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
    else {
     daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'queue-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
     const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();
     daemon.clientOptions={localCredential:()=>credential};
    }
    client=await connectClient(references[0],daemon.endpoint,{...daemon.clientOptions,clientId:'attention-latest',connectTimeoutMs:10000});
    legacy=await connectClient(references[1],daemon.endpoint,{...daemon.clientOptions,clientId:'attention-legacy',connectTimeoutMs:10000});
   }
   phase='start';await start();
   const first=(await call(client.createWorkspace({source:{kind:'directory',path:path.join(sandbox.root,'project')},title:'one'}))).workspace;
   const otherCwd=path.join(sandbox.root,'other');await mkdir(otherCwd);
   const second=(await call(client.createWorkspace({source:{kind:'directory',path:otherCwd},title:'two'}))).workspace;
   const agents=[];
   for(const [name,workspace,extra] of [['root',first,{}],['child',first,{labels:{'paseo.parent-agent-id':'placeholder'}}],['background',first,{background:true}],['archived',first,{}],['other',second,{}]]) {
    if(name==='child') extra.labels['paseo.parent-agent-id']=agents[0].id;
    const agent=await call(client.createAgent({provider:'claude',cwd:workspace.id===first.id?path.join(sandbox.root,'project'):otherCwd,workspaceId:workspace.id,title:name,...extra}));
    // Directory descriptors use workingDirectory on some older builds.
    agents.push(agent);
   }
   const labels=new Map(agents.map(a=>[a.id,a.title]));
   const root=agents[0], child=agents[1], background=agents[2], archived=agents[3], other=agents[4];
   const cases=[];
   async function snapshot(name){
    const snapshots=[];
    for(const agent of agents) {
     const fetched=(await call(client.fetchAgent(agent.id))).agent;
     snapshots.push({name:labels.get(agent.id),unread:fetched.requiresAttention===true,reason:fetched.attentionReason??null});
    }
    const order=await call(client.fetchAgents({order:'attention',filter:{requiresAttention:true,includeBackground:true}}));
    const names=order.entries.map(e=>labels.get(e.agent.id));assert(names.every(Boolean));
    cases.push({name,agents:snapshots,unreadNames:names.sort()});
    return snapshots;
   }
   for(const agent of agents) {
    phase=`complete-${agent.title}`;
    await call(client.sendMessage(agent.id,`offline-${agent.title}`,{messageId:phase}));
    await until(()=>client.fetchAgent(agent.id),r=>r.agent.status==='idle');
   }
   phase='finished-attention';const initial=await snapshot(phase);
   assert.equal(initial.find(a=>a.name==='background').unread,false);
   assert(initial.filter(a=>a.name!=='background').every(a=>a.unread&&a.reason==='finished'));
   await call(client.archiveAgent(archived.id));
   phase='legacy-direct-clear';await call(legacy.clearAgentAttention(child.id));
   await snapshot(phase);
   phase='workspace-clear';await call(client.clearWorkspaceAttention(first.id));
   const cleared=await snapshot(phase);assert.equal(cleared.find(a=>a.name==='root').unread,false);assert.equal(cleared.find(a=>a.name==='other').unread,true);
   phase='mark-root-unread';await call(client.markWorkspaceUnread(first.id));
   const marked=await snapshot(phase);assert.equal(marked.find(a=>a.name==='root').unread,true);assert.equal(marked.find(a=>a.name==='child').unread,false);
   phase='mark-already-unread-rejected';await assert.rejects(()=>call(client.markWorkspaceUnread(first.id)));
   cases.push({name:phase,rejected:true});
   phase='clear-batch';await call(client.clearAgentAttention([root.id,other.id]));await snapshot(phase);
   phase='new-foreground-clears-unread';await call(client.markWorkspaceUnread(first.id));
   await call(client.sendMessage(root.id,'compat-hold',{messageId:'attention-held-turn'}));
   const running=await until(()=>client.fetchAgent(root.id),r=>r.agent.status==='running');
   assert.equal(running.agent.requiresAttention===true,false);await snapshot(phase);
   phase='running-mark-rejected';await assert.rejects(()=>call(client.markWorkspaceUnread(first.id)));cases.push({name:phase,rejected:true});
   phase='cancel-attention';await call(client.cancelAgent(root.id));await until(()=>client.fetchAgent(root.id),r=>r.agent.status==='idle');await snapshot(phase);
   phase='clear-and-refresh';await call(client.clearAgentAttention(root.id));const before=await snapshot(phase);
   // Repeated refresh and discovery must not re-raise a read finish.
   for(let i=0;i<3;i++) assert.equal((await call(legacy.fetchAgent(root.id))).agent.requiresAttention===true,false);
   phase='restart-preserves-unread';await client.close();client=null;await legacy.close();legacy=null;await daemon.close();daemon=null;await start();
   assert.deepEqual(await snapshot(phase),before);
   phase='cold-mark-and-clear';await call(client.markWorkspaceUnread(first.id));assert.equal((await call(client.fetchAgent(root.id))).agent.requiresAttention,true);
   await call(client.clearWorkspaceAttention(first.id));await snapshot(phase);
   results.push({kind,cases});
  } finally {await client?.close();await legacy?.close();try{await daemon?.close();}finally{await sandbox.cleanup();}}
 }
 const directory=path.join(ROOT,'target/rp-3h-round19');await mkdir(directory,{recursive:true});
 await writeFile(path.join(directory,'attention-comparison.json'),JSON.stringify({results},null,2)+'\n');
 if(results.length===2) assert.deepEqual(results[1].cases,results[0].cases);
 const output={passed:true,reference:'0.21.0',legacy:'0.18.2',differential_equal:results.length===2,cases:results[0].cases.length,network:'random loopback only',external_models:false,production_access:false,results};
 await writeFile(path.join(directory,'attention-e2e.json'),JSON.stringify(output,null,2)+'\n');
 console.log(JSON.stringify({passed:true,differential_equal:results.length===2,cases:output.cases,network:'random loopback only',external_models:false}));
} catch(error){console.error(JSON.stringify({passed:false,kind,phase,error_type:error.name,code:typeof error.code==='string'?error.code:null,location:error.stack?.split('\n').find(line=>line.includes('rp-3h-attention-e2e.mjs'))?.trim(),diagnostics:'redacted'}));process.exitCode=1;}
