#!/usr/bin/env node
// Real official SDK/CLI against Node and Rust with isolated offline Providers.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile, writeFile, mkdir} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,runProcess,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {startControlledRust,prepareProject,publishDiscovery} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const req=createRequire(`${upstream}/cli/package.json`);
const reference={client:await import(pathToFileURL(req.resolve('@getpaseo/client/node'))),cliEntry:`${upstream}/cli/bin/paseo`};
const results=[];
for(const kind of ['node','rust']) {
 const sandbox=await makeSandbox();let daemon,client;
 try {
  await prepareProject(sandbox);
  if(kind==='rust') daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
  else {
   daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
   sandbox.env.PASEO_HOME=path.join(sandbox.root,'node/.paseo');
   const credential=(await readFile(path.join(sandbox.env.PASEO_HOME,'local-credential'),'utf8')).trim();
   daemon.clientOptions={localCredential:()=>credential};await publishDiscovery(daemon,sandbox);
  }
  client=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,clientId:`v021-${kind}`,connectTimeoutMs:10000});
  const call=p=>withinDeadline(p,15000);
  const created=await call(client.createWorkspace({source:{kind:'directory',path:path.join(sandbox.root,'project')},title:'v021 archive fixture'}));
  assert.equal(created.error,null); const ws=created.workspace;
  assert.equal((await call(client.fetchWorkspace(ws.id))).id,ws.id);
  assert.equal(await call(client.fetchWorkspace('absent-workspace')),null);
  const a=await call(client.createAgent({provider:'claude',cwd:path.join(sandbox.root,'project'),workspaceId:ws.id,title:'offline main'}));
  const sub=await call(client.createAgent({provider:'claude',cwd:path.join(sandbox.root,'project'),workspaceId:ws.id,title:'offline sub',labels:{'paseo.parent-agent-id':'00000000-0000-4000-8000-999999999999'}}));
  assert.notEqual(a.id,sub.id);
  await call(client.archiveAgent(a.id));
  const archived=await call(client.fetchAgents({filter:{workspaceId:ws.id,archivedOnly:true},sort:[{key:'archived_at',direction:'desc'}]}));
  assert.equal(archived.entries.length,1);assert.equal(archived.entries[0].agent.id,a.id);
  const main=await call(client.fetchAgents({filter:{workspaceId:ws.id,includeArchived:true,excludeSubagents:true}}));
  assert.equal(main.entries.length,1);assert.equal(main.entries[0].agent.id,a.id);
  const cli=await runProcess(process.execPath,[reference.cliEntry,'workspace','ls','--host',daemon.endpoint,'--json'],{sandbox,timeoutMs:20000});
  if(cli.code!==0) { let error; try {error=JSON.parse(cli.stderr).error;}catch{} console.error(JSON.stringify({kind,stage:'cli',code:error?.code??'CLI_FAILED'})); }
  assert.equal(cli.code,0,'official v021 CLI workspace ls');assert(JSON.parse(cli.stdout).some(w=>w.workspaceId===ws.id||w.id===ws.id));
  await call(client.archiveWorkspace(ws.id));
  const listing=await call(client.listArchivedWorkspaces({limit:1,workspaceId:ws.id}));
  assert.equal(listing.workspaces.length,1);assert.equal(listing.workspaces[0].workspaceId,ws.id);assert.equal(listing.hasMore,false);
  assert.equal(await call(client.fetchWorkspace(ws.id)),null);
  results.push({kind,passed:true,sdk_cases:8,official_cli_cases:1,offline_provider:true});
 } finally {await client?.close();try{await daemon?.close();}finally{await sandbox.cleanup();}}
}
const out={schema_version:1,reference:'0.21.0',scope:'directory SDK/CLI E2E; no model inference',results,network:'random loopback only',production_access:false};
await mkdir(path.join(ROOT,'target/rp-3h-round2'),{recursive:true});
await writeFile(path.join(ROOT,'target/rp-3h-round2/directory-e2e.json'),JSON.stringify(out,null,2)+'\n');
console.log(JSON.stringify(out));
