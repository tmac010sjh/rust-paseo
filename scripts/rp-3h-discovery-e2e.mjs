#!/usr/bin/env node
// Released SDK discovery against real isolated daemons; no external models.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile,mkdir} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {startControlledRust,prepareProject,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const release=async root=>{const require=createRequire(`${root}/package.json`);return {client:await import(pathToFileURL(require.resolve('@getpaseo/client/node')))};};
const references=[await release(`${upstream}/cli`),await release('/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli')];
const call=promise=>withinDeadline(promise,20000);
const results=[];let kind,phase;
const evidence=path.join(ROOT,'target/rp-3h-round18');
async function save(name,output){await mkdir(evidence,{recursive:true});await writeFile(path.join(evidence,`${name}.json`),JSON.stringify(output,null,2)+'\n');}
try {
 for(kind of (process.argv.includes('--node-only')?['node']:['node','rust'])) {
  const sandbox=await makeSandbox();let daemon,client,legacy;
  try {
   phase='start';await prepareProject(sandbox);
   if(kind==='rust')daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
   else {
    daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'queue-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
    const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();daemon.clientOptions={localCredential:()=>credential};
   }
   client=await connectClient(references[0],daemon.endpoint,{...daemon.clientOptions,clientId:'discovery-latest',connectTimeoutMs:10000});
   legacy=await connectClient(references[1],daemon.endpoint,{...daemon.clientOptions,clientId:'discovery-legacy',connectTimeoutMs:10000});
   const names=['Beta old','alphabetab','BxxTxxA','beta recent','Background'];
   const workspaces=[],agents=[];
   phase='create-offline-directory';
   for(const [index,title] of names.entries()) {
    const cwd=path.join(sandbox.root,'project',`directory-${index}`);await mkdir(cwd);
    const created=await call(client.createWorkspace({source:{kind:'directory',path:cwd},title,...(index===4?{background:true}:{})}));
    assert.equal(created.error,null);workspaces.push(created.workspace);
    const agent=await call(client.createAgent({provider:'claude',cwd,workspaceId:created.workspace.id,title,model:'discovery-model',...(index===4?{background:true}:{})}));
    agents.push(agent);
   }
   // An archived and a delegated agent exercise membership before totalCount.
   const archived=await call(client.createAgent({provider:'claude',cwd:agents[0].cwd,workspaceId:workspaces[0].id,title:'Beta archived'}));
   await call(client.archiveAgent(archived.id));
   const child=await call(client.createAgent({provider:'claude',cwd:agents[0].cwd,workspaceId:workspaces[0].id,title:'Beta delegated',labels:{'paseo.parent-agent-id':agents[0].id}}));
   const labels=new Map([...agents,archived,child].map(a=>[a.id,a.title]));
   const wsLabels=new Map(workspaces.map(w=>[w.id,w.name]));
   const cases=[];
   phase='hold-offline-turn';
   await call(client.sendMessage(agents[0].id,'compat-hold',{messageId:'discovery-hold'}));
   await until(()=>client.fetchAgent(agents[0].id),r=>r.agent.status==='running');
   const held=await call(client.fetchWorkspace(workspaces[0].id));
   assert.equal(held.status,'running');
   cases.push({name:phase,status:held.status});
   async function pages(sdk,family,input) {
    const pages=[];let cursor;
    do {
     const response=await call(sdk[family==='agents'?'fetchAgents':'fetchWorkspaces']({...input,page:{limit:2,...(cursor?{cursor}:{})}}));
     const names=response.entries.map(entry=>family==='agents'?labels.get(entry.agent.id):wsLabels.get(entry.id));
     assert(names.every(Boolean),'only isolated resource names');
     if(cursor)assert.equal(response.pageInfo.prevCursor,cursor);
     const states=response.entries.map(entry=>family==='agents'?entry.agent.status:entry.status);
     pages.push({names,states,totalCount:response.pageInfo.totalCount,hasMore:response.pageInfo.hasMore});
     cursor=response.pageInfo.nextCursor;assert(pages.length<15);
     if(cursor) {const decoded=JSON.parse(Buffer.from(cursor,'base64url').toString('utf8'));assert.equal(typeof decoded.id,'string');assert(!cursor.startsWith('after:'));}
    }while(cursor);
    return pages;
   }
   for(const family of ['agents','workspaces']) {
    const queries=[{}, {query:'beta'},{query:'bta'},{query:'  beta  '},{query:'not-found'},{query:'discovery-model'}];
    for(const [index,filter] of queries.entries()) {
     phase=`${family}-query-${index}`;cases.push({name:phase,pages:await pages(client,family,{filter})});
    }
    for(const [index,options] of [
     {filter:{cwd:` ${path.join(sandbox.root,'project','directory-0','..','directory-0')}/ `}},
     {filter:{cwd:path.join(sandbox.root,'project','directory-')}},
     {filter:{includeBackground:true}},
     {filter:{query:'beta'},sort:[{key:family==='agents'?'title':'name',direction:'asc'}]},
     {sort:[{key:family==='agents'?'title':'name',direction:'asc'},{key:family==='agents'?'title':'name',direction:'desc'}]},
     {sort:[{key:'status_priority',direction:'asc'},{key:family==='agents'?'updated_at':'activity_at',direction:'desc'}]},
    ].entries()) {
     phase=`${family}-filter-sort-${index}`;cases.push({name:phase,pages:await pages(client,family,options)});
    }
    phase=`${family}-legacy-pagination`;cases.push({name:phase,pages:await pages(legacy,family,{sort:[{key:family==='agents'?'title':'name',direction:'asc'}]})});
   }
   for(const [index,options] of [{order:'attention'},{scope:'active'},{filter:{archivedOnly:true}},{filter:{excludeSubagents:true,includeArchived:true}},{filter:{labels:{'paseo.parent-agent-id':agents[0].id}}},{filter:{statuses:['running'],thinkingOptionId:null}},{filter:{query:'claude/discovery-model'}},{filter:{workspaceId:workspaces[0].id}},{filter:{query:'Beta old'}},{filter:{projectKeys:[workspaces[0].projectKey??workspaces[0].projectRootPath]}},{filter:{projectKeys:[workspaces[0].projectId]}}].entries()) {
    phase=`agents-extra-${index}`;cases.push({name:phase,pages:await pages(client,'agents',options)});
   }
   phase='background-full-id';
   const background=await call(client.fetchWorkspaces({filter:{query:workspaces[4].id}}));assert.equal(background.entries.length,1);assert.equal(background.entries[0].id,workspaces[4].id);
   cases.push({name:phase,passed:true});
   phase='query-cursor-rejection';
   const first=await call(client.fetchAgents({filter:{query:'beta'},page:{limit:1}}));assert(first.pageInfo.nextCursor);
   let rejected=false;
   try {await call(client.fetchAgents({filter:{query:'changed'},page:{limit:1,cursor:first.pageInfo.nextCursor}}));}catch(error){assert.equal(error.code,'invalid_cursor');rejected=true;}
   assert(rejected);cases.push({name:phase,code:'invalid_cursor'});
   results.push({kind,cases});
  } finally {await client?.close();await legacy?.close();try {await daemon?.close();}finally {await sandbox.cleanup();}}
 }
 if(results.length===2){await save('discovery-comparison',{results});assert.deepEqual(results[1].cases,results[0].cases);}
 const output={schema_version:1,reference:'0.21.0',legacy:'0.18.2',scope:'public discovery filtering, ranking, cursors and legacy pagination',differential_equal:results.length===2,external_models:false,network:'random loopback only',production_access:false,results};
 await save(results.length===2?'discovery-e2e':'discovery-node-only',output);
 console.log(JSON.stringify(output));
} catch(error) {console.error(JSON.stringify({passed:false,kind,phase,error_type:error.name,code:typeof error.code==='string'?error.code:null,location:error.stack?.split('\n').find(line=>line.includes('rp-3h-discovery-e2e.mjs'))?.trim(),diagnostics:'redacted'}));process.exitCode=1;}
