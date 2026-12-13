#!/usr/bin/env node
// Public fetches via both unmodified SDK releases; isolated daemons, no model turns.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {createRequire} from 'node:module';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {startControlledRust,prepareProject} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const references=[];
for(const [version,root] of [['0.21.0',`${upstream}/cli`],['0.18.2','/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli']]) {
 const require=createRequire(`${root}/package.json`);
 references.push({version,reference:{client:await import(pathToFileURL(require.resolve('@getpaseo/client/node')))}});
}
const stable=v=>Array.isArray(v)?v.map(stable):v&&typeof v==='object'?Object.fromEntries(Object.keys(v).sort().map(k=>[k,stable(v[k])])):v;
const digest=v=>createHash('sha256').update(JSON.stringify(stable(v))).digest('hex');
const call=p=>withinDeadline(p,30000);
const id='00000000-0000-4000-8000-000000000724';
const timestamp='2026-12-09T00:00:00Z';
const row=item=>({provider:'claude',timestamp,turnId:'content-turn',item});
const entries=[
 row({type:'user_message',messageId:'user',text:'offline content fixture'}),
 ...Array.from({length:3},()=>row({type:'assistant_message',messageId:'ascii',text:'x'.repeat(100000)})),
 ...Array.from({length:3},()=>row({type:'assistant_message',messageId:'unicode',text:'中🦀'.repeat(40000)})),
 row({type:'tool_call',callId:'shell',name:'shell',status:'completed',error:null,detail:{type:'unknown',input:{command:'offline'},output:'o'.repeat(100000)}}),
 ...Array.from({length:3},()=>row({type:'reasoning',text:'r'.repeat(100000)})),
 row({type:'assistant_message',messageId:'escaped',text:'"\\\n'.repeat(100000)}),
];
const results=[];
let kind,phase;
try {
 for(kind of ['node','rust']) {
  const sandbox=await makeSandbox();let daemon;const clients=[];
  try {
   await prepareProject(sandbox);
   const config={provider:'claude',cwd:path.join(sandbox.root,'project'),modeId:'bypassPermissions',title:'large content fixture'};
   async function start(){
    if(kind==='rust') daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
    else {
     daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'content-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
     const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();
     daemon.clientOptions={localCredential:()=>credential};
    }
   }
   phase='seed';
   if(kind==='node') {
    await writeFile(path.join(sandbox.root,'content-fixture.json'),JSON.stringify({agentId:id,config,entries}),{mode:0o600});
    await start();
   } else {
    await start();
    const seed=await connectClient(references[0].reference,daemon.endpoint,daemon.clientOptions);
    assert.equal((await call(seed.createAgent({...config,agentId:id}))).id,id);
    await seed.close();await daemon.close();daemon=null;
    const timelines=path.join(sandbox.env.PASEO_HOME,'timelines');await mkdir(timelines,{recursive:true});
    await writeFile(path.join(timelines,`${id}.jsonl`),entries.map((entry,n)=>JSON.stringify({seq:n+1,...entry})).join('\n')+'\n',{mode:0o600});
    await start();
   }
   for(const {version,reference} of references) {
    const client=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,clientId:`content-${version}`,connectTimeoutMs:10000});clients.push(client);
    const cases=[];
    const initial=await call(client.fetchAgentTimeline(id,{limit:0,timeout:20000}));
    const options=[{limit:0},{limit:1},{limit:2},{limit:4},{limit:1,wholeTurns:true},
     ...['after','before'].flatMap(direction=>[0,4,8,12].map(seq=>({direction,limit:2,cursor:{epoch:initial.epoch,seq}})))];
    for(const [n,option] of options.entries()) {
     phase=`${version}-page-${n}`;
     const page=await call(client.fetchAgentTimeline(id,{...option,timeout:20000}));
     const normalized=page.entries.map(({timestamp,...entry})=>entry);
     for(const entry of normalized) {
      if(entry.item.type==='tool_call')assert(entry.item.detail.output.length<100000);
      if(entry.item.type==='assistant_message'||entry.item.type==='reasoning')assert(entry.item.text.length<=256*1024);
     }
     cases.push({n,entriesSha256:digest(normalized),anchors:page.entries.map(e=>e.seqStart),
      start:page.startCursor?.seq??null,end:page.endCursor?.seq??null,hasOlder:page.hasOlder,hasNewer:page.hasNewer,
      reset:page.reset??false,gap:page.gap??false,staleCursor:page.staleCursor??false});
    }
    results.push({kind,sdk:version,pages:cases});
   }
   daemon.assertHealthy();
  } finally {
   for(const client of clients.reverse())await client.close();
   try {await daemon?.close();}finally{await sandbox.cleanup();}
  }
 }
 for(const {version} of references)assert.deepEqual(results.find(r=>r.kind==='rust'&&r.sdk===version).pages,results.find(r=>r.kind==='node'&&r.sdk===version).pages);
 const output={schema_version:1,reference:'0.21.0',legacy_sdk:'0.18.2',passed:true,differential_equal:true,
  scope:'large public timeline fetch: synthetic persistence ingestion, unchanged SDKs, no provider turn',
  network:'random loopback only',production_access:false,external_models:false,results};
 const out=path.join(ROOT,'target/rp-3h-round24');await mkdir(out,{recursive:true});
 await writeFile(path.join(out,'content-e2e.json'),JSON.stringify(output,null,2)+'\n');
 console.log(JSON.stringify({passed:true,differential_equal:true,daemon_sdk_pairs:results.length,pages:results.reduce((n,r)=>n+r.pages.length,0),external_models:false}));
} catch(error) {
 console.error(JSON.stringify({passed:false,kind,phase,error_type:error.name,code:typeof error.code==='string'?error.code:null,
  location:error.stack?.split('\n').find(line=>line.includes('rp-3h-content-e2e.mjs'))?.trim(),diagnostics:'redacted'}));process.exitCode=1;
}
