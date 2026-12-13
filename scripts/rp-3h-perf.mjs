#!/usr/bin/env node
// Serial, reproducible offline comparison. No production credentials or models.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile,mkdir} from 'node:fs/promises';
import {execFileSync} from 'node:child_process';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline,runProcess} from '../tests/node_compat/harness.mjs';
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
const revision=execFileSync('git',['rev-parse','HEAD'],{cwd:ROOT,encoding:'utf8'}).trim();
assert(/^[a-f0-9]{40}$/.test(revision));
const call=p=>withinDeadline(p,15000);
const round=value=>Math.round(value*1000)/1000;
const quantile=(values,fraction)=>[...values].sort((a,b)=>a-b)[Math.ceil(values.length*fraction)-1];
const median=values=>quantile(values,0.5);
let phase='initialization',kind='',iteration=0;
const samples=[];
try {
for(iteration=1;iteration<=3;iteration++)for(kind of ['node','rust']) {
 const sandbox=await makeSandbox();let daemon;const clients=[];let sampler;let sampling=false;let peak=0;let rssSamples=0;let rssError=false;
 try {
  await prepareProject(sandbox);
  phase='startup';const started=performance.now();
  if(kind==='rust')daemon=await startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
  else {
   daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
   const credential=(await readFile(path.join(sandbox.root,'node/.paseo/local-credential'),'utf8')).trim();daemon.clientOptions={localCredential:()=>credential};
  }
  const startupMs=performance.now()-started;
  const sampleRss=async()=>{
   if(sampling)return;
   sampling=true;
   try {
    const status=await readFile(`/proc/${daemon.pid}/status`,'utf8');
    const rss=Number(/^VmRSS:\s+(\d+) kB$/m.exec(status)?.[1]);assert(rss>0);
    peak=Math.max(peak,rss);rssSamples++;
   }catch{rssError=true;}finally{sampling=false;}
  };
  await sampleRss();sampler=setInterval(()=>{void sampleRss();},50);
  const statusRpc=[];
  for(const {version,reference} of sdks) {
   phase=`sdk-${version}`;
   const client=await connectClient(reference,daemon.endpoint,{...daemon.clientOptions,clientId:`perf-${version}`,connectTimeoutMs:10000});clients.push(client);
   // Exclude connection/cold discovery from the status RPC sample explicitly.
   for(let n=0;n<5;n++)await call(client.getDaemonStatus({includeProviders:false}));
   const latencies=[];
   for(let n=0;n<100;n++) {
    const start=performance.now();const status=await call(client.getDaemonStatus({includeProviders:false}));
    latencies.push(performance.now()-start);assert.equal(status.pid,daemon.pid);
   }
   statusRpc.push({sdk:version,samples:latencies.length,p50_ms:round(quantile(latencies,0.5)),p95_ms:round(quantile(latencies,0.95)),p99_ms:round(quantile(latencies,0.99))});
   await sampleRss();
  }
  phase='offline-resource-turn-cli';const workloadStarted=performance.now();const client=clients[0];
  const cwd=path.join(sandbox.root,'project');
  const workspace=await call(client.createWorkspace({source:{kind:'directory',path:cwd},title:'offline serial comparison'}));assert.equal(workspace.error??null,null);
  const agent=await call(client.createAgent({provider:'claude',cwd,workspaceId:workspace.workspace.id,modeId:'bypassPermissions',title:'offline comparison'}));
  await call(client.sendMessage(agent.id,'offline serial measurement',{messageId:'offline-serial-turn'}));
  const completed=await until(()=>client.fetchAgent(agent.id),result=>result.agent.status!=='running',15000);
  assert.equal(completed.agent.status,'idle');
  const page=await call(client.fetchAgents());assert(page.entries.some(row=>(row.agent??row).id===agent.id));
  const cli=await runProcess(process.execPath,[`${upstream}/cli/bin/paseo`,'status','--host',daemon.endpoint,'--json'],{sandbox,timeoutMs:20000});
  assert.equal(cli.code,0);assert.doesNotThrow(()=>JSON.parse(cli.stdout));
  const workloadMs=performance.now()-workloadStarted;
  await sampleRss();assert(!rssError);assert(rssSamples>=2);
  samples.push({iteration,kind,startup_ms:round(startupMs),offline_resource_turn_cli_ms:round(workloadMs),status_rpc:statusRpc,daemon_peak_rss_mib:round(peak/1024),rss_samples:rssSamples});
  console.log(JSON.stringify({iteration,kind,passed:true}));
 }finally {
  clearInterval(sampler);
  for(const client of clients)await client.close();
  try{await daemon?.close();}finally{await sandbox.cleanup();}
 }
}
const groups=Object.fromEntries(['node','rust'].map(kind=>{
 const selected=samples.filter(row=>row.kind===kind);assert.equal(selected.length,3);
 return [kind,{startup_ms:round(median(selected.map(row=>row.startup_ms))),offline_resource_turn_cli_ms:round(median(selected.map(row=>row.offline_resource_turn_cli_ms))),daemon_peak_rss_mib:round(median(selected.map(row=>row.daemon_peak_rss_mib))),status_p99_ms_by_sdk:Object.fromEntries(sdks.map(({version})=>[version,round(median(selected.map(row=>row.status_rpc.find(r=>r.sdk===version).p99_ms)))]))}];
}));
const evidence={schema_version:1,reference:'@getpaseo/*@0.21.0',revision,serial:true,iterations:3,samples,median:groups,comparison:{startup_speedup:round(groups.node.startup_ms/groups.rust.startup_ms),offline_path_speedup:round(groups.node.offline_resource_turn_cli_ms/groups.rust.offline_resource_turn_cli_ms),daemon_rss_reduction_pct:round((1-groups.rust.daemon_peak_rss_mib/groups.node.daemon_peak_rss_mib)*100)},limitations:['shared host without CPU reservation','debug Rust build vs released Node daemon','post-readiness RSS samples at 50 ms plus operation boundaries, daemon process only; excludes providers and driver','status RPC has 5 warmups and 100 serial samples per SDK per daemon per round','offline fake/native peer turn; not a real model performance claim','stage sample; rerun after remaining provider/rewind changes'],home:'temporary',network:'random loopback',external_models:false,credentials_in_evidence:false};
const evidenceDir=path.join(ROOT,'target/rp-3h-round9');
await mkdir(evidenceDir,{recursive:true});
await writeFile(path.join(evidenceDir,'perf.json'),JSON.stringify(evidence,null,2)+'\n');
console.log(JSON.stringify({passed:true,median:groups,comparison:evidence.comparison}));
}catch{console.error(JSON.stringify({passed:false,iteration,kind,phase,diagnostics:'redacted'}));process.exitCode=1;}
