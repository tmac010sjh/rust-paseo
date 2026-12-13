#!/usr/bin/env node
// No prompt/model calls: real installed Pi, released v0.21 adapter and Rust actor.
import assert from 'node:assert/strict';
import {mkdir,readFile,realpath,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
import {makeSandbox,runProcess} from '../tests/node_compat/harness.mjs';
const target=process.env.CARGO_TARGET_DIR;
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
const pi=await realpath('/home/ubuntu/.local/bin/pi');
const worker=process.argv[2];
if(worker==='--node-worker') {
 const [cwd,home]=process.argv.slice(3);
 assert(path.isAbsolute(cwd)&&path.isAbsolute(home));
 assert.equal(process.env.HOME,home);
 assert.equal(JSON.parse(await readFile(`${upstream}/package.json`,'utf8')).version,'0.21.0');
 const {PiCliRuntime}=await import(pathToFileURL(`${upstream}/dist/server/server/agent/providers/pi/cli-runtime.js`));
 const logger={debug(){},info(){},warn(){},error(){},trace(){},child(){return this;}};
 const runtime=new PiCliRuntime({command:[pi],logger,requestTimeoutMs:15000});
 const file=path.join(cwd,'prepared.jsonl');
 await writeFile(file,'',{flag:'wx',mode:0o600});
 let session;
 const watchdog=setTimeout(()=>process.exit(124),40000);
 try {
  session=await runtime.startSession({cwd,session:file});
  const state=await session.getState();
  const rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  assert(rows.every(row=>row.type!=='message'));
  const header=rows[0];
  assert.equal(header.type,'session');assert.equal(header.id,state.sessionId);assert.equal(header.cwd,cwd);assert.equal(state.sessionFile,file);
  await session.close();session=undefined;
  session=await runtime.startSession({cwd,session:file});
  assert.equal((await session.getState()).sessionId,state.sessionId);
  await session.close();session=undefined;
  const after=await readFile(file,'utf8');
  const resumedRows=after.trim().split('\n').map(line=>JSON.parse(line));
  assert.deepEqual(resumedRows[0],header);assert(resumedRows.every(row=>row.type!=='message'));
  console.log(JSON.stringify({kind:'node',prepared_without_prompt:true,persisted_before_turn:true,resumed_identity:true,header_unchanged_on_resume:true,no_conversation_rows:true,external_models:false}));
 } finally {await session?.close();clearTimeout(watchdog);}
} else {
 assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
 const results=[];
 for(const kind of ['rust','node']) {
  const sandbox=await makeSandbox();
  try {
   const home=path.join(sandbox.root,'home');const cwd=path.join(sandbox.root,'project');
   sandbox.env.PI_OFFLINE='1';sandbox.env.PI_CODING_AGENT_DIR=path.join(home,'.pi/agent');
   await mkdir(sandbox.env.PI_CODING_AGENT_DIR,{recursive:true,mode:0o700});
   await writeFile(path.join(sandbox.env.PI_CODING_AGENT_DIR,'settings.json'),JSON.stringify({compaction:{enabled:false},retry:{enabled:false},cacheWarming:'off'}));
   const binary=kind==='rust'?`${target}/debug/examples/pi_prepare_probe`:process.execPath;
   const args=kind==='rust'?[pi,cwd,home]:[fileURLToPath(import.meta.url),'--node-worker',cwd,home];
   const result=await runProcess(binary,args,{sandbox,timeoutMs:45000});
   assert.equal(result.code,0,`${kind} preparation failed; child diagnostics omitted`);
   results.push(JSON.parse(result.stdout));
  } finally {await sandbox.cleanup();}
 }
 const [{kind:a,...rust},{kind:b,...node}]=results;
 assert.deepEqual(rust,node);
 console.log(JSON.stringify({schema_version:1,reference:'0.21.0',results,differential_equal:true,pi:path.basename(path.dirname(path.dirname(pi))),home:'temporary',network:'no model requests; no daemon',external_models:false,production_access:false}));
}
