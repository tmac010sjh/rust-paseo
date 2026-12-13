#!/usr/bin/env node
// Unmodified Node daemon/SDK/CLI, random loopback and temporary private homes.
// No credential values or raw child diagnostics are emitted, even on failure.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFile,writeFile,mkdir,stat} from 'node:fs/promises';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT,makeSandbox,withinDeadline,runProcess} from '../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../tests/node_compat/daemon.mjs';
import {startControlledRust,prepareProject,publishDiscovery,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const target=process.env.CARGO_TARGET_DIR;
assert.equal(path.basename(target??''),'wt-rp-3h-latest-v021-compat');
const sdkMode=process.argv.includes('--sdk');
const latestRequire=createRequire(`${upstream}/cli/package.json`);
const {default:WebSocket}=await import(pathToFileURL(latestRequire.resolve('ws')));
const protocol=await import(pathToFileURL(latestRequire.resolve('@getpaseo/protocol/messages')));
const sdks=[];
for(const [version,root] of [['0.21.0',`${upstream}/cli`],['0.18.2','/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli']]) {
 const require=createRequire(`${root}/package.json`);
 sdks.push({version,reference:{client:await import(pathToFileURL(require.resolve('@getpaseo/client/node')))}});
}
const call=p=>withinDeadline(p,15000);
const first='synthetic-password-e2e-first';
const second='synthetic-password-e2e-second';
const results=[];
let phase='initialization',kind='';
class Wire {
 constructor(endpoint){this.messages=[];this.sequence=0;this.socket=new WebSocket(`ws://${endpoint}/ws`);this.socket.on('error',()=>{});this.socket.on('message',data=>{
  const frame=JSON.parse(data.toString());assert(protocol.WSOutboundMessageSchema.safeParse(frame).success);this.messages.push(frame.type==='session'?frame.message:frame);
 });this.socket.on('close',(code,reason)=>{this.closed={code,reason:reason.toString()};});}
 async hello(id,auth){await until(async()=>this.socket.readyState,v=>v===WebSocket.OPEN,10000);this.socket.send(JSON.stringify({type:'hello',clientId:id,clientType:'browser',protocolVersion:1,capabilities:{owned_subscriptions:true},...(auth?{auth}:{})}));return this.next(m=>m.payload?.status==='server_info'||m.type==='hello.rejected');}
 async next(predicate){await until(async()=>this.messages,rows=>rows.some(predicate),12000);const index=this.messages.findIndex(predicate);return this.messages.splice(index,1)[0];}
 async request(message){const requestId=`password-${++this.sequence}`;const frame={type:'session',message:{...message,requestId}};assert(protocol.WSInboundMessageSchema.safeParse(frame).success);this.socket.send(JSON.stringify(frame));return this.next(m=>m.payload?.requestId===requestId);}
 async wasClosed(reason){await until(async()=>this.closed,Boolean,12000);assert.equal(this.closed.code,4401);assert.equal(this.closed.reason,reason);}
 close(){this.socket.close();}
}
try {
for(kind of ['node','rust']) {
 const sandbox=await makeSandbox();let daemon;const wires=[],clients=[];
 try {
  await prepareProject(sandbox);
  const home=kind==='rust'?sandbox.env.PASEO_HOME:path.join(sandbox.root,'node/.paseo');
  if(kind==='rust')await writeFile(path.join(home,'config.json'),JSON.stringify({daemon:{auth:{mode:'nodeCompatible'}},future:'preserved'}),{mode:0o600});
  const start=async()=>{
   if(kind==='rust')return startControlledRust(`${target}/debug/paseo-daemon`,sandbox);
   const daemon=await startManagedDaemon(process.execPath,[path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),upstream,sandbox.root,'password-fixture'],{sandbox,readyTimeoutMs:30000,shutdownTimeoutMs:8000});
   const credential=(await readFile(path.join(home,'local-credential'),'utf8')).trim();daemon.clientOptions={localCredential:()=>credential};return daemon;
  };
  daemon=await start();
  const wire=()=>{const w=new Wire(daemon.endpoint);wires.push(w);return w;};
  const connect=async(id,auth)=>{const w=wire();const info=await w.hello(id,auth);assert.equal(info.type,'status');return w;};
  const local={kind:'localCredential',token:daemon.clientOptions.localCredential()};
  const auth=password=>({kind:'password',password});
  const issuer=await connect('password-issuer');const sibling=await connect('password-issuer');
  const otherA=await connect('password-other'),otherB=await connect('password-other');
  const trusted=await connect('password-trusted',local);
  // Real legacy SDK participates in revocation, retaining the old hello contract.
  const legacy=await connectClient(sdks[1].reference,daemon.endpoint,{clientId:'password-legacy',clientType:'browser',connectTimeoutMs:10000});clients.push(legacy);
  const pending=wire();await until(async()=>pending.socket.readyState,v=>v===WebSocket.OPEN,10000);
  const info=await trusted.request({type:'daemon.get_status.request',includeProviders:false});assert.equal(info.payload.passwordConfigured,false);
  const eventOne=await trusted.request({type:'session.events.set_subscription.request',events:['status.server_info']});
  const eventTwo=await trusted.request({type:'session.events.set_subscription.request',events:['status.server_info']});
  await trusted.request({type:'subscription.release.request',subscriptionId:eventOne.payload.subscriptionId});
  phase='set-and-evict';console.log(JSON.stringify({kind,phase}));
  const set=await issuer.request({type:'daemon.auth.password.set.request',password:first});
  assert.equal(set.type,'daemon.auth.password.set.response');assert.equal(set.payload.disconnectedSessionCount,2);
  await Promise.all([otherA.wasClosed('Password required'),otherB.wasClosed('Password required'),pending.wasClosed('Password required')]);
  await trusted.next(m=>m.payload?.status==='server_info'&&m.payload.passwordConfigured===true);
  assert(!trusted.messages.some(m=>m.payload?.subscriptionId===eventOne.payload.subscriptionId));
  assert.equal((await sibling.request({type:'daemon.get_status.request',includeProviders:false})).payload.passwordConfigured,true);
  const remote=await connect('password-remote',auth(first));
  phase='current-password-errors';
  for(const [currentPassword,code] of [[undefined,'current_password_required'],['synthetic-wrong','incorrect_password']]) {
   const response=await remote.request({type:'daemon.auth.password.set.request',password:second,...(currentPassword?{currentPassword}:{})});
   assert.equal(response.type,'rpc_error');assert.equal(response.payload.code,code);
  }
  phase='rotate-and-preserve';console.log(JSON.stringify({kind,phase}));
  const rotate=await remote.request({type:'daemon.auth.password.set.request',password:second,currentPassword:first});
  assert.equal(rotate.payload.disconnectedSessionCount,1);await Promise.all([issuer.wasClosed('Incorrect password'),sibling.wasClosed('Incorrect password')]);
  assert.equal((await trusted.request({type:'daemon.get_status.request',includeProviders:false})).payload.passwordConfigured,true);
  const wrong=wire();assert.equal((await wrong.hello('old-password',auth(first))).reason,'incorrect_password');
  phase='restart';for(const w of wires)w.close();for(const c of clients)await c.close();await daemon.close();
  daemon=await start();
  const persisted=await connect('password-restarted',auth(second));
  assert.equal((await persisted.request({type:'daemon.get_status.request',includeProviders:false})).payload.passwordConfigured,true);
  assert.equal((await stat(path.join(home,'config.json'))).mode&0o077,0);
  const remoteClear=await persisted.request({type:'daemon.auth.password.set.request',password:null,currentPassword:second});assert.equal(remoteClear.payload.disconnectedSessionCount,0);assert.equal(remoteClear.payload.passwordConfigured,false);
  const open=await connect('password-open');assert.equal((await open.request({type:'daemon.get_status.request',includeProviders:false})).payload.passwordConfigured,false);
  if(sdkMode) {
   phase='sdk-and-cli';console.log(JSON.stringify({kind,phase}));
   phase='sdk-connect';const modern=await connectClient(sdks[0].reference,daemon.endpoint,{...daemon.clientOptions,clientId:'password-sdk',clientType:'browser',connectTimeoutMs:10000});clients.push(modern);
   phase='sdk-feature';assert.equal(modern.getLastServerInfoMessage().features.daemonPasswordManagement,true);
   phase='sdk-local-credential';assert.equal(modern.getLastServerInfoMessage().localCredentialAuth,true);
   phase='sdk-set';const sdkSet=await call(modern.setDaemonPassword({password:first}));assert.equal(sdkSet.passwordConfigured,true);
   phase='sdk-legacy-protected';const legacyProtected=await connectClient(sdks[1].reference,daemon.endpoint,{password:first,clientId:'legacy-protected',clientType:'browser',connectTimeoutMs:10000});clients.push(legacyProtected);
   assert.equal((await call(legacyProtected.getDaemonStatus({includeProviders:false}))).passwordConfigured,true);
   // The released CLI registers this command as local-only despite its internal
   // endpoint branch. Exercise its public --home contract and a live instance.
   await publishDiscovery(daemon,{...sandbox,env:{...sandbox.env,PASEO_HOME:home}});
   phase='cli-remove';const cli=await runProcess(process.execPath,[`${upstream}/cli/bin/paseo`,'daemon','set-password','--remove','--home',home,'--json'],{sandbox,timeoutMs:15000});
   phase='cli-code';if(cli.code!==0){let code;try{const output=JSON.parse(cli.stderr);code=output.error?.code??output.code;}catch{}console.log(JSON.stringify({kind,cli_exit:cli.code,error_code:typeof code==='string'&&/^[A-Z_]{1,64}$/.test(code)?code:'unclassified',stdout_bytes:Buffer.byteLength(cli.stdout),stderr_bytes:Buffer.byteLength(cli.stderr)}));}assert.equal(cli.code,0);phase='cli-output';const output=JSON.parse(cli.stdout);assert.equal(output.appliedLive??output.data?.appliedLive,true);
   phase='sdk-post-cli';assert.equal((await call(legacyProtected.getDaemonStatus({includeProviders:false}))).passwordConfigured,false);
   assert.equal((await call(modern.setDaemonPassword({password:null}))).disconnectedSessionCount,0);
  }
  results.push({kind,wire:true,sdk_legacy:true,logical_session_counts:[2,1,0],pending_evicted:true,issuer_all_sockets_preserved:true,local_preserved:true,status_event_release:true,current_password_errors:true,restart:true,clear_keeps_sessions:true,...(sdkMode?{sdk_modern:true,cli_live_remove:true}:{})});
 } finally {for(const w of wires)w.close();for(const c of clients)await c.close();try{await daemon?.close();}finally{await sandbox.cleanup();}}
}
assert.deepEqual(results.filter(r=>r.kind==='node').map(({kind,...r})=>r),results.filter(r=>r.kind==='rust').map(({kind,...r})=>r));
const evidence={schema_version:1,mode:sdkMode?'sdk':'wire',results,differential_equal:true,home:'temporary',network:'random loopback',credentials_in_evidence:false,external_models:false};
await mkdir(path.join(ROOT,'target/rp-3h-round7'),{recursive:true});await writeFile(path.join(ROOT,`target/rp-3h-round7/password-${sdkMode?'sdk':'wire'}-e2e.json`),JSON.stringify(evidence,null,2)+'\n');console.log(JSON.stringify(evidence));
} catch {console.error(JSON.stringify({passed:false,kind,phase,diagnostics:'redacted'}));process.exitCode=1;}
