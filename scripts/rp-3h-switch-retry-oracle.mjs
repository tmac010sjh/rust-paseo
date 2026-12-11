#!/usr/bin/env node
// Released daemon/SDK: empty committed segments and same-target queued fallback.
import assert from 'node:assert/strict';
import {readFile,writeFile} from 'node:fs/promises';
import {fileURLToPath,pathToFileURL} from 'node:url';
import path from 'node:path';
import {makeSandbox,runProcess,withinDeadline} from '../tests/node_compat/harness.mjs';
import {createRequire} from 'node:module';
import {prepareProject,until} from '../tests/node_compat/integration.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const file=new URL('../tests/fixtures/rp-3h-v021/switch-retry-oracle.json',import.meta.url);
const call=promise=>withinDeadline(promise,20000);
async function worker(root) {
 assert.equal(process.env.HOME,path.join(root,'home'));
 const load=name=>import(pathToFileURL(`${upstream}/server/dist/server/server/${name}`));
 const {createTestPaseoDaemon}=await load('test-utils/paseo-daemon.js');
 const {createTestAgentClients}=await load('test-utils/fake-agent-client.js');
 const require=createRequire(`${upstream}/cli/package.json`);
 const clientModule=await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
 const prompts=[];let release,client,instance;
 try {
  instance=await createTestPaseoDaemon({paseoHomeRoot:path.join(root,'node'),cleanup:false,
   listen:'127.0.0.1',listenPort:0,relayEnabled:false,hostnames:[],mcpEnabled:false,pluginsEnabled:false,
   agentClients:createTestAgentClients({onStartTurn:prompt=>prompts.push(prompt),
    beforeTurnComplete:async prompt=>{if(prompt==='compat-hold')await new Promise(resolve=>{release=resolve;});},
    onInterrupt:()=>{release?.();release=undefined;},closeSession:()=>{release?.();release=undefined;}})});
  assert(instance.port>0&&instance.port!==6767);
  const credential=(await readFile(path.join(instance.paseoHome,'local-credential'),'utf8')).trim();
  client=await connectClient({client:clientModule},`127.0.0.1:${instance.port}`,{localCredential:()=>credential,clientId:'switch-retry-oracle',connectTimeoutMs:10000});
  const idle=id=>until(()=>client.fetchAgent(id),result=>result.agent.status!=='running',15000);
  const entries=async id=>(await call(client.fetchAgentTimeline(id,{limit:0}))).entries;
  const summarize=async id=>{
   const timeline=await entries(id);
   const agent=(await call(client.fetchAgent(id))).agent;
   return {provider:agent.provider,markers:timeline.filter(row=>row.item.type==='provider_switch').map(row=>({from:row.item.fromProvider,to:row.item.toProvider})),
    prompts:timeline.filter(row=>row.item.type==='user_message').map(row=>({messageId:row.item.clientMessageId??row.item.messageId??null,provider:row.provider,text:row.item.text}))};
  };
  const created=await call(client.createAgent({provider:'claude',cwd:path.join(root,'project'),modeId:'bypassPermissions'}));
  await call(client.sendMessage(created.id,'source conversation',{messageId:'source'}));await idle(created.id);
  // The real manager commits/installs the target, with no first-turn admission.
  // This is the crash boundary the public retry must be able to recover.
  await instance.daemon.agentManager.switchAgentProvider(created.id,{toProvider:'codex',model:'committed-model',modeId:'bypassPermissions',prompt:'not admitted',messageId:'interrupted-switch'});
  const before=await summarize(created.id);
  const retry=await call(client.switchAgentProvider(created.id,{provider:'codex',model:'ignored-retry-model',modeId:'plan',text:'first accepted target text',messageId:'retry'}));await idle(created.id);
  const after=await summarize(created.id);
  const raw=JSON.stringify(prompts.at(-1));
  let rejected=false;try{await call(client.switchAgentProvider(created.id,{provider:'codex',text:'must reject',messageId:'not-empty'}));}catch(error){assert.equal(error.name,'AgentProviderSwitchError');rejected=true;}
  assert(rejected);assert.equal(before.markers.length,1);assert.equal(after.markers.length,1);
  const config=instance.daemon.agentManager.getAgent(created.id).config;
  const cases=[{name:'committed-empty-segment-retry',before,after,returnedProvider:retry.agent.provider,
   committedSettingsPreserved:config.model==='committed-model'&&config.modeId==='bypassPermissions',
   handoffContainsSource:raw.includes('source conversation'),handoffContainsMarker:raw.includes('Provider changed'),
   secondDirectSwitchRejected:rejected}];
  // Same-target queue dispatch uses the normal prompt plus chosen settings.
  const queued=await call(client.createAgent({provider:'codex',cwd:path.join(root,'project'),modeId:'bypassPermissions'}));
  await call(client.sendMessage(queued.id,'compat-hold',{messageId:'held'}));
  await call(client.switchAgentProvider(queued.id,{provider:'codex',model:'queued-model',modeId:'bypassPermissions',text:'ordinary target text',messageId:'same',activeTurnBehavior:'queue'}));
  await until(async()=>typeof release,value=>value==='function',5000);release();release=undefined;
  await until(()=>client.listAgentQueue(queued.id),queue=>queue.items.length===0,15000);await idle(queued.id);
  const queueConfig=instance.daemon.agentManager.getAgent(queued.id).config;
  const lastPrompt=JSON.stringify(prompts.at(-1));
  cases.push({name:'queued-same-target-fallback',state:await summarize(queued.id),
   settingsApplied:queueConfig.model==='queued-model',
   normalPrompt:lastPrompt.includes('ordinary target text')&&!lastPrompt.includes('chat_history'),queueEmpty:(await call(client.listAgentQueue(queued.id))).items.length===0});
  console.log(JSON.stringify({reference:'0.21.0',scope:'released daemon and SDK, empty committed segment and same-target queued delivery',external_models:false,cases}));
 } finally {await client?.close();await instance?.close();}
}
if(process.argv[2]==='--worker') {
 try{await worker(process.argv[3]);}catch(error){console.error(JSON.stringify({passed:false,phase:'worker',kind:error?.name??'Error',diagnostics:'redacted'}));process.exitCode=1;}
} else {
 const sandbox=await makeSandbox();
 try{
  await prepareProject(sandbox);
  const result=await runProcess(process.execPath,[fileURLToPath(import.meta.url),'--worker',sandbox.root],{sandbox,timeoutMs:60000});
  assert.equal(result.code,0,`isolated switch retry worker failed: ${result.stderr.trim()}`);
  const output=JSON.parse(result.stdout.trim());
  assert(output.cases.every(item=>item.name!=='committed-empty-segment-retry'||(item.committedSettingsPreserved&&item.handoffContainsSource&&!item.handoffContainsMarker&&item.secondDirectSwitchRejected)));
  assert(output.cases[1].normalPrompt&&output.cases[1].settingsApplied&&output.cases[1].queueEmpty,JSON.stringify(output.cases[1]));
  const text=JSON.stringify(output,null,2)+'\n';
  if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
  console.log(JSON.stringify({passed:true,cases:output.cases.length,credentials_in_evidence:false}));
 }finally{await sandbox.cleanup();}
}
