#!/usr/bin/env node
// Real v0.21 daemon oracle, isolated HOME; no real model executables.
import assert from 'node:assert/strict';
import {pathToFileURL} from 'node:url';
import {readFile} from 'node:fs/promises';
let instance;
try {
 const [upstream,root]=process.argv.slice(2);
 assert(process.env.HOME===`${root}/home`);
 const load=name=>import(pathToFileURL(`${upstream}/server/dist/server/server/${name}`));
 const {createTestPaseoDaemon}=await load('test-utils/paseo-daemon.js');
 const {createTestAgentClients,createTestAgentClient}=await load('test-utils/fake-agent-client.js');
 // Optional offline queue fixture. Hold only an explicit test prompt, then let
 // the fake provider's interrupt release it. Nothing invokes an external model.
 // Explicit switch fixture uses only the upstream in-memory fake clients.
 // Faults occur at session preparation and first-turn admission, on opposite
 // sides of the committed provider marker. No real provider is invoked.
 const switchFixture=process.argv[4]==='switch-fixture';
 const queueFixture=process.argv[4]==='queue-fixture'||switchFixture;
 let release;
 const fakeOptions=queueFixture?{
  ...(switchFixture?{
   beforeCreateSession:async config=>{if(config.model==='compat-reject-create')throw new Error('offline target creation rejected');},
   onStartTurn:prompt=>{const text=typeof prompt==='string'?prompt:prompt.filter(block=>block.type==='text').at(-1)?.text;if(text?.endsWith('compat-reject-first-turn'))throw new Error('offline target first turn rejected');},
  }:{}),
  beforeTurnComplete:async prompt=>{if(prompt==='compat-hold')await new Promise(resolve=>{release=resolve;});},
  onInterrupt:()=>{release?.();release=undefined;},
  closeSession:()=>{release?.();release=undefined;},
 }:{};
 const agentClients=createTestAgentClients(fakeOptions);
 // The released default factory supplies only claude/codex/opencode. Bind Pi
 // explicitly too so a switch can never fall through to a real executable.
 if(switchFixture)agentClients.pi=createTestAgentClient('pi',fakeOptions);
 let auth={};
 if(process.argv[4]==='password-fixture') {
  try {const document=JSON.parse(await readFile(`${root}/node/.paseo/config.json`,'utf8'));auth={password:document.daemon?.auth?.password};}
  catch(error) {if(error.code!=='ENOENT')throw new Error('invalid isolated password configuration');}
 }
 instance=await createTestPaseoDaemon({paseoHomeRoot:`${root}/node`,cleanup:false,
  listen:'127.0.0.1',listenPort:0,relayEnabled:false,hostnames:[],mcpEnabled:false,pluginsEnabled:false,
  auth,agentClients,providerCatalogRefreshTimeoutMs:1000});
 assert(instance.port>0&&instance.port!==6767);
 if(process.argv[4]==='content-fixture') {
  // Explicit isolated fixture ingestion; fake clients only, no model turn.
  const fixture=JSON.parse(await readFile(`${root}/content-fixture.json`,'utf8'));
  assert.equal(fixture.config.cwd,`${root}/project`);
  const manager=instance.daemon.agentManager;
  await manager.createAgent(fixture.config,fixture.agentId,{});
  await manager.timeline.append({agentId:fixture.agentId},fixture.entries);
 }
 console.log(JSON.stringify({event:'listening',address:`127.0.0.1:${instance.port}`}));
 await new Promise(resolve=>{process.once('SIGTERM',resolve);process.once('SIGINT',resolve);});
 await instance.close();
} catch {await instance?.close(); process.stderr.write('isolated v021 Node worker failed\n');process.exitCode=1;}
