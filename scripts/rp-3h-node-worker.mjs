#!/usr/bin/env node
// Real v0.21 daemon oracle, isolated HOME; no real model executables.
import assert from 'node:assert/strict';
import {pathToFileURL} from 'node:url';
let instance;
try {
 const [upstream,root]=process.argv.slice(2);
 assert(process.env.HOME===`${root}/home`);
 const load=name=>import(pathToFileURL(`${upstream}/server/dist/server/server/${name}`));
 const {createTestPaseoDaemon}=await load('test-utils/paseo-daemon.js');
 const {createTestAgentClients}=await load('test-utils/fake-agent-client.js');
 instance=await createTestPaseoDaemon({paseoHomeRoot:`${root}/node`,cleanup:false,
  listen:'127.0.0.1',listenPort:0,relayEnabled:false,hostnames:[],mcpEnabled:false,pluginsEnabled:false,
  auth:{},agentClients:createTestAgentClients(),providerCatalogRefreshTimeoutMs:1000});
 assert(instance.port>0&&instance.port!==6767);
 console.log(JSON.stringify({event:'listening',address:`127.0.0.1:${instance.port}`}));
 await new Promise(resolve=>{process.once('SIGTERM',resolve);process.once('SIGINT',resolve);});
 await instance.close();
} catch {await instance?.close(); process.stderr.write('isolated v021 Node worker failed\n');process.exitCode=1;}
