#!/usr/bin/env node
// Rust starts the seeded random-loopback server. The token exists on stdin only.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
import {assertEndpoint, withinDeadline} from '../tests/node_compat/harness.mjs';
import {connectClient} from '../tests/node_compat/oracle.mjs';
let input='';for await(const chunk of process.stdin)input+=chunk;
const {endpoint,token,parent,gate}=JSON.parse(input);assertEndpoint(endpoint);
const latest='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/cli';
const require=createRequire(`${latest}/package.json`),{WebSocket}=require('ws');
const sockets=[];
async function peer(modern,projected,cap=true){
 const socket=new WebSocket(`ws://${endpoint}/ws`),inbox=[],waiters=new Set();
 const wait=p=>withinDeadline(new Promise(resolve=>{const old=inbox.find(p);if(old)resolve(old);else waiters.add({p,resolve});}),10000);
 socket.on('message',data=>{const frame=JSON.parse(String(data));if(frame.type!=='session')return;inbox.push(frame.message);for(const w of waiters)if(w.p(frame.message)){waiters.delete(w);w.resolve(frame.message);}});
 await new Promise((resolve,reject)=>{socket.once('open',resolve);socket.once('error',reject);});
 socket.send(JSON.stringify({type:'hello',clientId:`child-live-${modern}-${projected}-${cap}`,clientType:'cli',protocolVersion:1,auth:{kind:'localCredential',token},capabilities:{owned_subscriptions:modern,provider_subagents:cap,projected_subagent_timeline:projected}}));
 const status=await wait(m=>m.type==='status');assert.notEqual(status.payload.features.providerSubagents,true);assert.notEqual(status.payload.features.projectedSubagentTimeline,true);
 const send=message=>socket.send(JSON.stringify({type:'session',message}));
 const call=async message=>{send(message);return wait(m=>m.payload?.requestId===message.requestId);};
 const result={socket,inbox,wait,send,call};sockets.push(result);return result;
}
let phase='connect';
try{
 const modern=await peer(true,true),legacy=await peer(false,true),old=await peer(false,false),none=await peer(false,true,false);
 phase='subscribe';
 const owners=[];
 for(const id of ['owner-a','owner-b']){
  const ack=await modern.call({type:'session.events.set_subscription.request',requestId:id,events:['agent.provider_subagents.update']});
  assert.equal(ack.type,'session.events.set_subscription.response');owners.push(ack.payload.subscriptionId);
 }
 phase='send';
 const sent=await modern.call({type:'send_agent_message_request',requestId:'start-child',agentId:parent,messageId:'start-child',text:'offline child lifecycle'});
 assert.equal(sent.payload.accepted,true);
 phase='native-upsert-and-prompt';
 for(const id of owners){
  const declared=await modern.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===id&&m.payload.kind==='upsert');
  assert.equal(declared.payload.subagent.id,'child');assert.equal(declared.payload.subagent.status,'running');
  const prompt=await modern.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===id&&m.payload.kind==='timeline');
  assert.equal(prompt.payload.item.text,'read local fixtures');assert.equal(prompt.payload.seq,1);
  await modern.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===id&&m.payload.subagent?.subtitle==='Explore · 1k tokens');
 }
 await legacy.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subagent?.subtitle==='Explore · 1k tokens');
 await old.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subagent?.subtitle==='Explore · 1k tokens');
 await legacy.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.kind==='timeline');
 await old.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.kind==='upsert');
 phase='list-and-page';
 const list=await modern.call({type:'agent.provider_subagents.list.request',requestId:'native-list',parentAgentId:parent});
 assert.equal(list.payload.subagents.length,1);assert.equal(list.payload.subagents[0].id,'child');
 assert.equal(list.payload.subagents[0].subtitle,'Explore · 1k tokens');
 const page=await modern.call({type:'agent.provider_subagents.timeline.get.request',requestId:'native-page',parentAgentId:parent,subagentId:'child'});
 assert.equal(page.payload.rows[0].item.text,'read local fixtures');
 phase='release';
 const released=await modern.call({type:'subscription.release.request',requestId:'release-a',subscriptionId:owners[0]});
 assert.equal(released.type,'subscription.release.response');
 const boundary=modern.inbox.length;
 phase='native-completion';
 await writeFile(gate,'complete\n',{mode:0o600});
 await modern.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===owners[1]&&m.payload.subagent?.status==='completed');
 await legacy.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subagent?.status==='completed');
 await old.wait(m=>m.type==='agent.provider_subagents.update'&&m.payload.subagent?.status==='completed');
 // RPC response fences delivery already enqueued by the same writer; no arbitrary sleep.
 const final=await modern.call({type:'agent.provider_subagents.list.request',requestId:'final-list',parentAgentId:parent});
 assert.equal(final.payload.subagents[0].status,'completed');
 assert.equal(final.payload.subagents[0].subtitle,'Explore · 2k tokens');
 for(const p of [none,old,legacy])await p.call({type:'agent.provider_subagents.list.request',requestId:'barrier',parentAgentId:parent});
 const subtitles=(p,id)=>p.inbox.filter(m=>m.type==='agent.provider_subagents.update'&&m.payload.kind==='upsert'&&m.payload.subagent?.status==='running'&&typeof m.payload.subagent?.subtitle==='string'&&(id===undefined||m.payload.subscriptionId===id)).map(m=>m.payload.subagent.subtitle);
 const finalUsage=modern.inbox.findIndex(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===owners[1]&&m.payload.subagent?.status==='running'&&m.payload.subagent?.subtitle==='Explore · 2k tokens');
 const terminalStatus=modern.inbox.findIndex(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===owners[1]&&m.payload.subagent?.status==='completed');
 assert(finalUsage>=boundary&&finalUsage<terminalStatus);
 assert.deepEqual(subtitles(modern,owners[0]),['Explore · 1k tokens']);
 assert.deepEqual(subtitles(modern,owners[1]),['Explore · 1k tokens','Explore · 2k tokens']);
 for(const p of [old,legacy])assert.deepEqual(subtitles(p),['Explore · 1k tokens','Explore · 2k tokens']);
 assert(!modern.inbox.slice(boundary).some(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===owners[0]));
 assert(!none.inbox.some(m=>m.type==='agent.provider_subagents.update'));
 assert(!old.inbox.some(m=>m.type==='agent.provider_subagents.update'&&m.payload.kind==='timeline'));
 const childItems=modern.inbox.filter(m=>m.type==='agent.provider_subagents.update'&&m.payload.subscriptionId===owners[1]&&m.payload.kind==='timeline').map(m=>m.payload.item);
 assert.equal(childItems.filter(i=>i.type==='assistant_message'&&i.text==='child final').length,1);
 assert.equal(childItems.filter(i=>i.type==='reasoning'&&i.text==='child reasoning').length,1);
 assert.equal(childItems.filter(i=>i.type==='assistant_message'&&i.text===' child report ').length,1);
 const readCalls=childItems.filter(i=>i.type==='tool_call'&&i.callId==='read');
 assert.deepEqual(readCalls.map(i=>i.status),['running','running','completed']);
 assert.equal(readCalls[2].detail.content,'first\nsecond');assert.equal(readCalls[2].detail.offset,7);
 const editCalls=childItems.filter(i=>i.type==='tool_call'&&i.callId==='edit');
 assert.deepEqual(editCalls.map(i=>i.status),['running','running','completed']);
 assert.deepEqual(editCalls[0].detail,{type:'edit',filePath:''});
 assert.deepEqual(editCalls[1].detail,{type:'edit',filePath:'/offline/edit.txt',oldString:'old\n',newString:'new\n'});
 const editDetail={type:'edit',filePath:'/offline/edit.txt',oldString:'old\n',newString:'new\n',unifiedDiff:'@@ fixture'};
 assert.deepEqual(editCalls[2].detail,editDetail);
 const writeCalls=childItems.filter(i=>i.type==='tool_call'&&i.callId==='write');
 assert.deepEqual(writeCalls.map(i=>i.status),['running','completed']);
 const writeDetail={type:'write',filePath:'/offline/new.txt',content:'created\n'};
 for(const item of writeCalls)assert.deepEqual(item.detail,writeDetail);
 const specialized=[
  ['grep',{type:'search',query:'fixture',toolName:'grep',content:'fixture match',filePaths:['/offline/a.txt'],numFiles:1,numMatches:2,mode:'content'}],
  ['glob',{type:'search',query:'*.txt',toolName:'glob',filePaths:['/offline/a.txt'],numFiles:1,durationMs:0.5,truncated:false}],
  ['web',{type:'search',query:'fixture docs',toolName:'web_search',webResults:[{title:'Fixture',url:'https://offline.invalid/doc'}],annotations:['offline annotation'],durationSeconds:0.25}],
  ['fetch',{type:'fetch',url:'https://offline.invalid/input',prompt:'fixture summary',result:'offline fetch result',code:200,codeText:'OK',bytes:12,durationMs:1.5}],
 ];
 for(const [id,detail]of specialized){
  const cards=childItems.filter(i=>i.type==='tool_call'&&i.callId===id);
  assert.deepEqual(cards.map(i=>i.status),['grep','fetch'].includes(id)?['running','running','completed']:['running','completed']);
  assert.deepEqual(cards.at(-1).detail,detail);
 }
 for(const id of ['grep','fetch']){
  const loading=childItems.find(i=>i.callId===id);
  assert.deepEqual(loading.detail,id==='grep'?{type:'search',query:'',toolName:'grep'}:{type:'fetch',url:''});
 }
 assert(!childItems.some(i=>i.callId==='handback'||i.text==='filtered shell text'));
 const finalPage=await modern.call({type:'agent.provider_subagents.timeline.get.request',requestId:'completed-page',parentAgentId:parent,subagentId:'child'});
 const finalItems=finalPage.payload.rows.map(r=>r.item);
 assert.equal(finalItems.filter(i=>i.type==='tool_call'&&i.callId==='read').length,1);
 assert.equal(finalItems.find(i=>i.callId==='read').status,'completed');
 assert.equal(finalItems.find(i=>i.callId==='read').detail.content,'first\nsecond');
 for(const [id,detail]of [['edit',editDetail],['write',writeDetail],...specialized]){
  const cards=finalItems.filter(i=>i.type==='tool_call'&&i.callId===id);
  assert.equal(cards.length,1);assert.equal(cards[0].status,'completed');assert.deepEqual(cards[0].detail,detail);
 }
 assert(finalItems.some(i=>i.type==='assistant_message'&&i.text==='child final'));
 assert(finalItems.some(i=>i.type==='reasoning'&&i.text==='child reasoning'));
 assert(finalItems.some(i=>i.type==='assistant_message'&&i.text===' child report '));
 assert(!finalItems.some(i=>i.callId==='handback'||i.text==='filtered shell text'));
 phase='feature-guards';
 const sdkResults=[];
 for(const [version,root]of [['0.21.0',latest],['0.18.2','/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli']]){
  const req=createRequire(`${root}/package.json`),reference={client:await import(pathToFileURL(req.resolve('@getpaseo/client/node')))};
  const sdk=await connectClient(reference,endpoint,{localCredential:()=>token});
  try{const listed=await sdk.listProviderSubagents(parent);assert.equal(listed.subagents[0].status,'completed');assert.equal(listed.subagents[0].subtitle,'Explore · 2k tokens');await assert.rejects(sdk.fetchProviderSubagentTimeline(parent,'child'),/Update the host/);sdkResults.push({version,list:true,progressSubtitle:true,featureGuard:true});}finally{await sdk.close();}
 }
 console.log(JSON.stringify({passed:true,owners:2,legacyCapabilities:3,nativeTaskProtocol:true,progressSubtitle:true,subtitleDeduplication:true,notificationUsageBeforeStatus:true,sidechainCanonicalAlias:true,sidechainText:true,sidechainReasoning:true,sidechainTools:true,sidechainEdit:true,sidechainWrite:true,sidechainSearch:true,sidechainFetch:true,sidechainHandback:true,sidechainProjectedPage:true,releaseFence:true,wireTimeline:true,sdks:sdkResults,external_models:false,production_access:false,network:'random loopback only'}));
}catch(error){
 console.log(JSON.stringify({passed:false,phase,errorType:error.name,operator:error.operator??null,external_models:false,production_access:false}));
 process.exitCode=1;
}finally{for(const peer of sockets)peer.socket.terminate();}
