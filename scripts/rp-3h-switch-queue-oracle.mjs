#!/usr/bin/env node
// Drive the released v0.21 delivery engine and memory store. Offline only.
import assert from 'node:assert/strict';
import {pathToFileURL} from 'node:url';
import {readFile,writeFile} from 'node:fs/promises';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const load=name=>import(pathToFileURL(`${upstream}/server/dist/server/server/${name}`));
const {createMemoryAgentMessageQueueStore}=await load('agent/agent-messages/internal/memory-store.js');
const {createAgentMessageDelivery}=await load('agent/agent-messages/delivery.js');
const {toQueuedAgentMessagePayload}=await load('session/agent-queue-source.js');
const switchTo=provider=>({provider,model:null,modeId:null,thinkingOptionId:null,providerOptions:{}});
const definitions=[
 {name:'plain FIFO coalescing',messages:[{},{},{}]},
 {name:'switch alone between source and target prefixes',messages:[{},{},{providerSwitch:switchTo('pi')},{},{}]},
 {name:'first switch alone',messages:[{providerSwitch:{provider:'claude'}},{},{}]},
 {name:'successive switches each own a turn',messages:[{providerSwitch:switchTo('pi')},{providerSwitch:switchTo('codex')},{}]},
 {name:'same-provider switches retain explicit options',messages:[{providerSwitch:{provider:'pi',model:'offline',modeId:'plan',thinkingOptionId:null,providerOptions:{test:true}}},{providerSwitch:{provider:'pi'}},{}]},
 {name:'unset then explicit mode separates',messages:[{},{sessionMode:'plan'},{}]},
 {name:'same explicit mode and omitted mode coalesce',messages:[{sessionMode:'plan'},{},{sessionMode:'plan'},{}]},
 {name:'different explicit modes separate',messages:[{sessionMode:'plan'},{sessionMode:'default'},{},{sessionMode:'plan'}]},
 {name:'human commands travel alone',messages:[{},{text:' /help more'},{},{text:'/compact'},{}]},
 {name:'paths and slash alone are plain text',messages:[{text:'/tmp/build.log'},{text:'/'},{}]},
 {name:'agent slash text may coalesce',messages:[{},{text:'/help',source:{kind:'agent-message',agentId:'sender'}},{}]},
 {name:'switch and modes and commands preserve order',messages:[{sessionMode:'plan'},{providerSwitch:{provider:'pi'}},{sessionMode:'plan'},{text:'/help'},{sessionMode:'default'},{}]},
 {name:'switch held after rejection and explicitly retried',rejectFirst:true,messages:[{providerSwitch:switchTo('pi')},{},{}]},
 {name:'held switch prefix promoted without crossing boundary',held:true,messages:[{},{providerSwitch:switchTo('pi')},{},{}]},
];
const cases=[];
const settle=()=>new Promise(resolve=>setImmediate(resolve));
async function until(check) {for(let n=0;n<2000;n++){if(await check())return;await settle();}throw new Error('oracle did not settle');}
for(const definition of definitions){
 const store=createMemoryAgentMessageQueueStore();let running=true;let rejected=false;const attempts=[];const errors=[];
 const messages=definition.messages.map((message,index)=>({id:`m${index}`,text:`message ${index}`,...message}));
 for(const message of messages) await store.enqueue({recipientId:'fixture-agent',enqueuedAt:'2026-01-01T00:00:00.000Z',attachments:[],source:null,unarchive:false,clearPendingPermissions:false,urgency:null,held:definition.held??false,...message});
 const delivery=createAgentMessageDelivery({store,isRunning:()=>running,canSteer:()=>false,schedule:()=>()=>{},onError:error=>errors.push(error.name),dispatch:async request=>{
  const result={ids:[...request.messageIds],...(request.providerSwitch?{providerSwitch:request.providerSwitch}:{}),...(request.sessionMode!==undefined?{sessionMode:request.sessionMode}:{})};
  attempts.push(result);
  if(definition.rejectFirst&&!rejected){rejected=true;throw new Error('offline rejected turn start');}
  assert(request.admit());running=true;return 'turn_started';
 }});
 try {
  await delivery.start();await settle();
  const initial=(await store.listByRecipient('fixture-agent')).map(toQueuedAgentMessagePayload);
  const groups=[];let rejectionState;
  if(definition.held){
   const promoted=await delivery.promote('fixture-agent',messages.at(-1).id,'interrupt');
   assert.equal(promoted.status,'promoted');await promoted.dispatched;
  }
  for(let n=0;n<messages.length+2;n++){
   const before=await store.listByRecipient('fixture-agent');if(!before.length)break;
   if(definition.held&&n===0){
    // The promotion already dispatched the source prefix.
    groups.push(attempts[0]);
   }
   const previous=attempts.length;running=false;delivery.notifyTurnEnded('fixture-agent');
   await until(()=>attempts.length>previous);
   const attempted=attempts.at(-1);
   if(definition.rejectFirst&&n===0){
    await until(async()=>{const items=await store.listByRecipient('fixture-agent');return items.length===messages.length&&items.every(item=>item.held)&&items.every(item=>item.state==='queued');});
    rejectionState=(await store.listByRecipient('fixture-agent')).map(toQueuedAgentMessagePayload);
    const promotion=await delivery.promote('fixture-agent',messages[0].id,'interrupt');assert.equal(promotion.status,'promoted');
    await promotion.dispatched;
    groups.push(attempts.at(-1));
   } else {
    groups.push(attempted);
   }
   await until(async()=>!(await store.listByRecipient('fixture-agent')).some(item=>groups.at(-1).ids.includes(item.id)));
  }
  assert.equal((await store.listByRecipient('fixture-agent')).length,0);
  assert.equal(errors.length,definition.rejectFirst?1:0);
  assert.deepEqual(groups.flatMap(group=>group.ids),messages.map(message=>message.id));
  cases.push({name:definition.name,messages,initial,groups,...(rejectionState?{rejectionState}:{})});
 }finally{await delivery.close();}
}
const output={reference:'0.21.0',scope:'released delivery + memory queue: ordered switch/mode/command boundaries and rejection retention',external_models:false,cases};
const file=new URL('../tests/fixtures/rp-3h-v021/switch-queue-oracle.json',import.meta.url);
const text=JSON.stringify(output,null,2)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,groups:cases.reduce((count,entry)=>count+entry.groups.length,0),network:false}));
