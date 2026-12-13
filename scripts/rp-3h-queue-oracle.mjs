#!/usr/bin/env node
// Deterministic upstream queue store + sync backend. No daemon, FS, network, model.
import assert from 'node:assert/strict';
import {pathToFileURL} from 'node:url';
import {readFile,writeFile} from 'node:fs/promises';
const upstream='/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const load=name=>import(pathToFileURL(`${upstream}/server/dist/server/server/${name}`));
const {createMemoryAgentMessageQueueStore}=await load('agent/agent-messages/internal/memory-store.js');
const {createAgentQueueBackend,toQueuedAgentMessagePayload}=await load('session/agent-queue-source.js');
const store=createMemoryAgentMessageQueueStore();let held=false;let notify;
const backend=createAgentQueueBackend({agentMessages:{list:async id=>({held,items:await store.listByRecipient(id)}),onChange:f=>{notify=f;return ()=>{};}}});
const detach=backend.subscribe({agentId:'fixture-agent'},()=>{});
let cursor;const cases=[];
const ops=[{op:'sync'},...['first','second','third'].map(id=>({op:'enqueue',id})),{op:'sync'},
 {op:'hold'},{op:'sync'},{op:'promote',id:'second'},{op:'sync'},
 {op:'withdraw',id:'third'},{op:'claim'},{op:'withdraw',id:'first'},{op:'promote',id:'first'},
 {op:'complete',id:'first'},{op:'sync'},{op:'retry',id:'second'},{op:'sync'},
 {op:'resume'},{op:'sync'},{op:'withdraw',id:'second'},{op:'sync'},
 {op:'withdraw',id:'absent'},{op:'promote',id:'absent'},{op:'future'},{op:'epoch'},{op:'sync'}];
for(const op of ops){
 let result=null;
 switch(op.op){
 case 'sync':case 'future':case 'epoch':{
  const request=op.op==='sync'?cursor:op.op==='future'?{epoch:cursor.epoch,afterSeq:9999}:{epoch:'old-epoch',afterSeq:0};
  const value=await backend.read({agentId:'fixture-agent'},request);
  const {mode,epoch,headSeq,reason,snapshot,delta}=value;
  cursor={epoch,afterSeq:headSeq};
  result={sync:{mode,epoch:'EPOCH',headSeq,...(reason?{reason}:{})},...(snapshot?{snapshot}:{delta}),error:null};break;
 }
 case 'enqueue':await store.enqueue({recipientId:'fixture-agent',id:op.id,enqueuedAt:'2026-01-01T00:00:00.000Z',text:op.id,attachments:[],source:null,unarchive:false,clearPendingPermissions:false,urgency:null,held:false});break;
 case 'hold':await store.markHeld('fixture-agent');held=true;break;
 case 'resume':await store.clearHeld('fixture-agent');held=false;break;
 case 'promote':{const r=await store.promote('fixture-agent',op.id,'interrupt');if(r.status==='promoted'){held=false;result={ids:r.promoted.map(i=>i.id)};}else result={reason:r.status};break;}
 case 'withdraw':{const r=await store.withdraw('fixture-agent',op.id);result=r.status==='withdrawn'?{withdrawn:true,item:toQueuedAgentMessagePayload(r.item),reason:null,error:null}:{withdrawn:false,item:null,reason:r.status,error:null};break;}
 case 'claim':{const items=(await store.listByRecipient('fixture-agent')).filter(i=>!i.held&&i.state==='queued');result={ids:(await store.markDispatching('fixture-agent',items.map(i=>i.id),'2026-01-01T00:00:00.000Z')).map(i=>i.id)};break;}
 case 'complete':await store.remove('fixture-agent',[op.id]);break;
 case 'retry':await store.revertDispatching('fixture-agent',[op.id]);await store.markHeld('fixture-agent');held=true;break;
 }
 if(!['sync','future','epoch'].includes(op.op)){notify('fixture-agent');await backend.flush({agentId:'fixture-agent'});}
 // Node's callback takes an id, not the backend's args object.
 const items=(await store.listByRecipient('fixture-agent')).map(toQueuedAgentMessagePayload);
 cases.push({operation:op,result,items});
}
detach();backend.close();
const out={reference:'0.21.0',scope:'offline queue transitions and versioned sync',cases};
const file=new URL('../tests/fixtures/rp-3h-v021/queue-oracle.json',import.meta.url);
const text=JSON.stringify(out,null,2)+'\n';
if(process.argv.includes('--write'))await writeFile(file,text);else assert.equal(await readFile(file,'utf8'),text);
console.log(JSON.stringify({passed:true,cases:cases.length,network:false}));
