// Control the inner hello independently from the real SDK managing the physical
// socket. The SDK normally opts in and supplies its own messageId on every send.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {connection,create,messages,until} from './routes.mjs';

export async function generatedReceipts({instance,rpc,report}) {
  const manager = await instance('manager');
  const mismatches = [];
  try {
    const address = {sourceAgentId:(await create(manager)).id,sourceAgentServerId:manager.info.serverId};
    for (const role of ['legacy-destination','latest','destination']) {
      const peer = await instance(role);
      try {
        const {registrationId} = await manager.client.addHost({connection:await connection(peer)});
        try {
          await until(async () => (await manager.client.listHosts()).hosts.some(row=>
            row.registrationId===registrationId && row.serverId===peer.info.serverId && row.status==='online'),240,250);
          for (const [optIn,requested] of [[false,'steer'],[false,'interrupt'],[true,'steer']]) {
            const result = await sendWithoutKey({manager,peer,address,rpc,optIn,requested,rust:role==='destination'});
            report.push(result);
            const expected = !optIn && requested==='steer' ? 'queue' : requested;
            if (result.behavior!==expected)
              mismatches.push([role,optIn,requested,'behavior']);
            if (role==='legacy-destination' ? result.receiptId!==undefined : result.receiptId!==result.messageId)
              mismatches.push([role,optIn,requested,'receipt']);
          }
        } finally { await manager.client.removeHost(registrationId); }
      } finally { await peer.close(); }
    }
  } finally { await manager.close(); }
  assert.deepEqual(mismatches,[]);
}

async function sendWithoutKey({manager,peer,address,rpc,optIn,requested,rust}) {
  const {serverId:hostId,version} = peer.info;
  const {id:agentId} = await create(peer);
  const routeId = await manager.client.openHostRoute(hostId,randomUUID());
  const frames = [];
  const stop = manager.client.subscribeRawMessages(({type,payload})=>{
    if (type==='hosts.route.frame' && payload.subscriptionId===routeId)
      frames.push(JSON.parse(payload.data).message);
  });
  const send = frame=>manager.client.sendHostFrame(routeId,JSON.stringify(frame));
  const requestId = 'generated-'+(optIn?'modern-':'legacy-')+requested;
  const request = {type:'send_agent_message_request',agentId,...address,text:requestId,activeTurnBehavior:requested};
  const call = async (requestId,fields={})=>{
    await send({type:'session',message:{...request,...fields,requestId}});
    const response = await until(()=>frames.find(frame=>frame?.payload?.requestId===requestId));
    assert.equal(response.type,'send_agent_message_response');
    assert.equal(response.payload.agentId,agentId);
    return response.payload;
  };
  try {
    await send({type:'hello',clientId:randomUUID(),clientType:'cli',protocolVersion:1,
      capabilities:optIn ? {agent_active_turn_behaviors:true} : {}});
    const info = await until(()=>frames.find(frame=>frame?.type==='status')?.payload);
    assert.equal(info.serverId,hostId);
    assert.equal(info.features.agentMessageProvenance,true);
    assert.equal(info.features.agentActiveTurnBehaviors,true);
    const receipt = await call(requestId);
    assert.equal(receipt.accepted,true);
    assert.equal(receipt.deliveryStatus,'queued');
    const inputs = async ()=>(await messages(rpc).items(peer,agentId)).filter(i=>i.type==='user_message'||i.agentMessage?.event==='message');
    const item = await until(async ()=>(await inputs())[0]);
    assert.equal(item.type,'tool_call');
    assert.equal(item.agentMessage.sender.id,address.sourceAgentId);
    assert.equal(item.agentMessage.sender.serverId,address.sourceAgentServerId);
    assert.equal(item.agentMessage.text,requestId);
    assert.match(item.callId,/^paseo-agent-message:.+$/);
    const messageId = item.callId.slice('paseo-agent-message:'.length);
    let retryAccepted;
    if (rust && receipt.messageId) {
      const retry = await call(requestId+'-retry',{messageId:receipt.messageId});
      assert.equal(retry.messageId,messageId);
      assert.equal(retry.accepted,true);
      retryAccepted = retry.accepted;
      const conflict = await call(requestId+'-conflict',{messageId,text:'changed'});
      assert.equal(conflict.accepted,false);
      assert.equal(conflict.messageId,undefined);
    }
    assert.equal((await inputs()).length,1);
    return {operation:'generated-receipt',requestId,hostId,version,routeId,agentId,...address,
      optIn,requested,behavior:receipt.activeTurnBehavior,messageId,receiptId:receipt.messageId,retryAccepted};
  } finally {
    stop();
    manager.client.closeHostRoute(routeId);
  }
}
