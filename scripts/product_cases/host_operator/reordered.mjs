// Real Rust manager and SDK. The controlled endpoint holds one reply so the
// order is deterministic without timing guesses or concurrent dial attempts.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {once} from 'node:events';
import path from 'node:path';
import {setTimeout as pause} from 'node:timers/promises';
import {assertEndpoint,withinDeadline} from '../../../tests/node_compat/harness.mjs';
import {connectClient,corpus} from '../../../tests/node_compat/oracle.mjs';

export async function reordered({manager,latest,old,rpc,report}) {
  const server = new old.ws.WebSocketServer({host:'127.0.0.1',port:0,path:'/ws'});
  await once(server,'listening');
  const password = randomUUID();
  const serverId = randomUUID();
  const agentId = 'custom-recipient';
  const info = {status:'server_info',version:'0.0.0',serverId,protocolVersion:1,
    permissions:['workspace.read','workspace.write'],features:{connectedHosts:true,hostMultiplexing:true,
      agentMessageProvenance:true,agentMessageBatching:true}};
  // The authenticated physical daemon supports qualified addresses but this
  // virtual session only supports unqualified provenance.
  const virtual = {...info,features:{connectedHosts:true,agentMessageProvenance:true}};
  const session = (type,payload) => ({type:'session',message:{type,payload}});
  const writes = [];
  let release,client,registration,lastWrite,publishStatus;
  const received = new Promise(resolve=>{ release=resolve; });
  server.on('connection',socket=>{
    const send = (type,payload) => socket.send(JSON.stringify(session(type,payload)));
    const frame = (type,payload) => send('hosts.route.frame',{
      subscriptionId:'test-link',binary:false,data:JSON.stringify(session(type,payload))});
    const found = requestId => frame('fetch_agent_response',{
      requestId,agent:{...corpus.agent,id:agentId},project:null,error:null});
    socket.on('error',()=>socket.close());
    socket.on('message',data=>{
      const outer = JSON.parse(data.toString());
      if (outer.type==='hello') {
        if (outer.auth?.password !== password || !outer.hostLink) return socket.close();
        return send('status',info);
      }
      const msg = outer.message;
      if (msg?.type==='hosts.link.open.request') {
        return send('hosts.link.open.response',{requestId:msg.requestId,routeId:'test-link'});
      }
      if (msg?.type !== 'hosts.route.frame.request' || msg.routeId !== 'test-link') return;
      const inner = JSON.parse(msg.data);
      if (inner.type==='hello') {
        publishStatus = status => frame('status',status);
        return publishStatus(virtual);
      }
      const request = inner.message;
      if (request?.agentId!==agentId) return;
      const {requestId} = request;
      if (request.type==='fetch_agent_request') {
        if (requestId==='prior') return release();
        if (requestId==='newer') {
          frame('fetch_agent_response',{requestId,agent:null,project:null,error:null});
          return found('prior');
        }
        return found(requestId);
      }
      if (request.type==='send_agent_message_request') {
        writes.push(requestId);
        lastWrite = {sourceAgentId:request.sourceAgentId,sourceAgentServerId:request.sourceAgentServerId,
          messageId:request.messageId,behavior:request.activeTurnBehavior};
        frame('send_agent_message_response',{requestId,agentId,accepted:true,error:null});
      }
    });
  });
  try {
    const endpoint = assertEndpoint('127.0.0.1:'+server.address().port);
    registration = await manager.client.addHost({connection:'ws://'+endpoint+'/ws?password='+password});
    await withinDeadline((async()=>{
      for (let n=0;n<100;n++) {
        const row=(await manager.client.listHosts()).hosts.find(h=>h.registrationId===registration.registrationId);
        if (row?.status==='online' && row.serverId===serverId) return;
        await pause(50);
      }
      assert.fail('controlled host unavailable');
    })(),7000);
    const scope = randomUUID();
    const routeId = await manager.client.openHostRoute(serverId,scope);
    const transportFactory = latest.client.createHostChannelTransport(manager.client,serverId,scope,routeId);
    client = await connectClient(latest,manager.daemon.endpoint,{transportFactory,clientId:scope,connectTimeoutMs:6000});
    const peer = {client,routeId,info:client.getLastServerInfoMessage()};
    assert.equal(peer.info.serverId,serverId);
    const fetch = requestId=>rpc(peer,requestId,{type:'fetch_agent_request',agentId});
    const send = requestId=>rpc(peer,requestId,{type:'send_agent_message_request',agentId,text:'offline'});
    const [prior,newer] = await Promise.all([fetch('prior'),withinDeadline(received,5000).then(()=>fetch('newer'))]);
    assert.equal(prior.agent.id,agentId);
    assert.equal(newer.agent,null);
    const result = await send('stale').then(()=> 'forwarded',err=>err.code);
    report.push({operation:'reordered-fetch',manager:manager.info.serverId,hostId:serverId,routeId,
      agentId,staleWrites:writes.length,code:result==='INVALID_REQUEST'?result:'unexpected'});
    assert.equal(result,'INVALID_REQUEST');
    assert.deepEqual(writes,[]);
    assert.equal((await fetch('fresh')).agent.id,agentId);
    assert.equal((await send('confirmed')).accepted,true);
    assert.deepEqual(writes,['confirmed']);
    assert.equal(peer.info.features.agentMessageProvenance,true);
    assert.notEqual(peer.info.features.agentMessageBatching,true);
    const source = await withinDeadline(manager.client.createAgent({provider:'claude',
      cwd:path.join(manager.sandbox.root,'project'),title:'qualified source'}),10000);
    const sourceAgentServerId = manager.info.serverId;
    await assert.rejects(rpc(peer,'no-batching',{type:'send_agent_message_request',agentId,
      sourceAgentId:source.id,sourceAgentServerId,messageId:randomUUID(),text:'must stay local'}),
      e=>e.code==='unsupported_capability');
    assert.equal(report.at(-1).rejectedBy,'manager');
    assert.equal(report.at(-1).missing,'agentMessageBatching');
    assert.equal((await fetch('after-refusal')).agent.id,agentId);
    assert.deepEqual(writes,['confirmed']);
    report.push({operation:'virtual-without-batching',manager:sourceAgentServerId,hostId:serverId,
      routeId,agentId,sourceAgentId:source.id,physicalBatching:true,virtualBatching:false,
      agentMessageProvenance:true,agentWrites:0,code:'unsupported_capability'});

    // A second ServerInfo on the same virtual channel replaces features and
    // invalidates prior lookups. A narrower grant must survive later refreshes.
    const change = async (features,permissions=info.permissions) => {
      const changed = new Promise(resolve=>{
        const stop = client.subscribeRawMessages(message=>{
          if (message.type!=='status'||message.payload.status!=='server_info') return;
          stop();
          resolve(message.payload);
        });
      });
      publishStatus({...info,features:{connectedHosts:true,...features},permissions});
      peer.info = await withinDeadline(changed,5000);
      assert.equal(peer.info.serverId,serverId);
      assert.equal(peer.info.features.hostMultiplexing,undefined);
    };
    const messageId = randomUUID();
    const origin = {sourceAgentId:source.id,sourceAgentServerId,messageId};
    const attempt = (requestId,activeTurnBehavior) => rpc(peer,requestId,{
      type:'send_agent_message_request',agentId,...origin,activeTurnBehavior,text:'controlled'});
    await change({agentMessageBatching:true});
    await assert.rejects(attempt('stale-confirmation','queue'),e=>e.code==='INVALID_REQUEST');
    await fetch('after-downgrade');
    await assert.rejects(attempt('no-provenance','queue'),e=>e.code==='unsupported_capability');
    assert.equal(report.at(-1).rejectedBy,'manager');
    assert.equal(report.at(-1).missing,'agentMessageProvenance');
    await change(info.features);
    await fetch('legacy-behavior');
    await assert.rejects(attempt('no-steer','steer'),e=>e.code==='unsupported_capability');
    assert.equal(report.at(-1).rejectedBy,'manager');
    assert.equal(report.at(-1).missing,'agentActiveTurnBehaviors');
    assert.deepEqual(writes,['confirmed']);
    assert.equal((await attempt('legacy-queue','queue')).accepted,true);
    assert.deepEqual(lastWrite,{...origin,behavior:undefined});
    await change(info.features,['workspace.read']);
    await change({...info.features,agentActiveTurnBehaviors:true});
    assert.deepEqual(peer.info.permissions,['workspace.read']);
    await fetch('still-readable');
    await assert.rejects(attempt('withdrawn-write','queue'),e=>e.code==='permission_denied');
    assert.deepEqual(writes,['confirmed','legacy-queue']);
    report.push({operation:'virtual-capability-refresh',manager:sourceAgentServerId,hostId:serverId,
      routeId,agentId,...origin,forwardedAgentRequests:['legacy-queue'],finalWrite:false,code:'ok'});
  } finally {
    try {
      await client?.close();
      if (registration) await manager.client.removeHost(registration.registrationId);
    } finally {
      for (const socket of server.clients) socket.terminate();
      await new Promise(resolve=>server.close(resolve));
    }
  }
}
