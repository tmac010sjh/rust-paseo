// Keep the physical SDK connection, but send raw channel frames so a transport
// reconnect cannot turn a stale ID into a new subscription during the check.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {setTimeout as pause} from 'node:timers/promises';
import {create,until,messages} from './routes.mjs';

export async function linkScopes({instance,rpc,report}) {
  const failures = [];
  for (const kind of ['old','latest','manager']) {
    const peer = await instance(kind);
    try {
      const {client,info:{serverId:hostId,version}} = peer;
      const scopeId = randomUUID();
      const {id:agentId} = await create(peer);
      const frames = new Map();
      const stop = client.subscribeRawMessages(frame=>{
        if (frame.type!=='hosts.route.frame') return;
        const list = frames.get(frame.payload.subscriptionId);
        if (list) list.push(JSON.parse(frame.payload.data).message);
      });
      const send = (id,message)=>client.sendHostFrame(id,JSON.stringify({type:'session',message}));
      const open = async scope=>{
        const id = await client.openHostLink(scope);
        const list = [];
        frames.set(id,list);
        await client.sendHostFrame(id,JSON.stringify({type:'hello',clientType:'cli',clientId:randomUUID(),protocolVersion:1}));
        await until(()=>list.some(item=>item?.type==='status' && item.payload.serverId===hostId));
        return id;
      };
      const read = async (id,requestId)=>{
        await send(id,{type:'fetch_agent_request',requestId,agentId});
        await until(()=>frames.get(id).some(item=>item?.payload?.requestId===requestId && item.payload.agent?.id===agentId));
      };
      try {
        const ids = [await open(scopeId),await open(scopeId)];
        const control = await open(randomUUID());
        assert.equal(new Set([...ids,control]).size,3);
        for (const id of ids) await read(id,'before-close');
        await client.sendSessionMessageStrict({type:'hosts.route.close.request',scopeId});
        await client.listHosts();
        await read(control,'unrelated-scope');
        const messageIds = [];
        for (const id of ids) {
          const messageId = randomUUID();
          messageIds.push(messageId);
          await send(id,{type:'send_agent_message_request',agentId,messageId,requestId:'after-close',
            text:'scope-close-control',activeTurnBehavior:'queue'});
        }
        await read(control,'still-active');
        await pause(400);
        const staleResponses = ids.filter(id=>frames.get(id).some(item=>item?.payload?.requestId==='after-close')).length;
        const entries = (await messages(rpc).items(peer,agentId)).filter(item=>item.type==='user_message'||item.agentMessage).length;
        const queued = version==='0.18.2' ? undefined : (await rpc(peer,'scope-queue',{
          type:'agent.queue.sync.request',args:{agentId}})).snapshot.items.length;
        report.push({operation:'link-scope-close',hostId,version,agentId,routeIds:ids,requestId:'after-close',
          messageIds,controlReadable:true,staleResponses,entries,queued});
        if (staleResponses || entries || queued) failures.push(kind);
      } finally { stop(); }
    } finally { await peer.close(); }
  }
  assert.deepEqual(failures,[]);
}
