// Exercise the SDK's generic subscription release on both sides of a host
// channel. A successful ACK alone cannot prove that the old route is gone.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import path from 'node:path';
import {setTimeout as pause} from 'node:timers/promises';
import {connectClient} from '../../../tests/node_compat/oracle.mjs';
import {connection,create,messages,until} from './routes.mjs';

export async function releaseChannels({instance,latest,rpc,report}) {
  const failures = [];
  const dest = await instance('destination');
  try {
    const target = await connection(dest);
    for (const role of ['old','latest','manager']) {
      const origin = await instance(role);
      try {
        const other = await connectClient(latest,origin.daemon.endpoint,{
          ...origin.daemon.clientOptions,clientId:randomUUID()});
        const check = async (kind,peer,connection) => {
          const registration = connection && await origin.client.addHost({connection});
          try {
            if (registration) await until(async ()=>(await origin.client.listHosts()).hosts.some(h=>
              h.registrationId===registration.registrationId && h.serverId===peer.info.serverId && h.status==='online'),240,250);
            const result = await checkRelease({origin,other,peer,kind,latest,rpc});
            report.push(result);
            if (result.staleResponses || result.entries || result.queued || result.stalePrompts ||
              (kind==='qualified' && (result.providerPrompts!==1 || !result.freshOrigin))) failures.push([role,kind]);
          } finally { if (registration) await origin.client.removeHost(registration.registrationId); }
        };
        try {
          await check('link',origin);
          await check('route',dest,target);
          if (role==='manager') {
            const peer = await instance('observed-latest');
            try { await check('qualified',peer,await connection(peer)); }
            finally { await peer.close(); }
          }
        } finally { await other.close(); }
      } finally { await origin.close(); }
    }
  } finally { await dest.close(); }
  assert.deepEqual(failures,[]);
}

async function checkRelease({origin,other,peer,kind,latest,rpc}) {
  const link = kind==='link';
  const source = kind==='qualified'
    ? {sourceAgentId:(await create(origin)).id,sourceAgentServerId:origin.info.serverId} : undefined;
  const scope = randomUUID();
  const hostId = peer.info.serverId;
  const {id:agentId} = await create(peer);
  const manager = origin.client;
  const open = async () => {
    const routeId = link ? await manager.openHostLink(scope) : await manager.openHostRoute(hostId,scope);
    const transportFactory = latest.client.createHostChannelTransport(manager,hostId,scope,routeId,link);
    const client = await connectClient(latest,origin.daemon.endpoint,{clientId:scope,transportFactory,connectTimeoutMs:6000});
    return {client,routeId,info:client.getLastServerInfoMessage()};
  };
  const read = async (channel,requestId) => {
    assert.equal(channel.info.serverId,hostId);
    const found = await rpc(channel,requestId,{type:'fetch_agent_request',agentId});
    assert.equal(found.agent.id,agentId);
  };
  const first = await open();
  const staleRouteId = first.routeId;
  const release = async (client,requestId) => {
    const ack = await rpc({client,info:origin.info},requestId,{
      type:'subscription.release.request',subscriptionId:staleRouteId});
    assert.equal(ack.subscriptionId,staleRouteId);
  };
  const requestId = 'released-'+kind;
  const messageId = randomUUID();
  let staleResponses = 0;
  const stop = manager.subscribeRawMessages(frame=>{
    if (frame.type!=='hosts.route.frame'||frame.payload.subscriptionId!==staleRouteId) return;
    if (JSON.parse(frame.payload.data).message?.payload?.requestId===requestId) staleResponses++;
  });
  try {
    await release(other,'foreign-'+kind);
    await read(first,'survived-foreign-'+kind);
    await release(manager,'owned-'+kind);
    const next = await open();
    try {
      assert.notEqual(next.routeId,staleRouteId);
      await release(manager,'repeat-'+kind);
      // Probe a released ID directly so automatic SDK reconnect cannot replace it.
      await manager.sendHostFrame(staleRouteId,JSON.stringify({type:'session',message:{
        type:'send_agent_message_request',requestId,agentId,messageId,...source,text:'after-release',activeTurnBehavior:'queue'}}));
      await read(next,'survived-repeat-'+kind);
      await pause(350);
      const {items,send} = messages(rpc);
      const entries = (await items(peer,agentId)).length;
      let queued,stalePrompts,freshMessageId,providerPrompts,freshOrigin;
      // 0.18.2 predates agent.queue.sync.request.
      if (peer.info.version!=='0.18.2') {
        const queue = await rpc(peer,'queue-after-'+kind,{type:'agent.queue.sync.request',args:{agentId}});
        queued = queue.snapshot.items.length;
      }
      if (source) {
        freshMessageId = randomUUID();
        const sent = await send(next,'fresh-qualified',agentId,'after-reopen',{...source,messageId:freshMessageId});
        assert.equal(sent.accepted,true);
        assert.equal(sent.messageId,freshMessageId);
        const item = await until(async ()=>(await items(peer,agentId)).find(i=>i.callId==='paseo-agent-message:'+freshMessageId));
        assert.equal(item.agentMessage.sender.id,source.sourceAgentId);
        assert.equal(item.agentMessage.sender.serverId,source.sourceAgentServerId);
        const finished = await rpc(peer,'fresh-settled',{type:'wait_for_finish_request',agentId,timeoutMs:10000});
        assert.equal(finished.status,'idle');
        const prompts = await until(async () => {
          const log = await readFile(path.join(peer.sandbox.root,'node-peer.jsonl'),'utf8').catch(err=>{
            if (err.code==='ENOENT') return '';
            throw err;
          });
          const rows = log.split('\n').slice(0,-1).map(line=>JSON.parse(line)).filter(row=>row.kind==='prompt');
          return rows.some(row=>row.text.includes(freshMessageId)) && rows;
        });
        providerPrompts = prompts.length;
        stalePrompts = prompts.filter(row=>row.text.includes(messageId)||row.text.includes('after-release')).length;
        freshOrigin = prompts.some(row=>row.text.includes(freshMessageId) && row.text.includes('after-reopen') &&
          row.text.includes('source-agent-id="'+source.sourceAgentId+'"') &&
          row.text.includes('source-server-id="'+source.sourceAgentServerId+'"'));
      }
      return {operation:'release-channel',kind,caller:latest.versions.cli,manager:origin.info.serverId,
        version:origin.info.version,hostId,destinationVersion:peer.info.version,agentId,staleRouteId,
        routeId:next.routeId,requestId,messageId,foreignReleaseIgnored:true,repeatReleaseIgnored:true,
        ...source,freshMessageId,staleResponses,entries,queued,providerPrompts,stalePrompts,freshOrigin};
    } finally { await next.client.close(); }
  } finally { stop(); await first.client.close(); }
}
