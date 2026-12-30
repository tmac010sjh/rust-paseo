// The manager starts from its saved directory. Only the destination retains
// receipts. No process, channel or client is allowed to retry a send for us.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import path from 'node:path';
import {formatAgentMessage} from '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/agent-messages/envelope.js';
import {connection,create,messages,referenceChannel,until} from './routes.mjs';

export async function replayAcrossManagerRestart(args) {
  const {manager,peer,latest,cli,rpc,report} = args;
  assert.equal(peer.info.version, latest.versions.cli);
  const {serverId:sourceAgentServerId} = manager.info;
  const {serverId:hostId} = peer.info;
  assert.notEqual(sourceAgentServerId,hostId);
  const {id:sourceAgentId} = await create(manager);
  const {id:other} = await create(manager);
  const {id:agentId} = await create(peer);
  const {registrationId,source} = await manager.client.addHost({connection:await connection(peer)});
  const scope = randomUUID();
  const {send,items} = messages(rpc);
  const messageId = randomUUID();
  const input = {messageId,sourceAgentId,sourceAgentServerId};
  const text = 'single routed delivery';
  const expected = formatAgentMessage({id:messageId,text,source:{kind:'agent-message',
    agentId:sourceAgentId,serverId:sourceAgentServerId}});
  const open = async stage => {
    assert.equal(manager.info.serverId,sourceAgentServerId);
    await until(async () => {
      const directory = await manager.client.listHosts();
      assert.equal(directory.self.serverId,sourceAgentServerId);
      assert.equal(directory.hosts.length,1);
      const [entry] = directory.hosts;
      assert.equal(entry.registrationId,registrationId);
      assert.deepEqual(entry.source,source);
      return entry.status==='online';
    },240,250);
    const inspected = await cli(manager,null,['host','inspect',registrationId]);
    assert.equal(inspected.code,'ok');
    assert.equal(inspected.data.serverId,hostId);
    assert.equal(inspected.data.status,'online');
    const lookup = await rpc(manager,stage+'-sender',{type:'fetch_agent_request',agentId:sourceAgentId});
    assert.equal(lookup.agent.id,sourceAgentId);
    const channel = await referenceChannel(args,scope);
    try {
      assert.equal(channel.info.features.agentMessageProvenance,true);
      assert.equal(channel.info.features.agentMessageBatching,true);
      const target = await rpc(channel,stage+'-recipient',{type:'fetch_agent_request',agentId});
      assert.equal(target.agent.id,agentId);
      return channel;
    } catch (error) { await channel.client.close(); throw error; }
  };
  async function assertDeliveredOnce(stage) {
    const finished = await rpc(peer,stage+'-settled',{type:'wait_for_finish_request',agentId,timeoutMs:10000});
    assert.equal(finished.final.id,agentId);
    assert.equal(finished.status,'idle');
    const inputs = (await items(peer,agentId)).filter(i=>i.agentMessage?.event==='message'||i.type==='user_message');
    assert.equal(inputs.length,1);
    const [item] = inputs;
    assert.equal(item.callId,'paseo-agent-message:'+messageId);
    assert.equal(item.agentMessage.sender.id,sourceAgentId);
    assert.equal(item.agentMessage.sender.serverId,sourceAgentServerId);
    assert.equal(item.agentMessage.text,text);
    const log = await until(async () => {
      try {
        const raw = await readFile(path.join(peer.sandbox.root,'node-peer.jsonl'),'utf8');
        return raw.endsWith('\n') && raw;
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
        return false;
      }
    });
    const prompts = log.trim().split('\n').map(line=>JSON.parse(line)).filter(row=>row.kind==='prompt');
    assert.equal(prompts.length,1);
    assert.equal(prompts[0].text,expected);
  }
  const first = await open('before');
  try {
    const receipt = await send(first,'initial-manager',agentId,text,input);
    assert.equal(receipt.accepted,true);
    assert.equal(receipt.messageId,messageId);
    await until(async () => (await items(peer,agentId)).some(i=>i.agentMessage?.text===text));
    await assertDeliveredOnce('before');
    const pid = manager.daemon.pid;
    await manager.restart();
    assert.notEqual(manager.daemon.pid,pid);
    await until(()=> !first.client.isConnected);
  } finally { await first.client.close(); }
  const restored = await open('after');
  try {
    assert.notEqual(restored.routeId,first.routeId);
    const replay = await send(restored,'retry-manager',agentId,text,input);
    assert.equal(replay.agentId,agentId);
    assert.equal(replay.accepted,true);
    if (replay.messageId!==undefined) assert.equal(replay.messageId,messageId);
    for (const [stage,body,fields] of [['changed',text+'!',input],['swapped',text,{...input,sourceAgentId:other}]]) {
      const denied = await send(restored,stage+'-manager',agentId,body,fields);
      assert.equal(denied.agentId,agentId);
      assert.equal(denied.accepted,false);
      assert.equal(denied.messageId,undefined);
    }
    // An existing destination receipt cannot authorize a retired sender.
    const archived = await rpc(manager,'retire-manager-source',{type:'close_items_request',agentIds:[sourceAgentId]});
    assert.equal(archived.agents[0].agentId,sourceAgentId);
    assert(archived.agents[0].archivedAt);
    await assert.rejects(send(restored,'retired-manager-retry',agentId,text,input),
      error=>error.code==='permission_denied');
    await assertDeliveredOnce('after');
    report.push({operation:'manager-restart',hostId,registrationId,agentId,...input,staleRouteId:first.routeId,
      routeId:restored.routeId,providerPrompts:1,sourcePreserved:true,conflictsRejected:2,code:'ok'});
  } finally {
    await restored.client.close();
    await manager.client.removeHost(registrationId);
  }
}
