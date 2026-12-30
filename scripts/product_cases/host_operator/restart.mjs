// Re-authenticate against a fresh Rust process. The original receipt must be
// older than both the process and the bounded in-memory timeline tail.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {providerPrompts} from './qualified.mjs';
import {formatAgentMessage} from '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/agent-messages/envelope.js';
import {connection,create,referenceChannel,until} from './routes.mjs';

// Restart the destination first. Then restart the manager without updating
// its saved registration. Neither side should restore a channel or replay a write.
export async function routedRestart(args) {
  const {manager,peer,report} = args;
  const {registrationId,source} = await manager.client.addHost({connection:await connection(peer)});
  const scope = randomUUID();
  let channel;
  async function open(restartManager=false) {
    const stale = channel;
    if (restartManager) {
      const {pid} = manager.daemon;
      const {serverId} = manager.info;
      await manager.restart();
      assert.notEqual(manager.daemon.pid,pid);
      assert.equal(manager.info.serverId,serverId);
    }
    if (stale) {
      await until(()=>!stale.client.isConnected);
      await stale.client.close();
    }
    if (stale && !restartManager) {
      const updated = await manager.client.updateHost(registrationId,{connection:await connection(peer)});
      assert.equal(updated.serverId,peer.info.serverId);
      assert.deepEqual(updated.source,source);
    }
    await until(async ()=>{
      const {hosts} = await manager.client.listHosts();
      const saved = hosts.find(h=>h.registrationId===registrationId);
      assert.deepEqual(saved?.source,source);
      return saved?.status==='online' && saved.serverId===peer.info.serverId;
    },240,250);
    channel = await referenceChannel(args,scope);
    if (stale) {
      assert.notEqual(channel.routeId,stale.routeId);
      report.push({operation:'reopened-registration',manager:manager.info.serverId,registrationId,
        hostId:peer.info.serverId,routeId:channel.routeId,staleRouteId:stale.routeId,sourcePreserved:true,
        restarted:restartManager?'manager':'destination'});
    }
    return channel;
  }
  try { await restartReceipt({...args,open}); }
  finally {
    try { await channel?.client.close(); }
    finally { await manager.client.removeHost(registrationId); }
  }
}

export async function restartReceipt({peer, rpc, report, partial, manager, open=()=>peer}) {
  const recipient = await create(peer,'restart recipient');
  const origin = manager ?? peer;
  const author = await create(origin,'restart sender');
  const address = {sourceAgentId:author.id};
  if (manager) address.sourceAgentServerId = manager.info.serverId;
  const other = partial ? null : await create(origin,'other sender');
  let channel = await open();
  const agentId = recipient.id;
  const messageId = randomUUID();
  const text = partial ? 'human restart control' : 'agent restart test';
  const send = {type:'send_agent_message_request',agentId,messageId,text};
  if (!partial) Object.assign(send,address);
  const expected = !partial ? formatAgentMessage({id:messageId,text,
    source:{kind:'agent-message',agentId:author.id,serverId:address.sourceAgentServerId,
      title:manager ? undefined : author.title}}) : text;
  const page = direction => rpc(peer,'projection-restart-'+randomUUID(),{
    type:'fetch_agent_timeline_request',agentId,projection:'canonical',direction,limit:1});
  async function checkReceipt() {
    const first = await page('after');
    assert.equal(first.agentId,agentId);
    assert.equal(first.entries[0].seqStart,1);
    const item = first.entries[0].item;
    if (!partial) {
      assert.equal(item.type,'tool_call');
      assert.equal(item.callId,'paseo-agent-message:'+messageId);
      assert.equal(item.agentMessage.sender.id,author.id);
      assert.equal(item.agentMessage.sender.serverId,address.sourceAgentServerId);
      assert.equal(item.agentMessage.text,text);
      assert.equal(first.agent.lastUserMessageAt ?? null,recipient.lastUserMessageAt ?? null);
    } else {
      assert.equal(item.type,'user_message');
      assert.equal(item.clientMessageId,messageId);
      assert.equal(item.text,text);
    }
    return first.window.maxSeq;
  }
  async function replay(stage) {
    const head = await checkReceipt();
    const matched = await rpc(channel,stage+'-retry',send);
    assert.equal(matched.agentId,agentId);
    assert.equal(matched.accepted,true);
    assert.equal(matched.messageId,messageId);
    const conflict = await rpc(channel,stage+'-conflict',{...send,text:'changed'});
    assert.equal(conflict.accepted,false);
    assert.equal(conflict.messageId,undefined);
    if (!partial) {
      const human = await rpc(channel,stage+'-human',{type:send.type,agentId,messageId,text});
      assert.equal(human.accepted,false);
      const swapped = await rpc(channel,stage+'-sender',{...send,sourceAgentId:other.id});
      assert.equal(swapped.accepted,false);
      assert.equal(swapped.messageId,undefined);
    } else {
      // The same key and body already have a durable human receipt. Missing
      // provenance must still fail before a receipt can acknowledge the RPC.
      await assert.rejects(rpc(channel,stage+'-unsupported',{...send,...address}),
        error=>error.code==='unsupported_capability');
    }
    if (stage===(manager?'both':'cold')) {
      const retired = await rpc(origin,'archive-restart-source',{type:'close_items_request',agentIds:[author.id]});
      assert(retired.agents[0].archivedAt);
      await assert.rejects(rpc(channel,'retired-restart',{...send,...address}),e=>e.code==='permission_denied');
    }
    assert.equal((await page('tail')).window.maxSeq,head);
    const prompts = await providerPrompts(peer);
    assert.equal(prompts.length,1);
    assert.equal(prompts[0].text,expected);
    return head;
  }
  try {
    assert.equal((await rpc(channel,'initial-restart',send)).accepted,true);
  } catch (error) {
    if (error.code!=='unsupported_capability') throw error;
    // A refusal before the first send cannot be evidence about cold receipts.
    // Check the still-live channel, then read the independent destination.
    const fetched = await rpc(channel,'after-refusal',{type:'fetch_agent_request',agentId});
    const timeline = await page('tail');
    const queue = await rpc(peer,'after-refusal-queue',{type:'agent.queue.sync.request',args:{agentId}});
    const prompts = await providerPrompts(peer);
    assert.equal(fetched.agent.id,agentId);
    assert.equal(timeline.agentId,agentId);
    assert.equal(timeline.agent.lastUserMessageAt ?? null,recipient.lastUserMessageAt ?? null);
    assert.equal(timeline.entries.length,0);
    assert.equal(queue.sync.mode,'snapshot');
    assert.equal(queue.snapshot.items.length,0);
    assert.equal(prompts.length,0);
    report.push({operation:'refusal-before-restart',requestId:'initial-restart',
      hostId:peer.info.serverId,version:peer.info.version,routeId:channel.routeId,
      agentId,messageId,...address,entries:timeline.entries.length,queued:queue.snapshot.items.length,
      providerPrompts:prompts.length,lastUserUnchanged:true,restarted:false,code:error.code});
    throw error;
  }
  const finished = await rpc(peer,'wait-restart',{type:'wait_for_finish_request',agentId,timeoutMs:10000});
  assert.equal(finished.status,'idle');
  assert.equal(finished.final.id,agentId);
  const before = await replay('hot');
  // 35 * 30 KiB exceeds HISTORY_BYTES (1 MiB). Use the normal plugin RPC,
  // staying below the compact event budget, without editing the home on disk.
  const padding = 'x'.repeat(30*1024);
  for (let n=1;n<=35;n++) {
    const result = await rpc(peer,'projection-padding-'+n,{type:'agent.timeline.append.request',agentId,
      item:{type:'plugin',id:'pad-'+n,kind:'test',version:1,data:{padding}}});
    assert.equal(result.seq,before+n);
  }
  const tail = await page('tail');
  assert.equal(tail.entries[0].item.data.padding.length,padding.length);
  const hostId = peer.info.serverId;
  const pid = peer.daemon.pid;
  await peer.restart();
  assert.notEqual(peer.daemon.pid,pid);
  assert.equal(peer.info.serverId,hostId);
  channel = await open();
  assert.equal(await replay('cold'),before+35);
  if (manager) {
    channel = await open(true);
    assert.equal(await replay('both'),before+35);
  }
  report.push({operation:manager?'routed-durable-restart':'durable-restart',hostId,agentId,messageId,
    routeId:channel.routeId,...(partial ? {humanControl:true} : address),
    version:peer.info.version,providerPrompts:1,paddingBytes:padding.length*35,
    restarted:manager?['destination','manager']:['destination'],code:'ok'});
}
