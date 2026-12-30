// Observe admission separately from the send receipt. This compares delivery
// on real daemons, not a projection synthesized from a caller's request.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import path from 'node:path';
import {formatAgentMessage} from '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server/dist/server/server/agent/agent-messages/envelope.js';

// These two offline fixtures hold the initial human turn until an interrupt.
// Check the origin on each member of the released batch, including the steer
// which must stay queued on a provider without native steering.
export async function activeQualified({peer,channel,agentId,address,send,items,until,report,rust=false}) {
  const held = await send(channel,'origin-hold',agentId,'compat-hold');
  assert.equal(held.accepted,true);
  const inputs = async () => (await items(peer,agentId)).filter(i => i.type==='user_message' || i.agentMessage?.event==='message');
  await until(async () => (await inputs()).some(i=>i.text==='compat-hold'));
  const batch = [];
  for (const behavior of ['queue','steer','interrupt']) {
    const messageId = randomUUID();
    const text = 'via-host-'+behavior;
    const input = {...address,messageId,activeTurnBehavior:behavior};
    const sent = await send(channel,'origin-'+behavior,agentId,text,input);
    assert.equal(sent.accepted,true);
    assert.equal(sent.deliveryStatus,'queued');
    assert.equal(sent.activeTurnBehavior,behavior==='steer'?'queue':behavior);
    assert.equal(sent.messageId,messageId);
    if (behavior!=='interrupt') {
      assert.equal((await inputs()).length,1);
    }
    batch.push({text,messageId,input});
  }
  const rows = await until(async () => {
    const rows = await inputs();
    return rows.length >= 4 && rows;
  });
  assert.equal(rows.length,4);
  assert.equal(rows[0].type,'user_message');
  for (const [index,{text,messageId}] of batch.entries()) {
    const item = rows[index+1];
    assert.equal(item.type,'tool_call');
    assert.equal(item.callId,'paseo-agent-message:'+messageId);
    assert.equal(item.agentMessage.text,text);
    assert.equal(item.agentMessage.sender.id,address.sourceAgentId);
    assert.equal(item.agentMessage.sender.serverId,address.sourceAgentServerId);
  }
  report.push({operation:'qualified-active',hostId:peer.info.serverId,version:peer.info.version,
    agentId,routeId:channel.routeId,...address,delivered:batch.map(i=>i.messageId),code:'ok'});
  if (!rust) return;
  const source = {kind:'agent-message',agentId:address.sourceAgentId,serverId:address.sourceAgentServerId};
  const expected = batch.map(({text,messageId:id})=>formatAgentMessage({id,text,source})).join('\n\n');
  const ids = batch.map(i=>i.messageId);
  await assertPrompts(peer,until,[expected],ids);
  return async restored => {
    assert.notEqual(restored.routeId,channel.routeId);
    for (const {text,messageId,input} of batch) {
      const retry = await send(restored,'replay-'+input.activeTurnBehavior,agentId,text,input);
      assert.equal(retry.accepted,true);
      assert.equal(retry.messageId,messageId);
    }
    assert.deepEqual(await inputs(),rows);
    await assertPrompts(peer,until,[expected],ids);
    report.push({operation:'active-reconnect-no-replay',hostId:peer.info.serverId,agentId,...address,
      routeId:restored.routeId,staleRouteId:channel.routeId,messageIds:ids,providerBatches:1,code:'ok'});
  };
}

export async function deliver({peer, channel, agentId, address, send, items, until, report, rust=false, otherSource}) {
  const requestId = rust ? 'qualified-rust' : 'qualified';
  const pending = [];
  for (const [suffix,text] of [['','qualified-message'],['-16k','x'.repeat(16384)]]) {
    const messageId = randomUUID();
    const callId = `paseo-agent-message:${messageId}`;
    const input = {...address,messageId};
    // The first delivery goes to an idle, newly created agent. Both SDKs
    // opt in to the new behavior. Only 0.18 defaults that first send to queue.
    if (!rust && suffix) input.activeTurnBehavior = 'steer';
    const message = {id:messageId,text,source:{kind:'agent-message',
      agentId:address.sourceAgentId,serverId:address.sourceAgentServerId}};
    const sent = await send(channel,requestId+suffix,agentId,text,input);
    assert.equal(sent.accepted,true);
    if (!rust) {
      assert.equal(sent.deliveryStatus,'queued');
      if (!suffix || peer.info.version === '0.18.2') {
        const expected = !suffix && peer.info.version === '0.18.2' ? 'queue' : 'steer';
        assert.equal(sent.activeTurnBehavior,expected);
      }
    }
    if (peer.info.version === '0.18.2') assert.equal(sent.messageId,undefined);
    else if (sent.deliveryStatus === 'queued' || sent.messageId !== undefined) assert.equal(sent.messageId,messageId);
    const item = await until(async () => (await items(peer,agentId)).find(i=>i.callId===callId));
    assert.equal(item.type,'tool_call');
    assert.equal(item.name,'agent_message');
    assert.equal(item.status,'completed');
    assert.equal(item.agentMessage.event,'message');
    assert.equal(item.agentMessage.text,text);
    assert.equal(item.agentMessage.sender.id,address.sourceAgentId);
    assert.equal(item.agentMessage.sender.serverId,address.sourceAgentServerId);
    if (rust) {
      // A retry is a new RPC for the same delivery, not a second provider turn.
      const again = await send(channel,'retry-'+sent.requestId,agentId,text,input);
      assert.equal(again.accepted,true);
      assert.equal(again.messageId,messageId);
      const changed = await send(channel,'conflict-'+sent.requestId,agentId,'different-input',input);
      assert.equal(changed.accepted,false);
      assert.equal(changed.messageId,undefined);
      if (otherSource) {
        // Both senders are valid on the same manager. Identity participates in
        // the fingerprint, so equal text cannot authorize a different sender.
        const swapped = await send(channel,'sender-conflict-'+sent.requestId,agentId,text,
          {...input,sourceAgentId:otherSource});
        assert.equal(swapped.accepted,false);
        assert.equal(swapped.messageId,undefined);
      }
    }
    pending.push({callId,expected:formatAgentMessage(message),input,text,suffix});
    report.push({operation:'qualified-message',hostId:peer.info.serverId,agentId,version:peer.info.version,
      routeId:channel.routeId,requestId:sent.requestId,...address,item:item.type,messageId,callId,
      bytes:Buffer.byteLength(text),receiptId:sent.messageId,
      requested:input.activeTurnBehavior ?? 'default',behavior:sent.activeTurnBehavior});
  }
  await assertOnce(peer,agentId,pending,items,until,rust);
  if (!rust) return;
  // Only replay known admissions, deliberately, on the new authenticated link.
  return async restored => {
    assert.notEqual(restored.routeId,channel.routeId);
    assert.equal(restored.info.serverId,peer.info.serverId);
    for (const {input,text,suffix} of pending) {
      const replay = await send(restored,'reconnect-'+requestId+suffix,agentId,text,input);
      assert.equal(replay.accepted,true);
      assert.equal(replay.messageId,input.messageId);
      const conflict = await send(restored,'reconnect-conflict-'+requestId+suffix,agentId,'different-input',input);
      assert.equal(conflict.accepted,false);
      assert.equal(conflict.messageId,undefined);
      const person = await send(restored,'person-conflict-'+requestId+suffix,agentId,text,
        {messageId:input.messageId,activeTurnBehavior:'steer'});
      assert.equal(person.accepted,false);
      assert.equal(person.messageId,undefined);
    }
    await assertOnce(peer,agentId,pending,items,until,rust);
    report.push({operation:'qualified-reconnect-no-replay',hostId:peer.info.serverId,agentId,...address,
      routeId:restored.routeId,staleRouteId:channel.routeId,code:'ok'});
  };
}

// Only read complete records from the offline process in the throwaway home.
// Never include raw prompts, CLI arguments or connection data in reports.
export async function providerPrompts(peer) {
  const raw = await readFile(path.join(peer.sandbox.root,'bin','peer.jsonl'),'utf8').catch(err=>{
    if (err.code==='ENOENT') return '';
    throw err;
  });
  return raw.split('\n').slice(0,-1).map(line=>JSON.parse(line)).filter(row=>row.kind==='prompt');
}

async function assertPrompts(peer,until,expected,ids) {
  const prompts = await until(async () => {
    const values = (await providerPrompts(peer)).map(row=>row.text);
    return expected.every(prompt=>values.includes(prompt)) && values;
  });
  // A duplicate in a different batch also counts as a second delivery.
  for (const id of ids) assert.equal(prompts.filter(p=>p.includes(id)).length,1);
}

async function assertOnce(peer,agentId,pending,items,until,rust) {
  if (rust) await assertPrompts(peer,until,pending.map(p=>p.expected),pending.map(p=>p.input.messageId));
  const delivered = (await items(peer,agentId)).filter(i=>i.agentMessage?.event==='message' || i.type==='user_message');
  // Use a fresh recipient: a preceding rejected alias, unqualified request,
  // duplicated send or disguised user row must not be visible here either.
  assert.deepEqual(delivered.map(i=>i.callId).sort(),pending.map(p=>p.callId).sort());
}
