// Real SDK virtual sockets over the managing daemon, never a direct fallback.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import {activeQualified,deliver,providerPrompts} from './qualified.mjs';
import path from 'node:path';
import {setTimeout as pause} from 'node:timers/promises';
import {connectClient} from '../../../tests/node_compat/oracle.mjs';
import {withinDeadline} from '../../../tests/node_compat/harness.mjs';

export async function until(test, attempts=100, intervalMs=100) {
  for (let n = 0; n < attempts; ++n) {
    const result = await test();
    if (result) return result;
    await pause(intervalMs);
  }
  throw new Error('condition timeout');
}

export async function create(peer,title='routed offline') {
  return withinDeadline(peer.client.createAgent({provider:'claude', modeId:'bypassPermissions',
    cwd:path.join(peer.sandbox.root, 'project'), title}), 10000);
}

export async function connection(peer) {
  const password = peer.startupPassword ?? randomUUID();
  if (!peer.startupPassword) {
    const result = await peer.client.setDaemonPassword({password});
    assert.equal(result.passwordConfigured,true);
  }
  return `ws://${peer.daemon.endpoint}/ws?password=${encodeURIComponent(password)}`;
}

async function status(manager, id, state, code) {
  return until(async () => {
    const entry = (await manager.client.listHosts()).hosts.find(h => h.registrationId === id);
    assert(!JSON.stringify(entry).includes('password='));
    if (entry.status === 'error' && state !== 'error') throw new Error('host rejected');
    if (entry.status !== state) return false;
    if (code) assert.equal(entry.error.code,code);
    return entry;
  }, 240, 250); // three 15s handshake deadlines plus backoff; only poll reads
}

function online(row, peer, report) {
  assert.equal(row.serverId,peer.info.serverId);
  assert.equal(row.version,peer.info.version);
  assert(row.permissions.includes('workspace.read') && row.permissions.includes('workspace.write'));
  assert.equal(row.connectedAt,row.lastOnlineAt);
  assert(Number.isFinite(Date.parse(row.connectedAt)));
  report.push({operation:'verified-live-host',registrationId:row.registrationId,hostId:row.serverId,
    version:row.version,read:true,write:true});
}

function notOnline(row) {
  for (const key of ['version','permissions','connectedAt']) assert(!Object.hasOwn(row,key));
}

export function messages(rpc) {
  const send = (peer, id, agentId, text, extra={}) => rpc(peer,id,{type:'send_agent_message_request',
    agentId,messageId:randomUUID(),text,...extra});
  const items = async (peer,agentId) => (await rpc(peer,`projection-${randomUUID()}`,{
    type:'fetch_agent_timeline_request',agentId,direction:'tail',limit:30,projection:'projected'})).entries.map(e=>e.item);
  return {send,items};
}

function recordRoute(report,ref,origin,routeId,info) {
  report.push({operation:'routed-hello',caller:ref.versions.cli,routeId,manager:origin.info.serverId,
    managerVersion:origin.info.version,hostId:info.serverId,version:info.version,
    connectedHosts:info.features.connectedHosts ?? null,hostMultiplexing:info.features.hostMultiplexing ?? null,
    agentMessageProvenance:info.features.agentMessageProvenance ?? null,
    agentMessageBatching:info.features.agentMessageBatching ?? null,agentActiveTurnBehaviors:info.features.agentActiveTurnBehaviors ?? null});
}

// The SDK looks up a short identifier on the selected host and then sends to
// the full ID. A successful lookup cannot authorize sending to the alias.
async function resolvePrefix({channel,agentId,rpc,report,checkWrite=true}) {
  const prefix = agentId.slice(0,12);
  const requestId = 'resolve-prefix';
  const fetched = await rpc(channel,requestId,{type:'fetch_agent_request',agentId:prefix});
  assert.equal(fetched.agent?.id,agentId);
  // A Node manager forwards raw requests. Never send a prefix through it.
  if (checkWrite) {
    const {send} = messages(rpc);
    await assert.rejects(send(channel,'reject-prefix',prefix,'not-for-an-alias'),e=>e.code==='INVALID_REQUEST');
  }
  const exact = await rpc(channel,'after-prefix',{type:'fetch_agent_request',agentId});
  assert.equal(exact.agent?.id,agentId);
  report.push({operation:'resolved-route-target',requestId,hostId:channel.info.serverId,
    version:channel.info.version,routeId:channel.routeId,prefix,agentId,prefixRejected:checkWrite || undefined});
  return fetched.agent.id;
}

export async function routedDefaults(args) {
  const {manager,peer,report} = args;
  const {registrationId} = await manager.client.addHost({connection:await connection(peer)});
  try {
    online(await status(manager,registrationId,'online'),peer,report);
    await referenceDelivery(args);
  } finally { await manager.client.removeHost(registrationId); }
}

export async function referenceChannel({latest,manager,peer,report},scope=randomUUID()) {
  const routeId = await manager.client.openHostRoute(peer.info.serverId,scope);
  const transportFactory = latest.client.createHostChannelTransport(manager.client,peer.info.serverId,scope,routeId);
  const client = await connectClient(latest,manager.daemon.endpoint,{clientId:scope,transportFactory,connectTimeoutMs:6000});
  try {
    const info = client.getLastServerInfoMessage();
    assert.equal(info.serverId,peer.info.serverId);
    recordRoute(report,latest,manager,routeId,info);
    return {client,info,routeId};
  } catch (error) { await client.close(); throw error; }
}

// Compare all three rejection points using one recipient and one old daemon.
// Use a valid local sender for direct calls, and the manager's sender on the route.
async function legacyRefusals({peer,channel,recipient,address,rpc,cli,report}) {
  const {send} = messages(rpc);
  const agentId = recipient.id;
  const sourceAgentId = (await create(peer)).id;
  const check = async rejectedBy => {
    const refusal = report.at(-1);
    assert.equal(refusal.code,'unsupported_capability');
    assert.equal(refusal.rejectedBy,rejectedBy);
    assert.equal(refusal.missing,'agentMessageProvenance');
    assert.equal(refusal.agentId,agentId);
    assert.equal(refusal.hostId,peer.info.serverId);
    const routed = rejectedBy==='manager';
    assert.equal(refusal.routeId,routed ? channel.routeId : undefined);
    assert.equal(refusal.sourceAgentId,routed ? address.sourceAgentId : sourceAgentId);
    assert.equal(refusal.sourceAgentServerId,routed ? address.sourceAgentServerId : undefined);
    const timeline = await rpc(peer,'timeline-after-'+rejectedBy,{type:'fetch_agent_timeline_request',
      agentId,direction:'tail',limit:1,projection:'canonical'});
    assert.equal(timeline.agentId,agentId);
    assert.equal(timeline.agent.lastUserMessageAt ?? null,recipient.lastUserMessageAt ?? null);
    assert.deepEqual(timeline.entries,[]);
    const queue = await rpc(peer,'empty-after-'+rejectedBy,{type:'agent.queue.sync.request',args:{agentId}});
    assert.equal(queue.sync.mode,'snapshot');
    assert.equal(queue.snapshot.items.length,0);
    const prompts = await providerPrompts(peer);
    assert.equal(prompts.length,0);
    report.push({operation:'after-refusal',rejectedBy,hostId:peer.info.serverId,agentId,
      entries:timeline.entries.length,queued:queue.snapshot.items.length,providerPrompts:prompts.length,lastUserUnchanged:true});
  };
  await cli(peer,null,['send',agentId,'direct-cli','--no-wait'],sourceAgentId);
  await check('cli');
  await assert.rejects(send(peer,'direct-origin',agentId,'direct-rpc',{sourceAgentId}),
    e=>e.code==='unsupported_capability');
  await check('destination');
  await assert.rejects(send(channel,'legacy-origin',agentId,'routed-rpc',address),
    e=>e.code==='unsupported_capability');
  await check('manager');
}

export async function referenceDelivery({latest,manager,peer,rpc,cli,report,unsupported=false,referenceManager=false}) {
  const source = await create(manager);
  const recipient = await create(peer);
  const channel = await referenceChannel({latest,manager,peer,report});
  const {client,info} = channel;
  try {
    const address = {sourceAgentId:source.id,sourceAgentServerId:manager.info.serverId};
    const {send,items} = messages(rpc);
    if (unsupported) {
      assert.notEqual(info.features.agentMessageProvenance,true);
      await legacyRefusals({peer,channel,recipient,address,rpc,cli,report});
      // The old daemon may omit messageId on an idle send. Compare the
      // resulting row directly with the key chosen by the caller.
      const messageId = randomUUID();
      const sent = await send(channel,'legacy-user',recipient.id,'human-control',{messageId});
      assert.equal(sent.accepted,true);
      if (sent.messageId!==undefined) assert.equal(sent.messageId,messageId);
      const finished = await rpc(peer,'legacy-control-idle',{type:'wait_for_finish_request',agentId:recipient.id,timeoutMs:10000});
      assert.equal(finished.status,'idle');
      assert.equal(finished.final.id,recipient.id);
      const rows = (await items(peer,recipient.id)).filter(i=>i.type==='user_message' || i.agentMessage);
      assert.equal(rows.length,1);
      assert.equal(rows[0].type,'user_message');
      assert.equal(rows[0].text,'human-control');
      assert.equal(rows[0].clientMessageId,messageId);
      const prompts = await providerPrompts(peer);
      assert.equal(prompts.length,1);
      assert.equal(prompts[0].text,'human-control');
      report.push({operation:'user-control',hostId:peer.info.serverId,agentId:recipient.id,routeId:channel.routeId,
        messageId:rows[0].clientMessageId,inputType:rows[0].type,providerPrompts:prompts.length});
      return;
    }
    const agentId = await resolvePrefix({channel,agentId:recipient.id,rpc,report,checkWrite:!referenceManager});
    await deliver({peer,channel,agentId,address,send,items,until,report});
    await activeQualified({peer,channel,agentId:(await create(peer)).id,address,send,items,until,report});
  } finally { await client.close(); }
}

export async function exerciseRoutes({latest, old, manager, dest, node, legacyNode, cli, registration, report, phase, rpc, partial}) {
  const {send,items} = messages(rpc);
  const reject = (promise, code) => assert.rejects(promise, e => e.code === code);
  const target = await create(dest);
  const local = await create(dest);
  phase('unprotected is not a host owner');
  const viewer = await connectClient(latest,dest.daemon.endpoint,{clientId:randomUUID()});
  try {
    assert.equal((await viewer.listHosts()).self.serverId,dest.info.serverId);
    await assert.rejects(viewer.addHost({connection:manager.daemon.endpoint}),e=>e.code==='permission_denied');
    await assert.rejects(viewer.openHostLink(randomUUID()),e=>e.code==='permission_denied');
    assert.equal((await dest.client.listHosts()).hosts.length,0);
    await reject(send({client:viewer,info:dest.info},'anonymous-source',target.id,'denied',
      {sourceAgentId:local.id}), 'permission_denied');
    report.push({operation:'unprotected-mutation-and-link',hostId:dest.info.serverId,code:'permission_denied'});
  } finally { await viewer.close(); }
  phase('direct RPC cannot assume a sender on another host');
  await reject(send(dest,'unknown-local',target.id,'denied',{sourceAgentId:randomUUID()}),'permission_denied');
  await reject(send(dest,'short-local',target.id,'denied',{sourceAgentId:local.id.slice(0,12)}),'permission_denied');
  await reject(send(dest,'foreign-on-direct',target.id,'denied',
    {sourceAgentId:local.id,sourceAgentServerId:manager.info.serverId}), 'permission_denied');
  await reject(send(dest,'unpaired-source',target.id,'denied',
    {sourceAgentServerId:manager.info.serverId}), 'INVALID_REQUEST');
  const archived = await create(dest);
  const removed = await rpc(dest,'retire-source',{type:'close_items_request',agentIds:[archived.id]});
  assert.equal(removed.agents[0].agentId,archived.id);
  assert(removed.agents[0].archivedAt);
  await reject(send(dest,'archived-local',target.id,'denied',{sourceAgentId:archived.id}), 'permission_denied');
  assert.deepEqual(await items(dest,target.id),[]);
  phase('setup route credentials');
  const connectionB = await connection(dest);
  const connectionC = await connection(node);
  const source = await create(manager);
  const managed = manager.client;
  const address = {sourceAgentId:source.id,sourceAgentServerId:manager.info.serverId};
  phase('manager discovers destination');
  await managed.updateHost(registration,{connection:connectionB});
  const row = await status(manager,registration,'online');
  online(row,dest,report);
  const listed = await cli(manager,null,['host','ls']);
  assert.equal(listed.code,'ok');
  assert.equal(listed.data.length,1);
  const inspected = await cli(manager,null,['host','inspect',registration]);
  assert.equal(inspected.code,'ok');
  for (const entry of [listed.data[0],inspected.data]) {
    assert.equal(entry.registrationId,registration);
    assert.equal(entry.serverId,dest.info.serverId);
    assert.equal(entry.version,row.version);
    assert.equal(entry.connectedAt,row.connectedAt);
    assert(!JSON.stringify(entry).includes(new URL(connectionB).searchParams.get('password')));
  }
  const wrongId = await cli(manager,null,['host','update',dest.info.serverId,'--label','wrong-id']);
  assert.equal(wrongId.code,'host_unknown');
  assert.equal((await managed.listHosts()).hosts[0].label,row.label);
  const renamed = await cli(manager,null,['host','update',registration,'--label','pinned']);
  assert.equal(renamed.code,'ok');
  assert.equal(renamed.data.registrationId,registration);
  assert.equal(renamed.data.serverId,dest.info.serverId);
  assert.equal(renamed.data.connectedAt,row.connectedAt);
  assert.equal(renamed.data.label,'pinned');
  const saved = JSON.parse(await readFile(path.join(manager.sandbox.env.PASEO_HOME,'hosts.json'),'utf8'));
  const persisted = saved.find(h=>h.registrationId===registration);
  assert(persisted && !Object.hasOwn(persisted,'live'));
  notOnline(persisted);
  await reject(managed.openHostRoute(registration,randomUUID()), 'host_unknown');
  const clients = [];
  const stopTrace = managed.subscribeRawMessages(message => {
    if (message.type !== 'hosts.route.closed') return;
    const {subscriptionId,code} = message.payload;
    const known = ['host_offline','host_disabled','host_unknown','server_id_mismatch','permission_denied',
      'unsupported_capability','resource_limit'];
    report.push({operation:'route-closed',manager:manager.info.serverId,routeId:subscriptionId,
      code:known.includes(code) ? code : 'other'});
  });
  const route = async (ref, peer, origin=manager, sessionPermissions, scope=randomUUID()) => {
    const serverId = peer.info.serverId;
    const routeId = await origin.client.openHostRoute(serverId,scope);
    const transportFactory = ref.client.createHostChannelTransport(origin.client, serverId, scope, routeId);
    const client = await connectClient(ref,origin.daemon.endpoint, {transportFactory,
      clientId:scope,sessionPermissions,connectTimeoutMs:6000});
    clients.push(client);
    const info = client.getLastServerInfoMessage();
    assert.equal(info.serverId,serverId);
    recordRoute(report,ref,origin,routeId,info);
    return {client,info,routeId,scope};
  };
  try {
    phase('multiplex two SDK clients');
    const routed = await route(latest,dest);
    const legacy = await route(old,dest);
    phase('no nested routes');
    await reject(routed.client.openHostRoute(node.info.serverId,randomUUID()),'unsupported_capability');
    phase('foreign scope');
    const outsider = await connectClient(latest,manager.daemon.endpoint, {...manager.daemon.clientOptions,clientId:randomUUID()});
    try {
      outsider.closeHostRoute(routed.routeId);
      await outsider.listHosts();
    } finally { await outsider.close(); }
    phase('fetch correct host');
    const [fetched, second] = await Promise.all([routed,legacy].map(peer =>
      rpc(peer,'routed-fetch',{type:'fetch_agent_request',agentId:target.id})));
    assert.equal(fetched.agent.id,target.id);
    assert.equal(second.agent.id,target.id);
    await resolvePrefix({channel:routed,agentId:target.id,rpc,report});
    phase('read-only channel');
    const reader = await route(latest,dest,manager,['workspace.read']);
    assert.deepEqual(reader.info.permissions,['workspace.read']);
    assert.equal((await rpc(reader,'read-only-fetch',{type:'fetch_agent_request',agentId:target.id})).agent.id,target.id);
    await reject(send(reader,'read-only-write',target.id,'must-not-deliver'),'permission_denied');
    await reject(send(reader,'read-only-origin',target.id,'must-not-deliver',address),'permission_denied');
    await reject(reader.client.listHosts(),'permission_denied');
    await reject(send(routed,'bad-origin',target.id,'forged',{...address,sourceAgentServerId:node.info.serverId}), 'permission_denied');
    await reject(send(routed,'missing-origin',target.id,'forged',{...address,sourceAgentId:randomUUID()}), 'permission_denied');
    await reject(send(routed,'short-origin',target.id,'denied',{...address,sourceAgentId:source.id.slice(0,12)}), 'permission_denied');
    let checkAfterReconnect,checkActiveAfterReconnect;
    if (partial) {
      await reject(send(routed,'unsupported',target.id,'not-delivered',address),'unsupported_capability');
    } else {
      phase('Rust destination must also deliver qualified source');
      const recipient = await create(dest);
      const otherSource = await create(manager);
      checkAfterReconnect = await deliver({peer:dest,channel:routed,agentId:recipient.id,address,
        send,items,until,report,rust:true,otherSource:otherSource.id});
      assert.equal(typeof checkAfterReconnect,'function');
      checkActiveAfterReconnect = await activeQualified({peer:dest,channel:routed,agentId:(await create(dest)).id,
        address,send,items,until,report,rust:true});
    }
    assert.equal((await items(dest,target.id)).length,0);
    phase('routed active queue/steer/interrupt');
    assert.equal((await send(legacy,'hold',target.id,'compat-hold')).accepted,true);
    await until(async () => (await items(dest,target.id)).some(i=>i.text==='compat-hold'));
    const wait = rpc(routed,'wait-active',{type:'wait_for_finish_request',agentId:target.id,timeoutMs:4500});
    // Bind a rejection handler immediately, even if a later send assertion fails.
    wait.catch(()=>{});
    await pause(100);
    const queuedInput = {activeTurnBehavior:'queue',messageId:randomUUID()};
    const queued = await send(routed,'queue',target.id,'queued',queuedInput);
    assert.equal(queued.messageId,queuedInput.messageId);
    assert.equal(queued.deliveryStatus,'queued');
    assert.equal(queued.activeTurnBehavior,'queue');
    assert.equal((await send(routed,'steer',target.id,'steered',{activeTurnBehavior:'steer'})).accepted,true);
    assert.equal((await send(routed,'interrupt',target.id,'interrupted',{activeTurnBehavior:'interrupt'})).accepted,true);
    await until(async () => {
      const slice = await items(dest,target.id);
      return ['queued','steered','interrupted'].every(t=>slice.some(i=>i.type==='user_message' && i.text===t));
    });
    const finished = await wait;
    assert.notEqual(finished.status,'timeout');
    assert.equal(finished.final.id,target.id);
    phase('physical revocation and automatic reconnect');
    // Re-hash the same throwaway password. This closes all remote sockets while
    // allowing the manager's *new* authenticated socket to connect again.
    const reset = await dest.client.setDaemonPassword({password:new URL(connectionB).searchParams.get('password')});
    assert(reset.disconnectedSessionCount > 0);
    phase('revoked channels must close');
    await until(()=>[reader,routed,legacy].every(r=>!r.client.isConnected));
    phase('automatic reconnect after revocation');
    const reconnected = await status(manager,registration,'online');
    online(reconnected,dest,report);
    assert.notEqual(reconnected.connectedAt,row.connectedAt);
    const retry = await route(latest,dest,manager,undefined,routed.scope);
    assert.notEqual(retry.routeId,routed.routeId);
    await managed.sendSessionMessageStrict({type:'hosts.route.close.request',
      routeId:routed.routeId,scopeId:retry.scope});
    await managed.listHosts();
    phase('new route survives stale close; replay belongs to original message');
    const replay = await send(retry,'retry-queue',target.id,'queued',queuedInput);
    assert.equal(replay.accepted,true);
    assert.equal(replay.messageId,queuedInput.messageId);
    const conflict = await send(retry,'conflict-queue',target.id,'must-not-overwrite',queuedInput);
    assert.equal(conflict.accepted,false);
    assert.equal(conflict.messageId,undefined);
    const rows = await items(retry,target.id);
    assert(!rows.some(i=>i.text==='must-not-overwrite'));
    assert.equal(rows.find(i=>i.text==='queued').messageId,queuedInput.messageId);
    for (const t of ['queued','steered','interrupted']) assert.equal(rows.filter(i=>i.text===t).length,1);
    report.push({operation:'automatic-reconnect-no-replay',hostId:dest.info.serverId,agentId:target.id,
      requestId:replay.requestId,routeId:retry.routeId,staleRouteId:routed.routeId,
      messageId:queuedInput.messageId,conflictRejected:!conflict.accepted,code:'ok'});
    if (!partial) {
      phase('qualified delivery remains unique after reconnect');
      await checkAfterReconnect(retry);
      await checkActiveAfterReconnect(retry);
    }
    phase('disable and reconnect');
    notOnline(await managed.updateHost(registration,{enabled:false}));
    await until(()=>!retry.client.isConnected);
    await reject(managed.openHostRoute(dest.info.serverId,randomUUID()),'host_disabled');
    await managed.updateHost(registration,{enabled:true});
    await status(manager,registration,'online');
    const restored = await route(latest,dest);
    assert.notEqual(restored.routeId,routed.routeId);
    assert.equal((await rpc(restored,'restored',{type:'fetch_agent_request',agentId:target.id})).agent.id,target.id);
    phase('identity mismatch');
    await managed.updateHost(registration,{connection:connectionC});
    const changed = await status(manager,registration,'error','server_id_mismatch');
    notOnline(changed);
    assert.equal(changed.serverId,dest.info.serverId);
    await reject(managed.openHostRoute(dest.info.serverId,randomUUID()),'server_id_mismatch');
    phase('explicit replacement to Node');
    await managed.updateHost(registration,{connection:connectionC,replaceIdentity:true});
    await status(manager,registration,'online');
    await reject(managed.openHostRoute(dest.info.serverId,randomUUID()),'host_unknown');
    // Exercise both destinations with the actual clients from their own releases.
    // Reuse the request ID across channels but not the agent or subscription ID.
    for (const [peer,ref] of [[node,latest],[legacyNode,old]]) {
      phase('two physical-link subscriptions: '+peer.info.version);
      const id = peer === node ? registration :
        (await managed.addHost({connection:await connection(peer)})).registrationId;
      online(await status(manager,id,'online'),peer,report);
      const remote = await create(peer);
      const other = await create(peer);
      const viaNode = await route(ref,peer);
      const aliases = await route(ref,peer);
      assert.notEqual(viaNode.routeId,aliases.routeId);
      assert.notEqual(viaNode.info.features.hostMultiplexing,true);
      assert.notEqual(viaNode.info.features.binaryChunkingV1,true);
      assert(!viaNode.info.permissions.includes('daemon.manage'));
      const [first,second] = await Promise.all([[viaNode,remote],[aliases,other]].map(([channel,target])=>
        rpc(channel,'node-channel-fetch',{type:'fetch_agent_request',agentId:target.id})));
      assert.equal(first.agent.id,remote.id);
      assert.equal(second.agent.id,other.id);
      phase('an unresolved target must not be sent to a Node alias');
      const prefix = remote.id.slice(0,12);
      const resolved = await rpc(peer,'node-resolves-prefix',{type:'fetch_agent_request',agentId:prefix});
      assert.equal(resolved.agent.id,remote.id);
      const resolvedId = await resolvePrefix({channel:viaNode,agentId:remote.id,rpc,report});
      await reject(send(aliases,'reject-prefix',prefix,'not-for-an-alias',address),'INVALID_REQUEST');
      await reject(send(aliases,'no-source-host',remote.id,'not-qualified',
        {sourceAgentId:source.id}),'permission_denied');
      await reject(send(aliases,'no-source-agent',remote.id,'not-qualified',
        {sourceAgentServerId:manager.info.serverId}),'INVALID_REQUEST');
      await aliases.client.close();
      await managed.listHosts();
      phase('qualified source on surviving channel: '+peer.info.version);
      await deliver({peer,channel:viaNode,agentId:resolvedId,address,send,items,until,report});
      if (peer===node) {
        await activeQualified({peer,channel:viaNode,agentId:other.id,address,send,items,until,report});
      } else {
        // Recheck the sender even after successful sends on this same route.
        const closed = await rpc(manager,'archive-origin',{type:'close_items_request',agentIds:[source.id]});
        assert.equal(closed.agents[0].agentId,source.id);
        assert(closed.agents[0].archivedAt);
        await reject(send(viaNode,'retired-origin',other.id,'denied',address),'permission_denied');
        assert.deepEqual(await items(peer,other.id),[]);
      }
      report.push({operation:'sibling-close-survived',hostId:peer.info.serverId,
        routeId:viaNode.routeId,closedSibling:aliases.routeId,prefixOrUnqualifiedDelivered:false});
      await managed.removeHost(id);
      await until(()=>!viaNode.client.isConnected);
    }
    for (const [producer,ref] of [[node,latest],[legacyNode,old]]) {
      phase('Node manager to Rust destination: '+producer.info.version);
      const inverse = await producer.client.addHost({connection:connectionB});
      try {
        await status(producer,inverse.registrationId,'online');
        const reversed = await route(ref,dest,producer);
        assert.equal((await rpc(reversed,'inverse',{type:'fetch_agent_request',agentId:target.id})).agent.id,target.id);
        // Both managers forward raw RPCs. Only the destination can bind the
        // reported sender to the producer of this particular route.
        const recipient = await create(dest);
        const caller = await create(producer);
        const origin = {sourceAgentId:caller.id,sourceAgentServerId:producer.info.serverId};
        await reject(send(reversed,'inverse-wrong-host',recipient.id,'denied',address),'permission_denied');
        await reject(send(reversed,'inverse-local',recipient.id,'denied',{sourceAgentId:local.id}),'permission_denied');
        assert.deepEqual(await items(dest,recipient.id),[]);
        if (partial) {
          await reject(send(reversed,'inverse-valid',recipient.id,'unsupported',origin),'unsupported_capability');
          assert.deepEqual(await items(dest,recipient.id),[]);
        } else {
          await deliver({peer:dest,channel:reversed,agentId:recipient.id,address:origin,send,items,until,report,rust:true});
        }
      } finally { await producer.client.removeHost(inverse.registrationId); }
    }
  } finally {
    stopTrace();
    for (const client of clients.reverse()) await client.close();
  }
}
