// Query aliases only on the selected host. Send and verify receipts by exact ID.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {connection,create,messages,referenceChannel,until} from './routes.mjs';

export async function lookupTargets({manager,peer,latest,ref,cli,rpc,report,failures}) {
  const {serverId:hostId,version} = peer.info;
  const title = 'lookup-'+randomUUID();
  const {id:agentId} = await create(peer,title);
  const {id:sourceAgentId} = await create(peer);
  const {send,items} = messages(rpc);
  const lookup = (channel,requestId,query=title)=>rpc(channel,requestId,{type:'fetch_agent_request',agentId:query});
  const direct = await lookup(peer,'lookup-direct');
  report.push({operation:'lookup-direct',hostId,version,agentId,resolved:direct.agent?.id===agentId});
  if (direct.agent?.id!==agentId) failures.push([version,'direct']);
  // A padded UUID must still select the original agent even if another
  // agent has exactly that title. A missing UUID cannot fall back to it.
  const padded = ' '+agentId+' ';
  const decoy = await create(peer,padded);
  const missing = ' '+randomUUID()+' ';
  const absentDecoy = await create(peer,missing);
  // The SDK trims a title at creation. Rust can also store the original
  // spelling on rename, so exercise that case explicitly on this daemon.
  if (!ref) {
    for (const [record,name] of [[decoy,padded],[absentDecoy,missing]]) {
      const changed = await rpc(peer,'rename-'+record.id,{type:'update_agent_request',agentId:record.id,name});
      assert.equal(changed.accepted,true);
      assert.equal((await lookup(peer,'check-'+record.id,record.id)).agent.title,name);
    }
  }
  const byId = await lookup(peer,'lookup-padded',padded);
  const absent = await lookup(peer,'lookup-missing-padded',missing);
  const inspect = await cli(peer,null,['inspect',padded]);
  report.push({operation:'lookup-padded-id',hostId,version,agentId,decoy:decoy.id,
    resolved:byId.agent?.id??null,absent:absent.agent?.id??null,cli:inspect.code,cliId:inspect.data.Id});
  if (byId.agent?.id!==agentId || absent.agent!==null || inspect.code!=='ok' || inspect.data.Id!==agentId) {
    failures.push([version,'padded']);
  }
  for (const caller of ref ? [ref,null] : [null]) {
    const label = caller?.versions.cli ?? 'rust';
    const text = 'lookup-'+label;
    // Compare CLI environment trimming with the padded raw RPC below.
    const result = await cli(peer,caller,['send',title,text,'--no-wait'],'\uFEFF '+sourceAgentId+'\t');
    report.push({operation:'sender-environment',caller:label,hostId,version,agentId,sourceAgentId,
      padding:'BOM+space+tab',code:result.code});
    if (!ref && peer.info.features.agentMessageProvenance!==true) {
      assert.equal(result.code,'unsupported_capability');
      assert.deepEqual(await items(peer,agentId),[]);
      continue;
    }
    if (result.code!=='ok') { failures.push([version,label,result.code]); continue; }
    if (!caller) assert.equal(result.data.agentId,agentId);
    const item = await until(async ()=>(await items(peer,agentId)).find(i=>i.agentMessage?.text===text));
    assert.equal(item.agentMessage.sender.id,sourceAgentId);
    assert.equal(item.agentMessage.sender.serverId,undefined);
    report.push({operation:'lookup-delivery',caller:label,hostId,version,agentId,sourceAgentId,callId:item.callId});
  }
  // A matching title on the manager must not affect destination resolution.
  const shadow = await create(manager,title);
  const {registrationId} = await manager.client.addHost({connection:await connection(peer)});
  try {
    await until(async ()=>(await manager.client.listHosts()).hosts.some(h=>
      h.registrationId===registrationId && h.serverId===hostId && h.status==='online'),240,250);
    const routed = await referenceChannel({latest,manager,peer,report});
    try {
      const result = await lookup(routed,'lookup-routed').catch(e=>{
        if (e.code!=='DAEMON_CONNECTION_LOST') throw e;
        return null;
      });
      if (result?.agent?.id!==agentId) { failures.push([version,'routed']); return; }
      assert.equal(result.agent.title,title);
      // Both Node releases resolve aliases again in waitForFinish. Matching
      // the returned full ID against the alias would close this entire route.
      const wait = (requestId,id)=>rpc(routed,requestId,{
        type:'wait_for_finish_request',agentId:id,timeoutMs:500});
      for (const [kind,id] of [['title',title],['prefix',agentId.slice(0,12)]]) {
        const requestId = 'wait-'+kind;
        const code = await wait(requestId,id).then(()=> 'forwarded',error=>error.code);
        const connected = routed.client.isConnected;
        report.push({operation:'wait-alias',requestId,manager:manager.info.serverId,hostId,version,
          agentId,routeId:routed.routeId,kind,connected,
          code:['forwarded','INVALID_REQUEST','DAEMON_CONNECTION_LOST'].includes(code)?code:'other'});
        if (code!=='INVALID_REQUEST'||!connected) failures.push([version,requestId]);
        if (!connected) return;
      }
      const settled = await wait('wait-resolved',result.agent.id);
      assert.equal(settled.final?.id,agentId);
      report.push({operation:'wait-resolved',requestId:settled.requestId,manager:manager.info.serverId,
        hostId,version,routeId:routed.routeId,agentId:settled.final.id,code:'ok'});
      const paddedResult = await lookup(routed,'lookup-padded-routed',padded).catch(e=>{
        if (e.code!=='INVALID_REQUEST') throw e;
        return null;
      });
      if (paddedResult?.agent?.id!==agentId) failures.push([version,'padded-route']);
      await assert.rejects(send(routed,'reject-padded-write',padded,'invalid'),e=>e.code==='INVALID_REQUEST');
      await assert.rejects(send(routed,'reject-title-write',title,'invalid'),e=>e.code==='INVALID_REQUEST');
      const origin = {sourceAgentId:shadow.id,sourceAgentServerId:manager.info.serverId};
      await assert.rejects(send(routed,'reject-padded-origin',agentId,'invalid',
        {...origin,sourceAgentId:'\uFEFF '+shadow.id+'\t'}),e=>e.code==='INVALID_REQUEST');
      await assert.rejects(send(routed,'reject-sender-title',agentId,'invalid',
        {...origin,sourceAgentId:title}),e=>e.code==='permission_denied');
      if (ref || routed.info.features.agentMessageProvenance===true) {
        const messageId = randomUUID();
        const receipt = await send(routed,'lookup-send',result.agent.id,'resolved',{...origin,messageId});
        assert.equal(receipt.accepted,true);
        assert.equal(receipt.agentId,agentId);
        const item = await until(async ()=>(await items(peer,agentId)).find(i=>i.callId==='paseo-agent-message:'+messageId));
        assert.equal(item.agentMessage.sender.id,shadow.id);
        assert.equal(item.agentMessage.sender.serverId,manager.info.serverId);
        assert.equal(item.agentMessage.text,'resolved');
      } else {
        await assert.rejects(send(routed,'lookup-unsupported',result.agent.id,'invalid',origin),
          e=>e.code==='unsupported_capability');
        assert.deepEqual(await items(peer,agentId),[]);
      }
      const inputs = async ()=>(await items(peer,agentId)).filter(i=>i.agentMessage||i.type==='user_message');
      const before = await inputs();
      assert(!before.some(i=>i.text==='invalid'||i.agentMessage?.text==='invalid'));
      const duplicate = await create(peer,title);
      const ambiguous = await lookup(routed,'lookup-ambiguous');
      assert.equal(ambiguous.agent,null);
      assert(ambiguous.error);
      assert.notEqual((await cli(peer,null,['send',title,'invalid','--no-wait'])).code,'ok');
      await assert.rejects(send(routed,'reject-ambiguous-write',title,'invalid'),e=>e.code==='INVALID_REQUEST');
      assert.equal((await lookup(routed,'lookup-exact',agentId)).agent.id,agentId);
      assert.deepEqual(await inputs(),before);
      assert.deepEqual(await items(peer,duplicate.id),[]);
      assert.deepEqual(await items(peer,decoy.id),[]);
      assert.deepEqual(await items(peer,absentDecoy.id),[]);
      assert.deepEqual(await items(manager,shadow.id),[]);
      report.push({operation:'lookup-routed',manager:manager.info.serverId,hostId,version,agentId,
        routeId:routed.routeId,ambiguousRejected:true,titleWrites:0,code:'ok'});
    } finally { await routed.client.close(); }
  } finally { await manager.client.removeHost(registrationId); }
}
