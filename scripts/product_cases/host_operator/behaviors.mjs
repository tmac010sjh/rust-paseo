// An active, non-steerable provider falls back to queue. Use a fresh idle
// recipient for every send so that fallback cannot mask a missing hello bit.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {once} from 'node:events';
import path from 'node:path';
import {setTimeout as pause} from 'node:timers/promises';
import {assertEndpoint,makeSandbox,withinDeadline} from '../../../tests/node_compat/harness.mjs';
import {publishDiscovery} from '../../../tests/node_compat/integration.mjs';
import {corpus} from '../../../tests/node_compat/oracle.mjs';

// Observe only the capability and the request identity on a local endpoint.
// Deliberately refuse the write. The real daemons below verify delivery.
export async function directHello({old,latest,cli,report,mismatches}) {
  const sandbox = await makeSandbox();
  const server = new old.ws.WebSocketServer({host:'127.0.0.1',port:0,path:'/ws'});
  const info = {status:'server_info',protocolVersion:1,version:'0.0.0',serverId:'offline',
    features:{agentActiveTurnBehaviors:true,agentMessageProvenance:true}};
  const frames = [];
  server.on('connection',socket=>{
    const reply = (type,payload) => socket.send(JSON.stringify({type:'session',message:{type,payload}}));
    let optIn;
    socket.on('error',()=>socket.close());
    socket.on('message',raw=>{
      const outer = JSON.parse(raw.toString());
      if (outer.type==='hello') {
        optIn = outer.capabilities?.agent_active_turn_behaviors === true;
        return reply('status',info);
      }
      if (outer.type!=='session') return;
      const {type,requestId,agentId,sourceAgentId,sourceAgentServerId,activeTurnBehavior} = outer.message;
      if (type==='fetch_agent_request') return reply('fetch_agent_response',{
        requestId,agent:{...corpus.agent,id:agentId},project:null,error:null});
      if (type!=='send_agent_message_request') return;
      frames.push({optIn,agentId,sourceAgentId,sourceAgentServerId,activeTurnBehavior,requestId});
      reply('send_agent_message_response',{requestId,agentId,accepted:false,error:'offline refusal'});
    });
  });
  try {
    await once(server,'listening');
    const endpoint = assertEndpoint('127.0.0.1:'+server.address().port);
    await publishDiscovery({endpoint,pid:process.pid},sandbox);
    for (const caller of [old,latest,null]) {
      const agentId = randomUUID(), sourceAgentId = randomUUID();
      const label = caller?.versions.cli ?? 'rust';
      const args = ['send',agentId,'observe','--behavior','steer','--no-wait'];
      const result = await cli({sandbox,info},caller,args,sourceAgentId);
      assert.notEqual(result.code,'ok');
      assert.equal(frames.length,1);
      const frame = frames.pop();
      assert.equal(frame.agentId,agentId);
      assert.equal(frame.sourceAgentId,sourceAgentId);
      assert.equal(frame.sourceAgentServerId,undefined);
      assert.equal(frame.activeTurnBehavior,'steer');
      report.push({operation:'direct-hello',caller:label,hostId:info.serverId,...frame});
      if (!frame.optIn) mismatches.push([label,'hello']);
    }
  } finally {
    for (const socket of server.clients) socket.terminate();
    await new Promise(resolve=>server.close(resolve));
    await sandbox.cleanup();
  }
}

export async function directBehaviors({peer,ref,cli,rpc,report,mismatches}) {
  const {serverId:hostId,version,features} = peer.info;
  assert.equal(version,ref.versions.cli);
  assert.equal(features.agentMessageProvenance,true);
  assert.equal(features.agentActiveTurnBehaviors,true);
  const create = title => withinDeadline(peer.client.createAgent({provider:'claude',modeId:'bypassPermissions',
    cwd:path.join(peer.sandbox.root,'project'),title}),10000);
  const source = await create('local sender');
  for (const requested of ['default','steer']) {
    const expected = requested === 'default' && version === '0.18.2' ? 'queue' : 'steer';
    for (const caller of [ref,null]) {
      const label = caller?.versions.cli ?? 'rust';
      const body = 'idle-'+label+'-'+requested;
      const {id:agentId} = await create(body);
      const args = ['send',agentId,body,'--no-wait'];
      if (requested !== 'default') args.push('--behavior',requested);
      const {code,data} = await cli(peer,caller,args,source.id);
      assert.equal(code,'ok');
      assert.equal(data.agentId,agentId);
      const requestId = 'projection-'+body;
      let item;
      for (let n=0;n<80 && !item;n++) {
        const page = await rpc(peer,requestId+'-'+n,{type:'fetch_agent_timeline_request',agentId,
          direction:'tail',limit:20,projection:'projected'});
        const inputs = page.entries.map(e=>e.item).filter(i=>i.type==='user_message'||i.agentMessage?.event==='message');
        if (!inputs.length) { await pause(100); continue; }
        assert.equal(inputs.length,1);
        [item] = inputs;
      }
      assert.equal(item?.agentMessage?.sender?.id,source.id);
      assert.equal(item.agentMessage.sender.serverId,undefined);
      assert.equal(item.agentMessage.text,body);
      const behavior = data.activeTurnBehavior;
      report.push({operation:'direct-idle',caller:label,hostId,version,agentId,sourceAgentId:source.id,
        callId:item.callId,requested,expected,behavior});
      if (behavior !== expected) mismatches.push([version,label,requested]);
    }
  }
}
