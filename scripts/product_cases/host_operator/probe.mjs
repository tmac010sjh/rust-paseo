// Isolated, real CLI + daemon probes. Never dump raw frames, config, argv or stderr.
import {generatedReceipts} from './receipts.mjs';
import {create,exerciseRoutes,messages,referenceDelivery,routedDefaults} from './routes.mjs';
import {linkScopes} from './scope.mjs';
import {releaseChannels} from './release.mjs';
import {lookupTargets} from './lookup.mjs';
import {registrationOwnership} from './ownership.mjs';
import {restartReceipt,routedRestart} from './restart.mjs';
import {reordered} from './reordered.mjs';
import {directBehaviors,directHello} from './behaviors.mjs';
import {replayAcrossManagerRestart} from './replay.mjs';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {mkdir, readFile, writeFile} from 'node:fs/promises';
import {createRequire} from 'node:module';
import path from 'node:path';
import {ROOT, assertEndpoint, loadReference, makeSandbox, runProcess, withinDeadline} from '../../../tests/node_compat/harness.mjs';
import {startManagedDaemon} from '../../../tests/node_compat/daemon.mjs';
import {prepareProject, publishDiscovery, startControlledRust, startNodeDaemon} from '../../../tests/node_compat/integration.mjs';
import {connectClient} from '../../../tests/node_compat/oracle.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const req = createRequire(`${upstream}/cli/package.json`);
const old = await loadReference('/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli');
const latest = {
  client: await import(req.resolve('@getpaseo/client/node')),
  cliEntry: `${upstream}/cli/bin/paseo`,
  versions: {cli: req('./package.json').version},
};
assert.equal(latest.versions.cli, '0.21.0');
const features = ['agentMessageProvenance', 'agentMessageBatching', 'agentActiveTurnBehaviors',
  'nonAgentMessageQueue', 'connectedHosts', 'hostMultiplexing', 'ownedSubscriptions'];
const bin = path.resolve(process.argv[2]);
const baseline = process.argv.includes('--baseline');
const partial = process.argv.includes('--partial');
const legacy = process.argv.indexOf('--legacy-peer');
const legacyProvenance = process.argv.indexOf('--legacy-provenance');
const routesOnly = partial && process.argv.includes('--routes-only');
assert(!routesOnly || !process.argv.includes('--reference-route'));
assert(!(baseline && partial));
const report = [];
let step = 'startup';
let rustVersion;

// SDK serverId is the selected destination even for a manager-side refusal.
// Record only recognized diagnostics, never daemon text or an inferred hop.
function refusal(message) {
  const missing = features.find(feature => message?.includes(feature));
  const rejectedBy = message?.startsWith('CLI stopped before') ? 'cli'
    : message?.startsWith('Managing daemon stopped before forwarding.') ? 'manager'
    : message?.startsWith('Managing daemon could not open a link.') ? 'manager'
    : message?.startsWith('Destination daemon rejected this message.') ? 'destination'
    : undefined;
  return {missing,rejectedBy};
}

// Historical binaries cannot use the test profile selected by verify.py.
// Use the same authenticated startup fixture for both legacy implementations.
async function protectFixture(home, packages, auth) {
  const password = randomUUID();
  const bcrypt = createRequire(`${packages}/server/package.json`)('bcryptjs');
  auth.password = await bcrypt.hash(password, 10);
  await mkdir(home, {recursive:true,mode:0o700});
  await writeFile(path.join(home,'config.json'), JSON.stringify({daemon:{auth,relay:{enabled:false}}}),
    {mode:0o600,flag:'wx'});
  return password;
}

async function instance(kind, directory=bin, initializeHome) {
  const sandbox = await makeSandbox();
  let daemon, client, startupPassword;
  async function close() {
    try { await client?.close(); } finally {
      try { await daemon?.close(); } finally { await sandbox.cleanup(); }
    }
  }
  try {
    await prepareProject(sandbox);
    if (['old','latest','legacy-destination','observed-latest'].includes(kind)) {
      sandbox.env.PASEO_HOME = path.join(sandbox.root, 'node/.paseo');
    }
    if (initializeHome) await initializeHome(sandbox.env.PASEO_HOME);
    if (kind === 'old') daemon = await startNodeDaemon(old, sandbox);
    else if (kind === 'latest' || kind === 'legacy-destination' || kind === 'observed-latest') {
      const legacyDestination = kind === 'legacy-destination';
      const packages = legacyDestination ? path.resolve(path.dirname(old.cliEntry),'../node_modules/@getpaseo') : upstream;
      if (legacyDestination) {
        // 0.18 has startup password authentication, but no password management RPC.
        startupPassword = await protectFixture(sandbox.env.PASEO_HOME, packages, {});
      }
      // This worker records offline provider starts in the throwaway home.
      const args = kind === 'observed-latest'
        ? [path.join(ROOT,'tests/node_compat/node-daemon-worker.mjs'),path.resolve(packages,'../..'),sandbox.root]
        : [path.join(ROOT,'scripts/rp-3h-node-worker.mjs'),packages,sandbox.root,
          legacyDestination ? 'password-fixture' : 'queue-fixture'];
      daemon = await startManagedDaemon(process.execPath,args,{sandbox,readyTimeoutMs:60000,shutdownTimeoutMs:8000});
      const credential = (await readFile(path.join(sandbox.env.PASEO_HOME, 'local-credential'), 'utf8')).trim();
      daemon.clientOptions = {localCredential: () => credential};
      await publishDiscovery(daemon, sandbox);
    } else {
      if (kind === 'destination' && (legacy !== -1 || legacyProvenance !== -1)) {
        startupPassword = await protectFixture(sandbox.env.PASEO_HOME, upstream, {mode:'nodeCompatible'});
      } else if (!baseline && kind === 'destination') {
        // Default Rust admission is local-credential only. Explicitly opt just
        // this throwaway destination into the Node password management contract.
        await mkdir(sandbox.env.PASEO_HOME, {recursive:true,mode:0o700});
        await writeFile(path.join(sandbox.env.PASEO_HOME,'config.json'),JSON.stringify({
          daemon:{auth:{mode:'nodeCompatible'},relay:{enabled:false}}
        }),{mode:0o600,flag:'wx'});
      }
      daemon = await startControlledRust(path.join(directory, 'paseo-daemon'), sandbox);
    }
    assertEndpoint(daemon.endpoint);
    client = await connectClient(latest, daemon.endpoint, {...daemon.clientOptions, connectTimeoutMs: 10000});
    const info = client.getLastServerInfoMessage();
    assert(info.serverId);
    report.push({role: kind, version: info.version, hostId: info.serverId,
      features: Object.fromEntries(features.map(k => [k, info.features?.[k] ?? null]))});
    if (kind === 'legacy-destination') {
      assert.equal(info.version, old.versions.cli);
      assert.notEqual(info.features.daemonPasswordManagement,true);
    }
    if (startupPassword) {
      if (kind === 'destination') assert.equal(info.passwordConfigured,true);
      await assert.rejects(connectClient(latest,daemon.endpoint,{clientId:randomUUID()}),
        err=>err.reason==='password_required');
      report.push({operation:'anonymous-hello',hostId:info.serverId,code:'password_required'});
    }
    const peer = {sandbox, daemon, client, info, close, startupPassword};
    if (['restart','manager','destination'].includes(kind)) peer.restart = async () => {
      await client.close();
      await daemon.close();
      daemon = await startControlledRust(path.join(directory, 'paseo-daemon'),sandbox);
      assertEndpoint(daemon.endpoint);
      client = await connectClient(latest,daemon.endpoint,{...daemon.clientOptions,connectTimeoutMs:10000});
      Object.assign(peer,{daemon,client,info:client.getLastServerInfoMessage()});
    };
    return peer;
  } catch (e) { await close(); throw e; }
}

async function cli(peer, ref, args, sourceAgentId) {
  const {sandbox} = peer;
  const env = {...sandbox.env};
  if (sourceAgentId) env.PASEO_AGENT_ID = sourceAgentId;
  const caller = ref?.versions.cli ?? 'rust';
  if (!ref && !rustVersion) {
    const version = await runProcess(path.join(bin,'rust-paseo'),['--home',env.PASEO_HOME,'--version'],{sandbox});
    assert.equal(version.code,0);
    rustVersion = version.stdout.trim().match(/^rust-paseo (\d+\.\d+\.\d+(?:[-+][a-z0-9.-]+)?)$/i)?.[1];
    assert(rustVersion);
    report.push({role:'rust-cli',version:rustVersion});
  }
  step = `${caller} ${args[0]}`;
  const result = await runProcess(ref ? process.execPath : path.join(bin, 'rust-paseo'),
    [...(ref ? [ref.cliEntry] : []), ...args, '--home', env.PASEO_HOME, '--json'],
    {sandbox: {...sandbox, env}, timeoutMs: 30000});
  assert.equal(result.signal, null);
  const data = JSON.parse(result.code === 0 ? result.stdout : result.stderr);
  const error = data.error ?? data;
  const message = error.message ?? data.message ?? '';
  const code = result.code === 0 ? 'ok' : error.code ?? data.code;
  const reason = /provenance/i.test(message) ? 'agentMessageProvenance'
    : /connected hosts/i.test(message) ? 'connectedHosts' : undefined;
  report.push({caller, operation: args[0] === 'host' ? `host ${args[1]}` : args[0],
    hostId: peer.info.serverId, agentId: args[0] === 'send' ? args[1] : undefined,
    sourceAgentId, code, reason,behavior:data.activeTurnBehavior,
    ...(code==='unsupported_capability'?refusal(message):{})});
  return {data, code, reason};
}

async function rpc(peer, requestId, message) {
  step = message.type;
  const payload = await peer.client.sendCorrelatedSessionRequest({requestId, message,
    responseType: message.type.replace(/request$/, 'response'), timeout: 15000}).catch(err=>{
    const code = ['permission_denied','unsupported_capability','host_unknown','source_conflict','INVALID_REQUEST',
      'DAEMON_REQUEST_TIMEOUT','DAEMON_CONNECTION_LOST'].includes(err.code)
      ? err.code : /timed? out|timeout/i.test(err.message) ? 'timeout' : 'other';
    report.push({requestId,hostId:peer.info.serverId,routeId:peer.routeId,
      operation:message.type,agentId:message.agentId,messageId:message.messageId,
      sourceAgentId:message.sourceAgentId,sourceAgentServerId:message.sourceAgentServerId,
      connected:peer.client.isConnected,code,
      ...(code==='unsupported_capability'?refusal(err.userMessage):{})});
    if (code==='unsupported_capability' && message.type==='send_agent_message_request') {
      assert.equal(err.requestId,requestId);
      assert.equal(err.requestType,message.type);
    }
    throw err;
  });
  assert.equal(payload.requestId, requestId);
  if (!requestId.startsWith('projection-')) {
    report.push({requestId, hostId: peer.info.serverId, routeId: peer.routeId,
      operation: message.type, agentId: message.agentId, messageId:message.messageId,
      sourceAgentId:message.sourceAgentId,sourceAgentServerId:message.sourceAgentServerId,
      accepted:payload.accepted,receiptId:payload.messageId,behavior:payload.activeTurnBehavior});
  }
  return payload;
}

async function registrationSource(manager, target) {
  const sourceKey = randomUUID();
  const input = {connection:target.daemon.endpoint,sourceKey,label:'original'};
  const add = (requestId,fields=input) => rpc(manager,requestId,{type:'hosts.add.request',input:fields});
  const {host} = await add('register-source');
  const {registrationId,source} = host;
  try {
    assert.equal(source.key,sourceKey);
    assert.equal(source.id,'owner');
    assert.equal((await add('replay-source')).host.registrationId,registrationId);
    await assert.rejects(add('conflict-source',{...input,label:'changed'}),err=>err.code==='source_conflict');
    const update = await cli(manager,null,['host','update',registrationId,'--label','renamed','--meta','env=offline']);
    assert.equal(update.code,'ok');
    assert.equal(update.data.registrationId,registrationId);
    assert.deepEqual(update.data.source,source);
    assert.equal(update.data.label,'renamed');
    assert.equal(update.data.metadata.env,'offline');
    assert(!Object.hasOwn(update.data,'connection'));
    const rows = (await manager.client.listHosts()).hosts;
    assert.equal(rows.length,1);
    assert.deepEqual(rows[0].source,source);
    report.push({operation:'registration-source',manager:manager.info.serverId,version:manager.info.version,
      registrationId,sourceId:source.id,sourceKeyPreserved:true,code:'ok'});
  } finally { await manager.client.removeHost(registrationId); }
}

async function provenance(peer, kind) {
  step = `${kind} source`;
  const create = () => withinDeadline(peer.client.createAgent({provider: 'claude', modeId: 'bypassPermissions',
    cwd: path.join(peer.sandbox.root, 'project'), title: 'offline'}), 10000);
  const sender = await create();
  const target = await create();
  if (!baseline && kind !== 'destination' && !process.argv.includes('--reference-route')) {
    const unknown = await cli(peer,null,['send',target.id,'foreign-source','--no-wait'],randomUUID());
    assert.notEqual(unknown.code,'ok');
    const page = await rpc(peer,'unknown-source-refused',{type:'fetch_agent_timeline_request',agentId:target.id,
      direction:'tail',limit:20,projection:'projected'});
    assert.equal(page.entries.length,0);
  }
  if (kind === 'destination') {
    if (!baseline) {
      const invalid = await cli(peer,null,['send',target.id,'invalid-sender','--no-wait'],'  ');
      assert.equal(invalid.code,'INVALID_REQUEST');
      const empty = await rpc(peer,'projection-invalid-sender',{type:'fetch_agent_timeline_request',
        agentId:target.id,direction:'tail',limit:20,projection:'projected'});
      assert.equal(empty.entries.length,0);
    }
    for (const ref of [old, latest]) {
      const send = await cli(peer, ref, ['send', target.id, 'offline-test', '--no-wait'], sender.id);
      if (baseline || partial) {
        assert.equal(send.code, 'SEND_FAILED');
        assert.equal(send.reason, 'agentMessageProvenance');
      } else assert.equal(send.code, 'ok');
    }
    if (baseline || partial) {
      const after = await rpc(peer, 'after-refusal', {type: 'fetch_agent_timeline_request', agentId: target.id,
        direction: 'tail', limit: 20, projection: 'projected'});
      assert.equal(after.entries.length, 0);
    }
  }
  // Exercise a real Rust CLI as a separate caller, including the pre-fix behavior.
  const wait = !baseline && kind !== 'destination';
  const args = wait ? ['send',target.id.slice(0,12),'rust-cli'] : ['send',target.id,'rust-cli','--no-wait'];
  const send = await cli(peer,null,args,sender.id);
  if (wait) {
    assert.equal(send.code,'ok');
    assert.equal(send.data.agentId,target.id);
    assert.equal(send.data.status,'completed');
    report.push({operation:'resolved-wait',hostId:peer.info.serverId,agentId:send.data.agentId,
      sourceAgentId:sender.id,code:'ok'});
  }
  if (partial && kind === 'destination') {
    assert.equal(send.code, 'unsupported_capability');
    assert.equal(send.reason, 'agentMessageProvenance');
    assert.equal(report.at(-1).rejectedBy,'cli');
    await assert.rejects(rpc(peer, 'raw-agent', {type: 'send_agent_message_request',
      sourceAgentId: sender.id, agentId: target.id, text: 'must-not-deliver'}),
      e => e.code === 'unsupported_capability');
    assert.equal(report.at(-1).rejectedBy,'destination');
    assert.equal(report.at(-1).missing,'agentMessageProvenance');
    const page = await rpc(peer, 'after-raw', {type: 'fetch_agent_timeline_request', agentId: target.id,
      direction: 'tail', limit: 20, projection: 'projected'});
    assert.equal(page.entries.length, 0);
    const person = await cli(peer,null,['send',target.id,'from-person','--no-wait']);
    assert.equal(person.code,'ok');
    assert.equal(person.data.agentId,target.id);
    return {sender, target};
  }
  assert.equal(send.code, 'ok');
  for (let i = 0; i < 30; ++i) {
    const page = await rpc(peer, `projection-${kind}-${i}`, {type: 'fetch_agent_timeline_request', agentId: target.id,
      direction: 'tail', limit: 20, projection: 'projected'});
    const item = page.entries.map(e => e.item).find(e => e.text === 'rust-cli' || e.agentMessage?.text === 'rust-cli');
    if (item) {
      report.push({role: kind, requestId: page.requestId, hostId: peer.info.serverId,
        agentId: target.id, item: item.type, sender: item.agentMessage?.sender?.id ?? null});
      if (baseline && kind === 'destination') assert.equal(item.type, 'user_message');
      else assert.equal(item.agentMessage?.sender?.id, sender.id);
      return {sender, target};
    }
    await new Promise(r => setTimeout(r, 100));
  }
  assert.fail('missing delivery');
}

async function activeReference(peer, ref, sourceAgentId, caller) {
  const target = await peer.client.createAgent({provider:'claude',modeId:'bypassPermissions',
    cwd:path.join(peer.sandbox.root,'project'),title:'active reference'});
  assert.equal((await cli(peer,ref,['send',target.id,'compat-hold','--no-wait'])).code,'ok');
  for (const behavior of ['queue','steer','interrupt']) {
    const send = await cli(peer,caller,['send',target.id,`offline-${behavior}`,'--no-wait','--behavior',behavior],sourceAgentId);
    assert.equal(send.code,'ok');
    const {status,activeTurnBehavior} = send.data;
    report.push({operation:'active',caller:caller?.versions.cli ?? 'rust',version:peer.info.version,
      hostId:peer.info.serverId,agentId:target.id,sourceAgentId,
      behavior,status,activeTurnBehavior});
    assert.equal(status,'queued');
    // 0.18 reports the negotiated behavior even when the provider cannot
    // steer. 0.21 reports the effective queue fallback on this held turn.
    const fallback = peer.info.version === '0.21.0' && behavior === 'steer';
    assert.equal(activeTurnBehavior,fallback ? 'queue' : behavior);
  }
  for(let n=0;n<50;n++) {
    const page = await rpc(peer,`projection-active-${n}`,{type:'fetch_agent_timeline_request',agentId:target.id,
      direction:'tail',limit:50,projection:'projected'});
    const inputs = page.entries.map(e=>e.item).filter(i=>i.type==='user_message' || i.agentMessage?.event==='message');
    if (inputs.length >= 4) {
      assert.deepEqual(inputs.filter(i=>i.type==='user_message').map(i=>i.text),['compat-hold']);
      const messages = inputs.filter(i=>i.agentMessage?.sender?.id===sourceAgentId);
      assert.equal(inputs.length,4);
      assert.deepEqual(messages.map(i=>i.agentMessage.text).sort(),['offline-interrupt','offline-queue','offline-steer']);
      return;
    }
    await new Promise(r=>setTimeout(r,100));
  }
  assert.fail('missing active provenance');
}

async function direct() {
  const peers = [];
  let failed = false;
  async function restart() {
    step = 'isolated receipt after restart';
    const peer = await instance('restart');
    try { await restartReceipt({peer,rpc,report,partial}); } finally { await peer.close(); }
  }
  async function replay() {
    step = 'restart Rust manager, keep observed Node destination';
    const manager = await instance('manager');
    try {
      const peer = await instance('observed-latest');
      try { await replayAcrossManagerRestart({manager,peer,latest,cli,rpc,report}); }
      finally { await peer.close(); }
    } finally { await manager.close(); }
  }
  try {
    if (process.argv.includes('--receipts-only')) {
      step = 'generated receipts and legacy behavior';
      await generatedReceipts({instance,rpc,report});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--scope-only')) {
      step = 'close all matching links by scope';
      await linkScopes({instance,rpc,report});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--release-only')) {
      step = 'release host channels';
      await releaseChannels({instance,latest,rpc,report});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--ownership-only')) {
      step = 'registration ownership';
      await registrationOwnership({instance,cli,rpc,report,old,latest});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--lookup-only')) {
      const manager = await instance('manager');
      peers.push(manager);
      const failures = [];
      for (const [kind,ref] of [['legacy-destination',old],['latest',latest],['destination',null]]) {
        step = 'lookup on '+kind;
        const peer = await instance(kind);
        try { await lookupTargets({manager,peer,latest,ref,cli,rpc,report,failures}); }
        finally { await peer.close(); }
      }
      step = 'lookup parity';
      assert.deepEqual(failures,[]);
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--manager-restart')) {
      await replay();
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--direct-behaviors')) {
      const mismatches = [];
      await directHello({old,latest,cli,report,mismatches});
      for (const [kind,ref] of [['old',old],['latest',latest]]) {
        const peer = await instance(kind);
        try { await directBehaviors({peer,ref,cli,rpc,report,mismatches}); }
        finally { await peer.close(); }
      }
      step = 'direct caller behavior parity';
      assert.deepEqual(mismatches,[]);
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--direct-only')) {
      const dest = await instance('destination');
      peers.push(dest);
      await provenance(dest,'destination');
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--reordered-only')) {
      const manager = await instance('manager');
      peers.push(manager);
      await reordered({manager,latest,old,rpc,report});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--routed-restart')) {
      step = 'restart authenticated Rust destination';
      const manager = await instance('manager');
      peers.push(manager);
      const peer = await instance('destination');
      peers.push(peer);
      await routedRestart({manager,peer,latest,rpc,report,partial});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--restart-only')) {
      await restart();
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (process.argv.includes('--routed-defaults') || legacyProvenance !== -1) {
      const unsupported = legacyProvenance !== -1;
      step = unsupported ? 'routable legacy Rust destination' : 'Rust manager forwards SDK turn behavior negotiation';
      const manager = await instance('manager');
      peers.push(manager);
      const peer = unsupported ? await instance('destination',path.resolve(process.argv[legacyProvenance+1]))
        : await instance('latest');
      peers.push(peer);
      assert.equal(peer.info.features.connectedHosts,true);
      assert.equal(peer.info.features.hostMultiplexing,true);
      if (unsupported) assert.notEqual(peer.info.features.agentMessageProvenance,true);
      await routedDefaults({latest,manager,peer,rpc,cli,report,unsupported});
      console.log(JSON.stringify(report,null,2));
      return;
    }
    if (legacy !== -1) {
      // Optional differential check against an isolated pre-change build.
      step = 'legacy physical link';
      const manager = await instance('manager');
      peers.push(manager);
      const dest = await instance('destination',path.resolve(process.argv[legacy+1]));
      peers.push(dest);
      assert.equal(manager.info.features.hostMultiplexing,true);
      assert.notEqual(dest.info.features.hostMultiplexing,true);
      // Use the old process once as a managing daemon and once as a direct
      // recipient. The current CLI must name the correct missing capability.
      if (dest.info.features.connectedHosts!==true) {
        const added = await rpc(dest,'legacy-add',{type:'hosts.add.request',
          input:{connection:manager.daemon.endpoint,label:'unchanged'}});
        const id = added.host.registrationId;
        const update = await cli(dest,null,['host','update',id,'--label','must-not-change']);
        assert.equal(update.code,'unsupported_capability');
        assert.equal(report.at(-1).rejectedBy,'cli');
        assert.equal(report.at(-1).missing,'connectedHosts');
        const {directory} = await rpc(dest,'legacy-after-update',{type:'hosts.list.request'});
        assert.equal(directory.self.serverId,dest.info.serverId);
        assert.equal(directory.hosts.find(row=>row.registrationId===id).label,'unchanged');
      }
      if (dest.info.features.agentMessageProvenance!==true) {
        const sender = await create(dest);
        const recipient = await create(dest);
        const send = await cli(dest,null,['send',recipient.id,'must-not-send','--no-wait'],sender.id);
        assert.equal(send.code,'unsupported_capability');
        assert.equal(report.at(-1).rejectedBy,'cli');
        assert.equal(report.at(-1).missing,'agentMessageProvenance');
        assert.deepEqual(await messages(rpc).items(dest,recipient.id),[]);
      }
      const password=dest.startupPassword;
      assert(password);
      const host=await manager.client.addHost({connection:`ws://${dest.daemon.endpoint}/ws?password=${encodeURIComponent(password)}`});
      let entry;
      for (let n=0;n<100;n++) {
        [entry]=(await manager.client.listHosts()).hosts;
        if(entry.error) break;
        await new Promise(r=>setTimeout(r,100));
      }
      assert.equal(entry.serverId,dest.info.serverId);
      assert.equal(entry.error.code,'unsupported_capability');
      const rejection = refusal(entry.error.message);
      assert.equal(rejection.rejectedBy,'manager');
      assert.equal(rejection.missing,dest.info.features.connectedHosts===true?'hostMultiplexing':'connectedHosts');
      assert.equal(entry.status,'offline');
      await assert.rejects(manager.client.openHostRoute(dest.info.serverId,randomUUID()),e=>e.code==='unsupported_capability');
      report.push({operation:'legacy-link',manager:manager.info.serverId,hostId:entry.serverId,
        registrationId:host.registrationId,status:entry.status,code:entry.error.code,...rejection});
      await manager.client.removeHost(host.registrationId);
      console.log(JSON.stringify(report,null,2));
      return;
    }
    for (const kind of routesOnly ? ['latest'] : ['old', 'latest']) {
      step = `reference ${kind}`;
      const peer = await instance(kind);
      peers.push(peer);
      const ref = kind === 'old' ? old : latest;
      assert.equal(peer.info.version, ref.versions.cli);
      for (const key of features) assert.equal(peer.info.features[key], true);
      if (routesOnly || process.argv.includes('--registration-only')) continue;
      assert.equal((await cli(peer, ref, ['host', 'ls'])).code, 'ok');
      const routeId = await peer.client.openHostLink('probe');
      assert(routeId);
      report.push({role: kind, operation: 'hosts.link.open', code: 'ok'});
      peer.client.closeHostRoute(routeId);
      const {sender} = await provenance(peer, kind);
      if (!baseline) {
        for (const caller of [ref,null]) await activeReference(peer,ref,sender.id,caller);
      }
    }
    if (process.argv.includes('--reference-route')) {
      step = 'old manager to latest destination';
      const [a,b] = peers;
      const password = randomUUID();
      assert((await b.client.setDaemonPassword({password})).passwordConfigured);
      const host = await a.client.addHost({connection:`ws://${b.daemon.endpoint}/ws?password=${encodeURIComponent(password)}`});
      for (let n=0;n<100;n++) {
        const entry=(await a.client.listHosts()).hosts[0];
        if (entry.status==='online') break;
        await new Promise(r=>setTimeout(r,100));
      }
      const scope = randomUUID();
      const id = await a.client.openHostRoute(b.info.serverId,scope);
      const transportFactory = old.client.createHostChannelTransport(a.client,b.info.serverId,scope,id);
      const routed = await connectClient(old,a.daemon.endpoint,{clientId:scope,transportFactory,connectTimeoutMs:5000});
      try {
        assert.equal(routed.getLastServerInfoMessage().serverId,b.info.serverId);
        assert.equal((await routed.listHosts()).self.serverId,b.info.serverId);
        report.push({operation:'reference-route',code:'ok',manager:a.info.serverId,hostId:b.info.serverId});
        await referenceDelivery({latest,manager:a,peer:b,report,rpc,referenceManager:true});
      } finally { await routed.close(); await a.client.removeHost(host.registrationId); }
      console.log(JSON.stringify(report,null,2));
      return;
    }
    const node = peers.at(-1);
    step = 'rust manager';
    const manager = await instance('manager');
    peers.push(manager);
    if (!baseline && !routesOnly) {
      for (const origin of peers.slice(0,2)) await registrationSource(origin,manager);
      await registrationSource(manager,node);
      if (process.argv.includes('--registration-only')) {
        console.log(JSON.stringify(report,null,2));
        return;
      }
    }
    if (!baseline) await reordered({manager,latest,old,rpc,report});
    const dest = await instance('destination');
    peers.push(dest);
    assert.notEqual(manager.info.serverId, dest.info.serverId);
    await assert.rejects(connectClient(latest,manager.daemon.endpoint,{clientId:randomUUID()}),
      err=>err.reason==='password_required');
    report.push({operation:'anonymous-hello',hostId:manager.info.serverId,code:'password_required'});
    const {host} = await rpc(manager, 'add-dest', {type: 'hosts.add.request',
      input: {connection: dest.daemon.endpoint, label: 'offline-test'}});
    const {directory} = await rpc(manager, 'list-dest', {type: 'hosts.list.request'});
    assert.equal(directory.self.serverId, manager.info.serverId);
    assert.equal(directory.hosts[0].registrationId, host.registrationId);
    report.push({registrationId: host.registrationId, hostId: directory.hosts[0].serverId, status: directory.hosts[0].status});
    for (const ref of [old, latest]) {
      const update = await cli(manager, ref, ['host', 'update', host.registrationId, '--label', 'updated']);
      if (baseline) {
        assert.equal(update.code, 'unsupported_capability');
        assert.equal(update.reason, 'connectedHosts');
      } else assert.equal(update.code, 'ok');
    }
    if (!baseline) {
      const observation = await rpc(manager, 'watch', {type:'hosts.list.request', observe:true});
      assert(observation.subscriptionId);
      const changes = [];
      const stop = manager.client.subscribeRawMessages(m => {
        if (m.type === 'hosts.changed' && m.payload.subscriptionId === observation.subscriptionId)
          changes.push(m.payload.directory.hosts[0]?.label);
      });
      assert.equal((await cli(manager, null, ['host', 'update', host.registrationId, '--label', 'observed'])).code, 'ok');
      await rpc(manager, 'unwatch', {type:'subscription.release.request', subscriptionId:observation.subscriptionId});
      assert(changes.includes('observed'));
      await manager.client.updateHost(host.registrationId, {label:'released'});
      assert(!changes.includes('released'));
      stop();
      const reconnected = await connectClient(latest, manager.daemon.endpoint, manager.daemon.clientOptions);
      try {
        const current = await reconnected.listHosts();
        assert.equal(current.hosts[0].label,'released');
        assert.equal(current.self.serverId, manager.info.serverId);
        report.push({role:'manager', operation:'watch-release-reconnect', code:'ok'});
      } finally { await reconnected.close(); }
    }
    if (!baseline) {
      step = 'authenticated legacy destination';
      // Replace the hold fixture with an independently authenticated old daemon.
      if (!routesOnly) await peers.shift().close();
      const legacyNode = await instance('legacy-destination');
      peers.push(legacyNode);
      await exerciseRoutes({latest, old, manager, dest, node, legacyNode, cli,
        registration:host.registrationId, report, phase:label=>{step=label;}, rpc, partial});
    }
    await provenance(dest, 'destination');
    console.log(JSON.stringify(report, null, 2));
  } catch (err) {
    failed = true;
    throw err;
  } finally {
    // A single shutdown error must not strand the other isolated daemons or
    // hide the RPC that failed. Never publish worker diagnostics or argv.
    let shutdownFailed = false;
    for (const peer of peers.reverse()) {
      try { await peer.close(); } catch {
        shutdownFailed = true;
        report.push({operation:'shutdown',hostId:peer.info.serverId,code:'cleanup_failed'});
      }
    }
    if (shutdownFailed && !failed) throw new Error('Isolated shutdown failed');
  }
}

try { await direct(); } catch (err) {
  const code = ['permission_denied','unsupported_capability','host_unknown','host_disabled','server_id_mismatch',
    'DAEMON_READY_TIMEOUT','DAEMON_EARLY_EXIT','DAEMON_SHUTDOWN_FAILED','OPERATION_TIMEOUT','PROCESS_TIMEOUT',
    'DAEMON_REQUEST_TIMEOUT','DAEMON_CONNECTION_LOST','INVALID_REQUEST','INTERNAL_ERROR','authentication_failed',
    'host_offline'].includes(err.code) ? err.code : undefined;
  // A diagnostic read after a failed send must not replace the failing step.
  const failed = err.requestId && report.findLast(r=>r.requestId===err.requestId &&
    r.operation===err.requestType && r.code===code);
  console.error(JSON.stringify({step:failed?.operation ?? step, report, failure: err.name, code,
    line: err.stack?.match(/(?:probe|routes|qualified|restart|reordered|behaviors|replay|lookup|ownership|release|scope|receipts)\.mjs:\d+/)?.[0]}));
  process.exitCode = 1;
}
