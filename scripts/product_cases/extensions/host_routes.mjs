// One version of the official SDK, two distinct real servers. Never emit raw frames.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {lstatSync, readFileSync, writeFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {hostname} from 'node:os';
import {join} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';
import {pathToFileURL} from 'node:url';

const [base, version, mode, address, target] = process.argv.slice(2);
const home = join(process.cwd(), '.paseo');
const hash = value => createHash('sha256').update(JSON.stringify(value, (_, v) =>
  v && typeof v === 'object' && !Array.isArray(v)
    ? Object.fromEntries(Object.keys(v).sort().map(k => [k, v[k]])) : v)).digest('hex');
const read = file => JSON.parse(readFileSync(file, 'utf8'));
const sequence = trace => trace.map(t => t.side + ':' + t.data.type);
const sent = data => ({side:'in', data});
const received = (type, payload) => ['raw','sdk'].map(side => ({side, data:{type,payload}}));

async function main() {
  assert.equal(process.env.PASEO_HOME, home);
  assert.equal(process.env.PATH, join(process.cwd(), 'empty'));
  for (const pkg of ['client','server','protocol'])
    assert.equal(read(join(base, pkg, 'package.json')).version, version);
  const password = readFileSync(0, 'utf8');
  assert.match(password, /^[a-f0-9]{48}$/);
  if (mode === 'prepare') {
    const path = join(home, 'config.json'), config = read(path);
    const bcrypt = createRequire(join(base, 'server/package.json'))('bcryptjs');
    config.daemon.auth = {password:await bcrypt.hash(password, 10)};
    writeFileSync(path, JSON.stringify(config), {mode:0o600});
    return {prepared:true};
  }
  assert.ok(['first','restart'].includes(mode));
  for (const endpoint of [address,target]) {
    const port = Number(/^127[.]0[.]0[.]1:([1-9][0-9]{0,4})$/.exec(endpoint)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
  }
  assert.notEqual(address, target);
  const {createHostClient, createHostTransportFactory} =
    await import(pathToFileURL(join(base, 'client/dist/node/index.js')));
  const options = {clientType:'cli', connectTimeoutMs:6000, livenessHeartbeat:false,
    reconnect:{enabled:false}, frameCodecs:[], logger:{debug(){},info(){},warn(){},error(){}}};
  const connection = `ws://${target}/ws?password=${password}`;
  const peer = createHostClient(connection, {...options, clientId:'rp13l-direct'});
  const trace = [], factory = createHostTransportFactory(address);
  const record = (side, raw) => {
    const envelope = JSON.parse(typeof raw === 'string' ? raw : Buffer.from(raw).toString());
    if (envelope.type === 'session') trace.push({side, data:envelope.message});
  };
  const key = join(home, 'local-credential');
  assert.equal(lstatSync(key).mode & 0o077, 0);
  const client = createHostClient(address, {...options, clientId:'rp13l-registered',
    localCredential:() => readFileSync(key, 'utf8').trim(),
    transportFactory(options) {
      const transport = factory(options), send = transport.send.bind(transport);
      transport.onMessage(data => record('raw', data));
      transport.send = data => { record('in', data); return send(data); };
      return transport;
    }});
  try {
    await peer.connect();
    const info = peer.getLastServerInfoMessage();
    assert.equal(info.version, version);
    const directory = await peer.listHosts();
    assert.deepEqual(directory, {self:{serverId:info.serverId, label:hostname()}, hosts:[]});
    await client.connect();
    const manager = client.getLastServerInfoMessage();
    assert.notEqual(manager.serverId, info.serverId);
    const greeting = trace.filter(t => t.data.payload?.status === 'server_info');
    assert.equal(greeting.length, 1);
    assert.equal(greeting[0].data.payload.serverId, manager.serverId);
    for (const side of [greeting[0].data.payload, manager, info]) {
      assert.equal(side.features.hostMultiplexing, true);
      assert.equal(side.features.connectedHosts, true);
    }
    trace.length = 0;
    client.subscribeRawMessages(data => trace.push({side:'sdk', data:structuredClone(data)}));
    return await journey(client, trace, manager, info, connection, directory);
  } finally {
    try { await client.close(); } finally { await peer.close(); }
  }
}

async function journey(client, trace, manager, info, connection, directory) {
  const rows = [], requests = new Set(), routes = new Set();
  const serverId = info.serverId, path = join(home, 'hosts.json');
  const self = {serverId:manager.serverId, label:hostname()};
  const input = {connection, sourceKey:'rp13l-route', label:'offline'};
  const take = () => trace.splice(0);
  function requestId(events) {
    const id = events[0].data.requestId;
    assert.match(id, /^\S+$/);
    assert.ok(!requests.has(id));
    requests.add(id);
    return id;
  }
  function rpc(events, request, type, result) {
    const id = requestId(events);
    assert.deepEqual(events, [sent({...request, requestId:id}), ...received(type, {requestId:id, ...result})]);
    return sequence(events);
  }
  async function list() {
    const value = await client.listHosts();
    assert.deepEqual(value.self, self);
    rpc(take(), {type:'hosts.list.request'}, 'hosts.list.response', {directory:value});
    return value.hosts;
  }
  function stored(registrationId, enabled) {
    const stat = lstatSync(path);
    assert.ok(stat.isFile() && (stat.mode & 0o777) === 0o600);
    const saved = read(path);
    assert.equal(saved.length, 1);
    const row = saved[0];
    assert.equal(row.connection, connection);
    assert.equal(row.registrationId, registrationId);
    assert.equal(row.serverId, serverId);
    assert.equal(row.enabled, enabled);
    return row;
  }
  const summary = (registrationId, status, lastOnlineAt) => ({
    registrationId, serverId:status === 'connecting' ? null : serverId,
    source:{id:'owner', key:input.sourceKey}, metadata:{}, label:input.label,
    targetDescription:'ws://' + target, enabled:status !== 'disabled', status,
    lastOnlineAt, nextRetryAt:null, error:null,
  });
  let added;
  if (mode === 'first') {
    assert.deepEqual(await list(), []);
    assert.equal(lstatSync(path, {throwIfNoEntry:false}), undefined);
    added = await client.addHost(input);
    rpc(take(), {type:'hosts.add.request', input}, 'hosts.add.response', {host:added});
    assert.deepEqual(added, summary(added.registrationId, 'connecting', null));
  }
  let online;
  for (let i = 0; i < 240; ++i) {
    const hosts = await list();
    assert.equal(hosts.length, 1);
    if (hosts[0].status === 'online') { online = hosts[0]; break; }
    assert.equal(hosts[0].status, 'connecting');
    await delay(50);
  }
  assert.equal(online?.serverId, serverId);
  assert.ok(Number.isFinite(Date.parse(online.lastOnlineAt)));
  if (Object.hasOwn(online, 'version')) {
    assert.equal(online.version, version);
    assert.equal(online.connectedAt, online.lastOnlineAt);
    assert.deepEqual(online.permissions, info.permissions);
  }
  const {registrationId} = online;
  assert.match(registrationId, /^hst_\S+$/);
  if (added) assert.equal(added.registrationId, registrationId);
  const identity = hash([manager.serverId, serverId, registrationId]);
  const disk = stored(registrationId, true);
  const saved = summary(registrationId, 'online', online.lastOnlineAt);
  const live = Object.hasOwn(online, 'version') ? {
    version, permissions:info.permissions, connectedAt:online.lastOnlineAt} : {};
  assert.deepEqual(online, {...saved, ...live});
  assert.deepEqual(disk, {...saved, connection});
  rows.push({step:mode === 'first' ? 'online' : 'restored', status:online.status,
    source:online.source.id, saved:disk.status, keys:Object.keys(disk), fields:Object.keys(online).sort(),
    permissions:online.permissions, count:1, hostMultiplexing:manager.features.hostMultiplexing});

  const readRequest = requestId => ({type:'session', message:{type:'hosts.list.request', requestId}});
  async function frame(routeId, value, prefix = []) {
    const data = JSON.stringify(value);
    await client.sendHostFrame(routeId, data);
    for (let n = 0; n < 200 && trace.length < prefix.length + 3; ++n) await delay(20);
    const events = take(), reply = events[prefix.length + 1]?.data.payload.data;
    assert.deepEqual(events, [...prefix, sent({type:'hosts.route.frame.request', routeId, data, binary:false}),
      ...received('hosts.route.frame', {subscriptionId:routeId, data:reply, binary:false})]);
    const envelope = JSON.parse(reply);
    assert.deepEqual(envelope, {type:'session', message:envelope.message});
    return {sequence:sequence(events), message:envelope.message};
  }
  async function open(step, scopeId) {
    const routeId = await client.openHostRoute(serverId, scopeId);
    assert.match(routeId, /^\S{1,512}$/);
    assert.ok(!routes.has(routeId));
    routes.add(routeId);
    const opened = rpc(take(), {type:'hosts.route.open.request', serverId, scopeId},
      'hosts.route.open.response', {routeId});
    const hello = await frame(routeId, {type:'hello', clientId:scopeId, clientType:'cli',
      protocolVersion:1, capabilities:{}});
    const payload = hello.message.payload;
    assert.deepEqual(hello.message, {type:'status', payload});
    assert.equal(payload.status, 'server_info');
    assert.equal(payload.version, version);
    assert.equal(payload.serverId, serverId);
    assert.equal(payload.features.connectedHosts, true);
    assert.equal(payload.protocolVersion, 1);
    assert.equal(payload.hostname, hostname());
    const sourceId = 'route:' + [info.sourceId, manager.serverId, online.source.id]
      .map(encodeURIComponent).join(':');
    const {features, permissions} = payload;
    assert.deepEqual(payload, {...info, sourceId, features, permissions});
    const requestId = 'rp13l-read-' + step;
    const read = await frame(routeId, readRequest(requestId));
    assert.deepEqual(read.message, {type:'hosts.list.response', payload:{requestId, directory}});
    rows.push({step, sequence:[...opened, ...hello.sequence, ...read.sequence],
      features:hash(features), permissions, fields:Object.keys(payload).sort(), scope:scopeId,
      hostMultiplexing:features.hostMultiplexing, count:read.message.payload.directory.hosts.length});
    return routeId;
  }
  function close(routeId) {
    client.closeHostRoute(routeId);
    return sent({type:'hosts.route.close.request', routeId});
  }
  async function confirm(step, prefix) {
    assert.deepEqual(await client.listHosts(), {self, hosts:[online]});
    const events = take();
    assert.deepEqual(events.slice(0, prefix.length), prefix);
    rpc(events.slice(prefix.length), {type:'hosts.list.request'}, 'hosts.list.response',
      {directory:{self, hosts:[online]}});
    assert.deepEqual(stored(registrationId, true), disk);
    rows.push({step, sequence:sequence(events), count:1});
  }
  if (mode === 'first') {
    const first = await open('first', 'rp13l-A');
    const sibling = await open('sibling', 'rp13l-B');
    // Keep the sibling live as an ordering control. A reply on the old ID fails
    // the complete trace, even if the fresh ID also receives the expected reply.
    const closed = close(first);
    const data = JSON.stringify(readRequest('rp13l-stale'));
    await client.sendHostFrame(first, data);
    const stale = sent({type:'hosts.route.frame.request', routeId:first, data, binary:false});
    const requestId = 'rp13l-survivor';
    const survivor = await frame(sibling, readRequest(requestId), [closed, stale]);
    assert.deepEqual(survivor.message, {type:'hosts.list.response', payload:{requestId, directory}});
    rows.push({step:'survivor', sequence:survivor.sequence, count:survivor.message.payload.directory.hosts.length});
    const retry = await open('retry', 'rp13l-A');
    await confirm('release', [close(sibling), close(retry)]);
  } else {
    const routeId = await open('reopen', 'rp13l-A');
    await confirm('close', [close(routeId)]);
    const disabled = await client.updateHost(registrationId, {enabled:false});
    const update = rpc(take(), {type:'hosts.update.request', registrationId, patch:{enabled:false}},
      'hosts.update.response', {host:disabled});
    assert.deepEqual(disabled, summary(registrationId, 'disabled', online.lastOnlineAt));
    const disabledDisk = stored(registrationId, false);
    assert.deepEqual(disabledDisk, {...disabled, connection});
    const scopeId = 'rp13l-A';
    let error;
    try { await client.openHostRoute(serverId, scopeId); }
    catch (e) { error = e; }
    assert.equal(error?.code, 'host_disabled');
    assert.equal(error.serverId, serverId);
    assert.equal(error.requestType, 'hosts.route.open.request');
    const rejected = take();
    assert.equal(error.requestId, rejected[0].data.requestId);
    const refusal = rpc(rejected, {type:'hosts.route.open.request', serverId, scopeId}, 'rpc_error',
      {code:error.code, error:error.userMessage, requestType:error.requestType});
    assert.deepEqual(stored(registrationId, false), disabledDisk);
    rows.push({step:'disabled', sequence:[...update,...refusal], code:error.code, keys:Object.keys(disabledDisk),
      error:hash(error.userMessage.replace(serverId, '$destination'))});
    await client.removeHost(registrationId);
    const remove = rpc(take(), {type:'hosts.remove.request', registrationId}, 'hosts.remove.response', {});
    assert.deepEqual(await list(), []);
    assert.deepEqual(read(path), []);
    assert.equal(lstatSync(path).mode & 0o777, 0o600);
    rows.push({step:'removed', sequence:remove, count:0});
  }
  const tag = {'0.21.0':'v021', '0.18.2':'v0182'}[version];
  assert.ok(tag);
  return {identity, rows:rows.map(row => ({...row, boot:mode === 'first' ? 1 : 2,
    case_id:`rp13l.extensions.sdk.hosts.registered.${row.step}.${tag}.r1`}))};
}

try { console.log(JSON.stringify(await main())); }
catch (error) {
  // Any assertion may contain credentials. Only report a source location.
  const line = /host_routes[.]mjs:([0-9]+)/.exec(error.stack)?.[1];
  console.error('route observation failed at ' + (line || 0));
  process.exitCode = 2;
}
