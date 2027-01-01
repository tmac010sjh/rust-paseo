// Same official SDK, same initial files, separate daemon and SDK processes per boot.
import assert from 'node:assert/strict';
import {providerTime} from './timestamp.mjs';
import {createHash} from 'node:crypto';
import {lstatSync, readFileSync, statSync} from 'node:fs';
import {hostname} from 'node:os';
import {startReference} from './reference.mjs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import {isDeepStrictEqual as equal} from 'node:util';

const [base, target, profile, boot] = process.argv.slice(2);
const root = process.cwd(), home = join(root, '.paseo');
const load = file => import(pathToFileURL(join(base, file)));
const hash = value => createHash('sha256').update(JSON.stringify(value, (_, v) =>
  v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(
    Object.keys(v).sort().map(k => [k, v[k]])) : v)).digest('hex');

// Only field names, value types and fingerprints leave this worker.
function fields(value, path = [], out = {}) {
  assert.ok(value && typeof value === 'object' && !Array.isArray(value));
  for (const [key, child] of Object.entries(value)) {
    assert.match(key, /^[a-zA-Z0-9_$.-]+$/);
    const name = [...path, key].join('.');
    assert.ok(!Object.hasOwn(out, name));
    if (child && typeof child === 'object' && !Array.isArray(child) && Object.keys(child).length) {
      fields(child, [...path, key], out);
    } else {
      out[name] = {type: child === null ? 'null' : Array.isArray(child) ? 'array' : typeof child,
        sha256: hash(child)};
    }
  }
  return out;
}

async function http(address, path) {
  try {
    const r = await fetch('http://' + address + path, {redirect: 'manual',
      headers: {Accept: 'text/html'}, signal: AbortSignal.timeout(5000)});
    let body = await r.text();
    if (path === '/api/health' && r.status === 200) {
      const health = JSON.parse(body);
      assert.equal(new Date(health.timestamp).toISOString(), health.timestamp);
      body = body.replace(JSON.stringify(health.timestamp), '"$time"');
    }
    const marker = '<script>window.__PASEO_INITIAL_DAEMON_CONNECTION__=';
    if (body.startsWith(marker)) {
      const hint = JSON.parse(body.slice(marker.length, body.indexOf('</script>')));
      assert.equal(hint.listen, address);
      assert.equal(hint.useTls, false);
      body = body.replace(JSON.stringify(address), '"$listen"');
    }
    return {status: r.status, content: r.headers.get('content-type'), body: hash(body),
      index: body.endsWith('<html>rp13l</html>')};
  } catch (e) {
    if (!['UND_ERR_SOCKET', 'ECONNRESET'].includes(e.cause?.code)) throw e;
    return {closed: true};
  }
}

function session(data) {
  const frame = JSON.parse(typeof data === 'string' ? data : Buffer.from(data).toString());
  return frame.type === 'session' ? frame.message : null;
}

// Index envelope and payload members independently of the full trace digest.
// Do not enumerate arbitrary nested dictionaries (e.g. user-defined metadata).
function members({trace, result, failure}) {
  const out = {};
  function record(prefix, value) {
    if (value === undefined) return;
    out[prefix] = value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value;
  }
  function object(prefix, value) {
    record(prefix, value);
    if (!value || typeof value !== 'object' || Array.isArray(value)) return;
    for (const [k, child] of Object.entries(value)) {
      assert.match(k, /^[a-zA-Z0-9_$-]+$/);
      record(prefix + '.' + k, child);
    }
  }
  trace.forEach(({side,data}, i) => {
    object(side + '.' + i, data);
    object(side + '.' + i + '.payload', data.payload);
  });
  object('result', result);
  object('error', failure);
  return out;
}

function observe(trace, name, id, result, failure, expected) {
  const sent = trace.filter(t => t.side === 'in').map(t => t.data);
  const raw = trace.filter(t => t.side === 'raw').map(t => t.data);
  const sdk = trace.filter(t => t.side === 'sdk').map(t => t.data);
  const rid = sent[0]?.requestId;
  const generated = name === 'plugins';
  const correlated = sent.length === 1 && (generated ? typeof rid === 'string' && !!rid : rid === id)
    && raw.length === 1 && sdk.length === 1 && [raw[0], sdk[0]].every(m => m.payload?.requestId === rid);
  const ok = !failure && correlated && expected === raw[0].type && expected === sdk[0].type;
  const payload = raw[0]?.payload;
  // Fold only the SDK-generated plugin ID and a validated provider lookup timestamp.
  const clean = JSON.parse(JSON.stringify({trace, result, failure}, (key, value) => {
    if (key === 'requestId' && generated && correlated && value === rid) return '$id';
    return value;
  }));
  if (name === 'providers' && ok) providerTime(clean);
  const row = {name, correlated, ok, sequence: trace.map(t => t.side + ':' + t.data.type),
    digest: hash(clean), members: members(clean),
    result: failure ? 'error' : result === null ? 'null' : Array.isArray(result) ? 'array' : typeof result,
    error: failure ? hash(clean.failure) : null};
  if (name === 'paused' || name === 'retry' || name === 'reopen') {
    const {runs, ...record} = JSON.parse(readFileSync(join(home, 'schedules/rp13l-paused.json')));
    const want = {requestId: id, error: null, schedules: [record]};
    row.count = Array.isArray(result?.schedules) ? result.schedules.length : null;
    row.ok &&= equal(result, want) && equal(raw[0], {type: expected, payload: want}) && equal(raw, sdk);
  } else if (name === 'config') {
    row.wire = fields(payload?.config ?? {});
    row.sdk = fields(result?.config ?? {});
    row.ok &&= !!payload?.config && !!result?.config;
  } else if (name === 'providers') {
    function directory(list) {
      return (list ?? []).map(p => {
        assert.match(p.provider, /^[a-zA-Z0-9_-]+$/);
        assert.equal(typeof p.available, 'boolean');
        return [p.provider, p.available];
      });
    }
    row.availability = {wire: directory(payload?.providers), sdk: directory(result?.providers)};
    row.ids = row.availability.sdk.map(([name]) => name);
    row.ok &&= row.ids.length > 0 && equal(row.availability.wire,row.availability.sdk);
  } else if (name === 'plugins' || name === 'speech') {
    row.count = Array.isArray(result) ? result.length : null;
    row.ok &&= row.count !== null;
  }
  return row;
}

// Use the greeting's own connection. An empty list cannot prove host management or routing.
async function emptyDirectory(client, trace, info) {
  const path = join(home, 'hosts.json');
  assert.equal(lstatSync(path, {throwIfNoEntry:false}), undefined);
  const sdk = client.getLastServerInfoMessage();
  assert.equal(info.features.connectedHosts, true);
  assert.equal(sdk.features.connectedHosts, true);
  assert.match(info.serverId, /\S/);
  assert.equal(sdk.serverId, info.serverId);
  trace.length = 0;
  const result = await client.listHosts();
  const requestId = trace[0]?.data.requestId;
  assert.match(requestId, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  const directory = {self:{serverId:info.serverId, label:hostname()}, hosts:[]};
  const reply = {type:'hosts.list.response', payload:{requestId, directory}};
  assert.deepEqual(trace, [
    {side:'in', data:{type:'hosts.list.request', requestId}},
    {side:'raw', data:reply}, {side:'sdk', data:reply},
  ]);
  assert.deepEqual(result, directory);
  assert.equal(lstatSync(path, {throwIfNoEntry:false}), undefined);
  const tag = {'0.21.0':'v021', '0.18.2':'v0182'}[profile];
  assert.ok(tag);
  return {case_id:`rp13l.extensions.sdk.hosts.empty.${boot}.${tag}.r1`,
    sequence:trace.map(t => t.side + ':' + t.data.type), count:result.hosts.length,
    server_sha256:hash(info.serverId), request_sha256:hash(requestId)};
}

// A physical link exercises a routed hello, not a successful registered-host route.
async function hostMultiplexing(client, trace, info) {
  const tag = {'0.21.0':'v021', '0.18.2':'v0182'}[profile];
  assert.ok(tag);
  const capability = {wire:info.features.hostMultiplexing,
    sdk:client.getLastServerInfoMessage().features.hostMultiplexing};
  assert.deepEqual(capability, {wire:true, sdk:true});
  const sequence = entries => entries.map(t => t.side + ':' + t.data.type);
  const sent = data => ({side:'in', data});
  const received = (type, payload) => ['raw','sdk'].map(side => ({side, data:{type,payload}}));
  const channelId = `rp13l-host-link-${boot}`;
  trace.length = 0;
  const routeId = await client.openHostLink(channelId);
  assert.match(routeId, /^\S{1,512}$/);
  const opened = trace.splice(0), openId = opened[0].data.requestId;
  assert.match(openId, /^\S+$/);
  assert.deepEqual(opened, [
    sent({type:'hosts.link.open.request', channelId, requestId:openId}),
    ...received('hosts.link.open.response', {requestId:openId, routeId})]);

  const data = JSON.stringify({type:'hello', clientId:'rp13l-route',
    clientType:'cli', protocolVersion:1, capabilities:{}});
  await client.sendHostFrame(routeId, data);
  for (let n = 0; n < 60 && trace.length < 3; ++n)
    await new Promise(resolve => setTimeout(resolve, 25));
  const hello = trace.splice(0), reply = hello[1]?.data.payload.data;
  assert.deepEqual(hello, [
    sent({type:'hosts.route.frame.request', routeId, data, binary:false}),
    ...received('hosts.route.frame', {subscriptionId:routeId, data:reply, binary:false})]);
  const frame = JSON.parse(reply), payload = frame.message.payload;
  assert.deepEqual(frame, {type:'session', message:{type:'status', payload}});
  assert.equal(payload.status, 'server_info');
  assert.equal(payload.serverId, info.serverId);
  assert.equal(payload.features.connectedHosts, true);

  const serverId = 'rp13l-missing-host', scopeId = `rp13l-missing-${boot}`;
  const requestType = 'hosts.route.open.request';
  let refusal;
  try {
    await client.openHostRoute(serverId, scopeId);
  } catch (error) {
    assert.equal(error.serverId, serverId);
    refusal = {requestId:error.requestId, requestType:error.requestType, code:error.code, error:error.userMessage};
  }
  const rejected = trace.splice(0);
  assert.equal(refusal?.code, 'host_unknown');
  assert.equal(refusal.requestType, requestType);
  assert.match(refusal.requestId, /^\S+$/);
  assert.deepEqual(rejected, [
    sent({type:requestType, serverId, scopeId, requestId:refusal.requestId}),
    ...received('rpc_error', refusal)]);

  // closeHostRoute only sends. Keep recording through the next correlated reply.
  client.closeHostRoute(routeId);
  const directory = await client.listHosts();
  assert.deepEqual(directory, {self:{serverId:info.serverId, label:hostname()}, hosts:[]});
  const closed = trace.splice(0), requestId = closed[1].data.requestId;
  assert.match(requestId, /^\S+$/);
  assert.equal(new Set([openId, refusal.requestId, requestId]).size, 3);
  const notifications = closed.slice(2, -2);
  if (notifications.length) assert.deepEqual(notifications, received('hosts.route.closed',
    {subscriptionId:routeId, code:'host_offline', message:'Host channel closed'}));
  assert.deepEqual(closed, [
    sent({type:'hosts.route.close.request', routeId}), sent({type:'hosts.list.request', requestId}),
    ...notifications, ...received('hosts.list.response', {requestId, directory})]);
  const {connectedHosts, hostMultiplexing: nested} = payload.features;
  return {
    case_id:`rp13l.extensions.sdk.hosts.route.${boot}.${tag}.r1`, capability,
    open:{sequence:sequence(opened)},
    hello:{sequence:sequence(hello), frame:payload.status, destination_sha256:hash(payload.serverId),
      features:{connectedHosts, hostMultiplexing:nested}, features_sha256:hash(payload.features)},
    refusal:{sequence:sequence(rejected), code:refusal.code, request_type:refusal.requestType,
      error_sha256:hash(refusal.error)},
    close:{sequence:sequence(closed), events:notifications.length},
  };
}

async function main() {
  assert.equal(process.env.PASEO_HOME, home);
  assert.equal(process.env.PATH,join(root,'empty'));
  assert.ok(['1','2','3'].includes(boot));
  for (const pkg of ['server', 'client', 'protocol']) {
    assert.equal(JSON.parse(readFileSync(join(base, pkg, 'package.json'))).version, profile);
  }
  const {createHostClient, createHostTransportFactory} = await load('client/dist/node/index.js');
  let server, client;
  try {
    if (target === 'reference') server = await startReference(base,home);
    const address = server ? '127.0.0.1:' + server.port : target;
    const port = Number(/^127[.]0[.]0[.]1:([1-9][0-9]{0,4})$/.exec(address)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    const pages = {};
    for (const path of ['/', '/rp13l-view', '/api/health', '/health', '/metrics', '/diagnostics',
      '/diagnostics/timeline']) pages[path] = await http(address,path);
    const key = join(home, 'local-credential');
    assert.equal(statSync(key).mode & 0o077, 0);
    const trace = [], factory = createHostTransportFactory(address);
    function record(side, data) {
      if (data) trace.push({side, data: structuredClone(data)});
    }
    client = createHostClient(address, {clientId:'rp13l', clientType:'cli',
      localCredential: () => readFileSync(key,'utf8').trim(), connectTimeoutMs:5000,
      livenessHeartbeat:false, reconnect:{enabled:false}, frameCodecs:[],
      logger:{debug(){},info(){},warn(){},error(){}},
      transportFactory(options) {
        const transport = factory(options), send = transport.send.bind(transport);
        transport.onMessage(data => record('raw', session(data)));
        transport.send = data => { record('in', session(data)); return send(data); };
        return transport;
      }});
    await client.connect();
    const info = trace.filter(t => t.side === 'raw' && t.data.payload?.status === 'server_info');
    assert.equal(info.length, 1);
    const features = {wire: fields(info[0].data.payload.features),
      sdk: fields(client.getLastServerInfoMessage().features)};
    const greeting = trace.map(t => t.side + ':' + t.data.type);
    client.subscribeRawMessages(data => record('sdk', data));
    const settings = [
      ['config','get_daemon_config_response', id => client.getDaemonConfig(id)],
      ['providers','list_available_providers_response', requestId => client.listAvailableProviders({requestId})],
    ];
    const operations = boot === '1' ? [
      ['paused','schedule/list/response', id => client.scheduleList(id)],
      ['retry','schedule/list/response', id => client.scheduleList(id)],
      ...settings,
      ['plugins','plugin.list.response', () => client.listPlugins()],
      ['speech','speech.local_models.list.response', id => client.listLocalSpeechModels(id)],
    ] : boot === '2' ? [['reopen','schedule/list/response',id => client.scheduleList(id)], ...settings] : settings;
    const rows = [];
    for (const [name, response, perform] of operations) {
      trace.length = 0;
      let result, failure, timer;
      const id = 'rp13l-' + name;
      try {
        result = await Promise.race([perform(id), new Promise((_,reject) => {
          timer = setTimeout(() => reject(Error('deadline')), 6000);
        })]);
      } catch (e) {
        if (e.message === 'deadline') throw e;
        failure = {name:e.name, message:e.message, code:e.code, requestId:e.requestId, requestType:e.requestType};
      } finally { clearTimeout(timer); }
      assert.ok(client.isConnected);
      rows.push(observe(trace, name, id, result, failure, response));
    }
    const host_directory = await emptyDirectory(client, trace, info[0].data.payload);
    const host_multiplexing = await hostMultiplexing(client, trace, info[0].data.payload);
    return {features,greeting,pages,rows,host_directory,host_multiplexing};
  } finally {
    try { await client?.close(); } finally { await server?.close(); }
  }
}

try { console.log(JSON.stringify(await main())); }
catch (error) {
  // Never print assertion arguments, transport data, SDK errors or local credentials.
  const line = /observe[.]mjs:([0-9]+)/.exec(error.stack)?.[1];
  console.error('isolated observation failed at ' + (line || 'setup'));
  process.exitCode = 2;
}
