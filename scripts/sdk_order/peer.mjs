// One FIFO for wire arrivals, SDK callbacks and Promise outcomes. Never search
// ahead for a matching event: an extra, missing or misrouted event must fail.
import assert from 'node:assert/strict';
import { EventEmitter, on, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { Socket } from 'node:net';
import { pathToFileURL } from 'node:url';

const host = '127.0.0.1';
const serverId = 'order-peer';
const clientId = 'order-client';

export async function run(scenario, checkpoint) {
  assert.equal(process.argv[2], '--home');
  assert.equal(process.argv[3], process.cwd());
  assert.equal(process.env.HOME, process.cwd());
  const modules = process.env.SDK_MODULES;
  const manifest = `${modules}/@getpaseo/client/package.json`;
  const { name, version } = JSON.parse(readFileSync(manifest, 'utf8'));
  assert.equal(name, '@getpaseo/client');
  assert.match(version, /^\d+\.\d+\.\d+$/);
  const require = createRequire(manifest);
  const load = specifier => import(pathToFileURL(require.resolve(specifier)));

  // Node's --allow-net has no address filter. Restrict TCP dials in this
  // disposable process, including any attempted fallback during reconnect.
  let port;
  const connect = Socket.prototype.connect;
  Socket.prototype.connect = function (...args) {
    const target = Array.isArray(args[0]) ? args[0][0] : args[0];
    assert.ok(port && target.host === host && Number(target.port) === port && !target.path);
    return connect.apply(this, args);
  };
  const { createHostClient } = await load('@getpaseo/client/node');
  const { WSInboundMessageSchema, WSOutboundMessageSchema } = await load('@getpaseo/protocol/messages');
  const { WebSocketServer } = require('ws');

  const bus = new EventEmitter();
  const queue = on(bus, 'event');
  const emit = (kind, data) => bus.emit('event', kind, data);
  const watch = (key, promise) => promise.then(
    value => emit(`ok:${key}`, value), error => emit(`reject:${key}`, error));
  async function take(kind) {
    checkpoint(kind);
    const { value: [actual, data] } = await queue.next();
    assert.equal(actual, kind);
    return data;
  }

  checkpoint('listen');
  const server = new WebSocketServer({ host, port: 0, path: '/ws', maxPayload: 65536 });
  let client;
  const trace = { schema: 'rp-6m-sdk-order/1', source: '@getpaseo/client/node', sdk: version, events: [] };
  let generation = 0;
  const record = (...fields) => trace.events.push([generation, ...fields]);
  const seen = new Set();
  let socket;
  let activeHooks;
  let connections = 0;
  server.on('connection', (ws, req) => {
    connections++;
    assert.equal(req.headers.authorization, undefined);
    assert.equal(req.headers.cookie, undefined);
    ws.on('error', () => emit('socket-error'));
    ws.on('message', (data, binary) => {
      assert.equal(binary, false);
      const frame = JSON.parse(data.toString());
      WSInboundMessageSchema.parse(frame);
      emit(frame.type === 'hello' ? 'hello' : 'request', { ws, frame });
    });
  });
  function send(type, payload) {
    const frame = { type: 'session', message: { type, payload } };
    WSOutboundMessageSchema.parse(frame);
    socket.send(JSON.stringify(frame));
  }
  async function handshake() {
    await take('connecting');
    const { ws, frame } = await take('hello');
    assert.notEqual(ws, socket);
    socket = ws;
    generation++;
    assert.equal(frame.clientId, clientId);
    assert.equal(frame.protocolVersion, 1);
    assert.equal(frame.auth, undefined);
    assert.equal(frame.capabilities.owned_subscriptions, true);
    send('status', { status: 'server_info', serverId, version, features: { ownedSubscriptions: true } });
    await take('connected');
    assert.equal(client.getLastServerInfoMessage().serverId, serverId);
    assert.equal(connections, generation);
    assert.equal(server.clients.size, 1);
    activeHooks ??= client.transportCleanup.length;
    assert.ok(activeHooks > 0);
    assert.equal(client.transportCleanup.length, activeHooks);
    assert.equal(client.rawMessageListeners.size, 1);
    assert.equal(client.connectionListeners.size, 1);
    record('connected');
  }
  async function disconnect() {
    const closed = once(socket, 'close');
    socket.terminate();
    await Promise.all([take('disconnected'), closed]);
    record('disconnected');
  }
  async function request(type, fields, key) {
    const { ws, frame } = await take('request');
    assert.equal(ws, socket);
    assert.equal(frame.type, 'session');
    const { requestId, ...rest } = frame.message;
    assert.deepEqual(rest, { type, ...fields });
    assert.ok(typeof requestId === 'string' && requestId.length && !seen.has(requestId));
    seen.add(requestId);
    record('request', type, key);
    return requestId;
  }
  async function reply(type, payload, key) {
    send(type, payload);
    // Observe even stale/duplicate frames after the SDK's strict parser.
    assert.deepEqual(await take('raw'), { type, payload });
    record('receive', type, key);
  }

  try {
    await once(server, 'listening');
    server.on('error', () => emit('server-error'));
    port = server.address().port;
    assert.ok(port > 0 && port !== 6767);
    client = createHostClient(`${host}:${port}`, {
      clientId, clientType: 'cli', livenessHeartbeat: false, connectTimeoutMs: 4000,
      reconnect: { enabled: true, baseDelayMs: 10, maxDelayMs: 10 },
      logger: { debug() {}, info() {}, warn() {}, error() { emit('sdk-error'); } },
    });
    const offStatus = client.subscribeConnectionStatus(({ status }) => emit(status));
    const offRaw = client.subscribeRawMessages(message => {
      if (message.type !== 'status') emit('raw', message);
    });
    await take('idle');
    watch('connect', client.connect());
    await handshake();
    await take('ok:connect');
    await scenario({ client, serverId, record, emit, watch, take, request, reply, disconnect, handshake });
    checkpoint('dispose');
    offRaw();
    offStatus();
    assert.equal(client.rawMessageListeners.size, 0);
    assert.equal(client.connectionListeners.size, 0);
    // A successful shutdown must close the peer without server intervention.
    const closed = once(socket, 'close');
    await client.close();
    await closed;
    assert.equal(server.clients.size, 0);
    assert.equal(connections, generation);
    assert.equal(client.getConnectionState().status, 'disposed');
    assert.equal(client.waiters.size, 0);
    assert.equal(client.transportCleanup.length, 0);
    assert.equal(client.reconnectTimeout, null);
    record('listeners-restored');
    record('disposed');
  } finally {
    await client?.close();
    for (const ws of server.clients) ws.terminate();
    await new Promise(resolve => server.close(resolve));
  }
  emit('end');
  await take('end');
  await queue.return();
  return trace;
}
