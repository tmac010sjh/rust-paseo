// Shared loopback fixture for W3.2 independent Node oracle and release measures.
// Only reads installed packages. All identities and credentials live in a private
// disposable home; no online endpoint, production port, or default Paseo home.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdtemp, writeFile, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL, fileURLToPath } from 'node:url';

export const root = fileURLToPath(new URL('../', import.meta.url));
export const packages = process.env.PASEO_NODE_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
const require = createRequire(join(packages, 'relay/package.json'));
export const { WebSocket, WebSocketServer } = require('ws');
const load = (pkg, file) => import(pathToFileURL(join(packages, pkg, 'dist', file)).href);
export const [crypto, secure, legacy, sdk, admission] = await Promise.all([
  load('relay', 'crypto.js'), load('relay', 'secure-channel.js'),
  load('relay', 'encrypted-channel.js'), load('client', 'daemon-client.js'),
  load('server', 'server/server/session-admission-auth.js'),
]);
for (const pkg of ['relay', 'client', 'server', 'protocol']) {
  assert.equal(JSON.parse(await readFile(join(packages, pkg, 'package.json'))).version, '0.18.2');
}
export const quiet = { debug() {}, info() {}, warn() {}, error() {} };
export function deadline(promise, label, ms = 10_000) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => { timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms); }),
  ]).finally(() => clearTimeout(timer));
}
export class Inbox {
  items = [];
  waiters = [];
  ended = false;
  push(value) {
    const n = this.waiters.findIndex(w => w.filter(value));
    if (n < 0) this.items.push(value);
    else this.waiters.splice(n, 1)[0].resolve(value);
  }
  end() {
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) waiter.reject(new Error('loopback peer closed'));
  }
  async take(filter = () => true) {
    const n = this.items.findIndex(filter);
    if (n >= 0) return this.items.splice(n, 1)[0];
    if (this.ended) throw new Error('loopback peer closed');
    const waiter = { filter };
    const promise = new Promise((resolve, reject) => Object.assign(waiter, { resolve, reject }));
    this.waiters.push(waiter);
    try { return await deadline(promise, 'loopback message'); }
    finally { this.waiters = this.waiters.filter(w => w !== waiter); }
  }
}
export function closed(ws) {
  if (ws.readyState === WebSocket.CLOSED) return Promise.resolve();
  return deadline(new Promise(resolve => ws.once('close', resolve)), 'websocket close');
}
export async function connect(url) {
  // Accept exactly the ephemeral listener supplied by the fixture.
  const target = new URL(url);
  assert.equal(target.hostname, '127.0.0.1');
  assert.notEqual(target.port, '6767');
  const ws = new WebSocket(url);
  await deadline(new Promise((resolve, reject) => {
    ws.once('open', resolve); ws.once('error', reject);
  }), 'loopback upgrade');
  return ws;
}
export class MockRelay {
  controls = new Inbox();
  routes = new Map();
  wireFrames = 0;
  generations = 0;
  async start() {
    this.wss = new WebSocketServer({ host: '127.0.0.1', port: 0, maxPayload: 256 * 1024 });
    this.wss.on('connection', (ws, request) => this.accept(ws, request));
    await deadline(new Promise((resolve, reject) => {
      this.wss.once('listening', resolve); this.wss.once('error', reject);
    }), 'mock bind');
    this.endpoint = `127.0.0.1:${this.wss.address().port}`;
  }
  url() { return `ws://${this.endpoint}/ws?serverId=loopback-oracle&role=client&v=2`; }
  accept(ws, request) {
    const url = new URL(request.url, `ws://${this.endpoint}`);
    assert.equal(url.pathname, '/ws');
    assert.equal(url.searchParams.get('serverId'), 'loopback-oracle');
    assert.equal(url.searchParams.get('v'), '2');
    // No daemon credential in relay HTTP headers, URL or WebSocket protocol.
    assert(!request.headers.authorization && !request.headers['sec-websocket-protocol']);
    assert(!url.searchParams.has('token') && !url.searchParams.has('password'));
    ws.on('error', () => {});
    ws._socket.setNoDelay(true);
    if (url.searchParams.get('role') === 'server' && !url.searchParams.has('connectionId')) {
      this.control = ws;
      this.generations++;
      this.controlMessages = new Inbox();
      const messages = this.controlMessages;
      ws.on('message', data => messages.push(JSON.parse(data.toString())));
      ws.on('close', () => messages.end());
      ws.send(JSON.stringify({ type: 'sync', connectionIds: [] }));
      this.controls.push(ws);
      return;
    }
    let route;
    let side;
    if (url.searchParams.get('role') === 'client') {
      const id = randomUUID();
      route = { id, waiting: [], client: ws };
      this.routes.set(id, route);
      side = 'client';
    } else {
      assert.equal(url.searchParams.get('role'), 'server');
      route = this.routes.get(url.searchParams.get('connectionId'));
      assert(route, 'data connection must have a waiting client');
      route.daemon = ws;
      side = 'daemon';
    }
    const other = () => route[side === 'client' ? 'daemon' : 'client'];
    ws.on('message', (data, binary) => {
      this.wireFrames++;
      // Only synthetic handshake or ciphertext may pass through the relay.
      assert([this.token, ...(this.secrets ?? [])].filter(Boolean).every(secret => !data.includes(Buffer.from(secret))), 'credential escaped E2EE');
      assert(!data.includes(Buffer.from('project.list.request')), 'RPC escaped E2EE');
      const target = other();
      if (target?.readyState === WebSocket.OPEN) target.send(data, { binary });
      else {
        assert(route.waiting.length < 8, 'mock pending handshake is bounded');
        route.waiting.push([data, binary]);
      }
    });
    ws.on('close', () => {
      if (route.finished) return;
      route.finished = true;
      this.routes.delete(route.id);
      const target = other();
      // A transport loss cancels the pair, preserving binary opcodes and never
      // pretending to understand Noise or forwarding close diagnostics.
      if (target && target.readyState !== WebSocket.CLOSED) target.terminate();
      if (this.control?.readyState === WebSocket.OPEN)
        this.control.send(JSON.stringify({ type: 'disconnected', connectionId: route.id }));
    });
    if (side === 'client') {
      assert.equal(this.control?.readyState, WebSocket.OPEN, 'daemon control must be ready');
      this.control.send(JSON.stringify({ type: 'connected', connectionId: route.id }));
    } else {
      for (const [data, binary] of route.waiting.splice(0)) ws.send(data, { binary });
    }
  }
  async pong() {
    this.control.send(JSON.stringify({ type: 'ping' }));
    const pong = await this.controlMessages.take(m => m.type === 'pong');
    assert(Number.isSafeInteger(pong.ts));
  }
  async reconnect() {
    const dataClosed = [...this.routes.values()].map(r => closed(r.client));
    this.control.terminate();
    await deadline(Promise.all(dataClosed), 'generation cancellation');
    await this.controls.take();
    await this.pong();
  }
  async stop() {
    for (const ws of this.wss.clients) ws.terminate();
    await deadline(new Promise(resolve => this.wss.close(resolve)), 'mock shutdown');
  }
}
export async function fixture({ binary, relay = true, protectedOnly = true, legacyConfig = false, authConfig } = {}) {
  const home = await mkdtemp(join(tmpdir(), 'rp3b-relay-'));
  const mock = relay ? new MockRelay() : null;
  let child;
  let output;
  try {
    if (mock) await mock.start();
    const token = randomBytes(32).toString('base64url');
    const keys = crypto.generateKeyPair();
    const document = { v: 2, publicKeyB64: crypto.exportPublicKey(keys.publicKey), secretKeyB64: crypto.exportSecretKey(keys.secretKey) };
    const config = { daemon: { relay: relay ? {
      ...(legacyConfig ? {} : { enabled: true }), endpoint: mock.endpoint,
      publicEndpoint: 'advertised.invalid:443', useTls: false, publicUseTls: true,
      requireProtectedSecurity: protectedOnly,
    } : { enabled: false }, ...(authConfig === undefined ? {} : { auth: authConfig }) } };
    await writeFile(join(home, 'config.json'), JSON.stringify(config), { mode: 0o600 });
    await writeFile(join(home, 'local-credential'), `${token}\n`, { mode: 0o600 });
    if (relay) {
      await writeFile(join(home, 'server-id'), 'loopback-oracle\n', { mode: 0o600 });
      await writeFile(join(home, 'daemon-keypair.json'), JSON.stringify(document), { mode: 0o600 });
      mock.token = token;
    }
    const executable = binary ?? process.env.PASEO_RELAY_DAEMON ?? resolve(process.env.CARGO_TARGET_DIR ?? '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge', 'debug/paseo-daemon');
    child = spawn(executable, ['--home', home, '--listen', '127.0.0.1:0', '--worker-threads', '4'], {
      cwd: root, env: { ...process.env, HOME: home, PASEO_HOME: home }, stdio: ['ignore', 'pipe', 'pipe'],
    });
    const exited = new Promise((resolve, reject) => {
      child.once('exit', (code, signal) => resolve({ code, signal })); child.once('error', reject);
    });
    // Capture diagnostics only in memory, never store or echo credentials.
    let stderr = '';
    child.stderr.on('data', data => { stderr = (stderr + data).slice(-4096); });
    const lines = new Inbox();
    output = createInterface({ input: child.stdout });
    output.on('line', line => lines.push(line));
    output.on('close', () => lines.end());
    const ready = JSON.parse(await lines.take());
    assert.equal(ready.event, 'listening');
    assert.deepEqual(Object.keys(ready).sort(), ['address', 'event']);
    assert(ready.address.startsWith('127.0.0.1:') && !ready.address.endsWith(':6767'));
    if (mock) await mock.controls.take();
    let stopped = false;
    return {
      home, mock, child, token, publicKey: document.publicKeyB64, address: ready.address,
      async stop() {
        if (stopped) return;
        const peersClosed = mock ? [...mock.wss.clients].map(ws => closed(ws)) : [];
        child.kill('SIGTERM');
        assert.deepEqual(await deadline(exited, 'SIGTERM exit', 15_000), { code: 0, signal: null });
        await Promise.all(peersClosed);
        if (mock) {
          assert.equal(mock.routes.size, 0, 'SIGTERM must reclaim all data routes');
          assert.equal(mock.wss.clients.size, 0, 'SIGTERM must reclaim relay sockets');
          const persisted = JSON.parse(await readFile(join(home, 'daemon-keypair.json')));
          assert(persisted.publicKeyB64 === document.publicKeyB64 && persisted.secretKeyB64 === document.secretKeyB64, 'configured daemon identity must be reused');
        } else {
          await assert.rejects(readFile(join(home, 'daemon-keypair.json')), { code: 'ENOENT' });
          // server-id belongs to public dispatcher identity even without relay.
          assert((await readFile(join(home, 'server-id'), 'utf8')).trim().length > 0);
        }
        const secrets = [token, document.secretKeyB64, authConfig?.password].filter(Boolean);
        assert(secrets.every(secret => !stderr.includes(secret)), 'diagnostics must omit secrets');
        stopped = true;
      },
      async cleanup() {
        try { if (!stopped && child.exitCode === null) { child.kill('SIGKILL'); await deadline(exited, 'cleanup exit'); } }
        finally { output.close(); if (mock) await mock.stop(); await rm(home, { recursive: true, force: true }); }
      },
    };
  } catch (error) {
    child?.kill('SIGKILL'); output?.close();
    if (mock?.wss) await mock.stop();
    await rm(home, { recursive: true, force: true });
    throw error;
  }
}
export class JsonPeer {
  messages = new Inbox();
  opened = new Inbox();
  nextId = 0;
  static async open(f, { local = false, legacyMode = false, token = f.token, auth, helloPatch = {} } = {}) {
    const peer = new JsonPeer();
    peer.ws = new WebSocket(local ? `ws://${f.address}/ws` : f.mock.url());
    const ended = () => { peer.messages.end(); peer.opened.end(); };
    peer.ws.on('close', () => { peer.transport?.onclose?.(1006, 'fixture transport ended'); ended(); });
    peer.ws.on('error', ended);
    peer.ws.on('message', (data, binary) => {
      if (local) peer.messages.push(JSON.parse(data.toString()));
      else peer.transport.onmessage?.({ data: binary ? data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) : data.toString(), isBinary: binary });
    });
    await deadline(new Promise(resolve => peer.ws.once('open', resolve)), 'client upgrade');
    if (local) peer.send = value => peer.ws.send(JSON.stringify(value));
    else {
      peer.transport = {
        send: data => peer.ws.send(data),
        close: (code = 1000) => peer.ws.close(code),
      };
      const events = {
        onopen: () => peer.opened.push(true),
        onmessage: data => peer.messages.push(JSON.parse(data)),
        onclose: ended,
        onerror: () => {},
      };
      peer.channel = legacyMode
        ? await legacy.createClientChannel(peer.transport, f.publicKey, events)
        : await secure.openClientSecureChannel(peer.transport, { daemonPublicKeyB64: f.publicKey, minimumMode: 'protected', events });
      await peer.opened.take();
      if (!legacyMode) assert.equal(peer.channel.securityMode(), 'protected');
      peer.send = value => peer.channel.send(JSON.stringify(value));
    }
    await peer.send({ type: 'hello', clientId: 'node-oracle', clientType: 'cli', protocolVersion: 1,
      ...(auth !== undefined ? { auth } : token === null ? {} : { auth: { kind: 'localCredential', token } }),
      ...helloPatch,
    });
    peer.initial = await peer.messages.take();
    return peer;
  }
  async rpc(request) {
    const requestId = request.requestId ?? `node-${++this.nextId}`;
    await this.send({ type: 'session', message: { ...request, requestId } });
    const result = await this.messages.take(m => m.type === 'session' && m.message?.payload?.requestId === requestId);
    assert(result.message.type !== 'error', 'RPC must not fail');
    return result.message;
  }
  async close() {
    const ending = closed(this.ws);
    if (this.channel) this.channel.close(); else this.ws.close();
    await ending;
  }
}
