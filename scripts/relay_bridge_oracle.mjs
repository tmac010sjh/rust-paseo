#!/usr/bin/env node
// Offline differential oracle. Reads installed Node code, but gives its VM only
// fake sockets/timers: no production endpoint or daemon home can be contacted.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { spawnSync } from 'node:child_process';
import vm from 'node:vm';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const packages = process.env.PASEO_NODE_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
const fixturePath = resolve(root, 'crates/paseo-daemon/fixtures/relay-bridge/contracts.json');
const fixture = JSON.parse(readFileSync(fixturePath, 'utf8'));
const version = JSON.parse(readFileSync(resolve(packages, 'server/package.json'), 'utf8')).version;
assert.equal(version, '0.18.2', 'review fixtures before changing the Node oracle version');
const { buildRelayWebSocketUrl } = await import(pathToFileURL(resolve(packages, 'protocol/dist/daemon-endpoints.js')));
const source = readFileSync(resolve(packages, 'server/dist/server/server/relay-transport.js'), 'utf8');
// Evaluate the real module body with the real URL constructor and injected fake
// platform I/O. Fail closed if the module changes to multi-line/dynamic imports.
const body = source.replace(/^import .*;\r?$/gm, '').replace(/^export /gm, '');
assert(!/^import\s|import\(/m.test(body), 'unhandled import in oracle module');
const timers = new Map();
let nextTimer = 0;
const setTimer = (fn, ms) => { const id = ++nextTimer; timers.set(id, { fn, ms }); return id; };
const clearTimer = id => timers.delete(id);
const sockets = [];
const trace = [];
class FakeWebSocket extends EventEmitter {
  static OPEN = 1;
  constructor(url) {
    super(); this.url = url; this.readyState = 0; this.closed = false;
    this.connectionId = new URL(url).searchParams.get('connectionId');
    if (this.connectionId) trace.push({ event: 'open', connectionId: this.connectionId });
    sockets.push(this);
  }
  open() { this.readyState = 1; this.emit('open'); }
  ping() {}
  send() {}
  close(code = 1000, reason = '') {
    if (this.closed) return;
    this.closed = true; this.readyState = 3;
    if (this.connectionId) trace.push({ event: 'close', connectionId: this.connectionId });
    this.emit('close', code, Buffer.from(reason));
  }
  terminate() { this.close(1006); }
}
const quietLogger = { child() { return this; }, info() {}, warn() {}, debug() {} };
const context = vm.createContext({
  Buffer, Date, WebSocket: FakeWebSocket, buildRelayWebSocketUrl,
  setTimeout: setTimer, clearTimeout: clearTimer,
  setInterval: setTimer, clearInterval: clearTimer,
});
const oracle = vm.runInContext(`${body}\n;({ startRelayTransport, tryParseControlMessage });`, context);
const urls = fixture.url_cases.map(c => ({ name: c.name, url: buildRelayWebSocketUrl({ ...c, role: 'server' }) }));
const controls = fixture.control_cases.map(c => ({ name: c.name, message: oracle.tryParseControlMessage(c.raw) }));
assert.deepEqual(JSON.parse(JSON.stringify(controls.map(c => c.message))), fixture.control_cases.map(c => c.expected));
const attachments = [];
const transport = oracle.startRelayTransport({
  logger: quietLogger,
  relayEndpoint: 'mock.invalid:443', relayUseTls: true, serverId: 'fixture-server',
  createWebSocket: url => new FakeWebSocket(url),
  attachSocket: async (_socket, metadata) => attachments.push(metadata),
});
const control = sockets[0];
control.open();
for (const message of fixture.trace) {
  control.emit('message', JSON.stringify(message));
  for (const socket of sockets) {
    if (socket.connectionId && socket.readyState === 0) socket.open();
  }
}
assert.equal(attachments.length, 4);
for (const metadata of attachments) {
  assert.equal(metadata.transport, 'relay');
  assert.equal(metadata.externalSessionKey, `session:${metadata.relayConnectionId}`);
}
const observed = JSON.parse(JSON.stringify({ urls, controls, trace }));
await transport.stop();
assert.equal(timers.size, 0, 'Node transport stop leaked fake timers');
assert(sockets.every(socket => socket.closed), 'Node transport stop leaked sockets');
if (process.argv.includes('--node-only')) {
  console.log(JSON.stringify({ node_only: true, node_version: version, ...observed }, null, 2));
  process.exit(0);
}
const rust = spawnSync('cargo', ['run', '--quiet', '--offline', '--locked', '-p', 'paseo-daemon', '--example', 'relay_bridge_probe'], {
  cwd: root, encoding: 'utf8', maxBuffer: 1024 * 1024,
  env: {
    ...process.env, CARGO_INCREMENTAL: '0', CARGO_BUILD_JOBS: '2',
    CARGO_TARGET_DIR: process.env.CARGO_TARGET_DIR ?? '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge',
  },
});
if (rust.status !== 0) {
  // The probe only consumes checked-in synthetic fixtures; stderr has no home
  // credentials or decrypted application records.
  process.stderr.write(rust.stderr ?? 'Rust probe failed to start\n');
  process.exit(rust.status ?? 1);
}
assert.deepEqual(JSON.parse(rust.stdout), observed, 'Node/Rust relay bridge contract differs');
const result = {
  passed: true, oracle_package: '@getpaseo/server', oracle_version: version,
  network: 'none; fake WebSocket and fake timers only',
  url_cases: urls.length, control_cases: controls.length, routing_events: observed.trace.length,
  attachment_metadata_cases: attachments.length, node_stop_timers_remaining: timers.size,
  e2ee_tested: false,
  excluded_differences: ['exponential retry versus Node linear retry', 'bounded admission and control-generation cleanup', 'legacy enabled fallback belongs to daemon configuration'],
};
const output = resolve(root, 'crates/paseo-daemon/fixtures/relay-bridge/oracle-result.json');
writeFileSync(output, `${JSON.stringify(result, null, 2)}\n`, { mode: 0o644 });
console.log(JSON.stringify(result, null, 2));
