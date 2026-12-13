#!/usr/bin/env node
// Real @getpaseo/relay differential oracle. Only synthetic keys and stdio pipes;
// no sockets, production Paseo homes, npm installs, or changes to the reference.
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';
import path from 'node:path';
import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';

const dist = process.env.PASEO_RELAY_DIST ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/relay/dist';
const load = name => import(pathToFileURL(path.join(dist, name)).href);
const [crypto, noise, records, secure, legacy] = await Promise.all([
  load('crypto.js'), load('noise/index.js'), load('protected-records.js'),
  load('secure-channel.js'), load('encrypted-channel.js'),
]);
const wireBase64 = await load('base64.js');
const packageInfo = JSON.parse(await readFile(path.join(dist, '../package.json'), 'utf8'));
const expectedVersion = process.env.PASEO_RELAY_VERSION ?? '0.18.2';
if (!['0.18.2', '0.21.0'].includes(expectedVersion) || packageInfo.version !== expectedVersion) {
  throw new Error(`expected read-only @getpaseo/relay v${expectedVersion}`);
}
const binary = process.argv[2];
if (!binary) throw new Error('usage: node node_interop.mjs /absolute/path/to/paseo-relay-interop');
const child = spawn(binary, [], { stdio: ['pipe', 'pipe', 'pipe'] });
const lines = createInterface({ input: child.stdout });
let pending = null;
let stderr = '';
child.stderr.on('data', data => { stderr += data.toString(); });
lines.on('line', text => {
  if (!pending) throw new Error('unsolicited peer response');
  const { resolve, reject, timer } = pending;
  pending = null;
  clearTimeout(timer);
  try { resolve(JSON.parse(text)); } catch { reject(new Error('invalid peer JSON')); }
});
child.on('error', error => pending?.reject(error));
child.on('exit', code => { if (pending) pending.reject(new Error(`peer exited (${code})`)); });
const rpc = request => new Promise((resolve, reject) => {
  if (pending) throw new Error('RPCs must be sequential');
  const timer = setTimeout(() => reject(new Error('peer response deadline exceeded')), 15000);
  pending = { resolve, reject, timer };
  child.stdin.write(JSON.stringify(request) + '\n');
});
const check = (value, label) => { if (!value) throw new Error(label); };
const b64 = data => Buffer.from(data).toString('base64');
const bytes = text => new Uint8Array(Buffer.from(text, 'base64'));
const eq = (a, b, label) => check(Buffer.from(a).equals(Buffer.from(b)), label);
const arrayBuffer = data => Uint8Array.from(data).buffer;
const wire = data => typeof data === 'string' ? { text: data } : { binary: b64(new Uint8Array(data)) };
const inbound = data => data.text !== undefined
  ? { data: data.text, isBinary: false }
  : { data: arrayBuffer(bytes(data.binary)), isBinary: true };
const appValue = frame => frame.kind === 'text'
  ? Buffer.from(frame.data, 'base64').toString('utf8') : arrayBuffer(bytes(frame.data));
const appFrame = data => typeof data === 'string'
  ? { kind: 'text', data: b64(Buffer.from(data)) } : { kind: 'binary', data: b64(new Uint8Array(data)) };
const fixedPair = n => {
  const secretKey = new Uint8Array(32).fill(n);
  // Generate the public key using the real implementation's X25519 dependency.
  return { secretKey, publicKey: x25519.getPublicKey(secretKey) };
};
const require = createRequire(path.join(dist, 'noise/index.js'));
const { x25519 } = await import(pathToFileURL(require.resolve('@noble/curves/ed25519.js')).href);
let vectorCount = 0;
let frameCount = 0;
let caseCount = 0;
const wireOpcodes = { node_text: 0, node_binary: 0, rust_text: 0, rust_binary: 0 };

async function vectors() {
  const v = await rpc({ op: 'vectors' });
  check(!v.error, 'Rust vector generation');
  const s = fixedPair(1);
  check(v.publicKey === crypto.exportPublicKey(s.publicKey), 'X25519 public key bytes');
  const exported = { v: 2, publicKeyB64: crypto.exportPublicKey(s.publicKey), secretKeyB64: crypto.exportSecretKey(s.secretKey) };
  check(v.document.v === 2 && v.document.publicKeyB64 === exported.publicKeyB64 && v.document.secretKeyB64 === exported.secretKeyB64, 'daemon document v2 export');
  const generated = crypto.generateKeyPair();
  const imported = await rpc({ op: 'keys', document: { v: 2, publicKeyB64: crypto.exportPublicKey(generated.publicKey), secretKeyB64: crypto.exportSecretKey(generated.secretKey) } });
  check(!imported.error && imported.publicKey === crypto.exportPublicKey(generated.publicKey), 'Node keypair imported into Rust');
  eq(crypto.importSecretKey(imported.document.secretKeyB64), generated.secretKey, 'Rust secret export accepted by Node');
  const i = noise.createNoiseInitiator({ remoteStatic: s.publicKey, prologue: Buffer.from('paseo-relay-e2ee/1'), ephemeral: fixedPair(2) });
  const r = noise.createNoiseResponder({ localStatic: s, prologue: Buffer.from('paseo-relay-e2ee/1'), ephemeral: fixedPair(3) });
  const msg1 = i.writeMessage(new Uint8Array([1, 1]));
  eq(msg1, bytes(v.msg1), 'NK msg1 byte equality');
  r.readMessage(msg1);
  const msg2 = r.writeMessage(new Uint8Array([1, 1]));
  eq(msg2, bytes(v.msg2), 'NK msg2 byte equality');
  i.readMessage(msg2);
  eq(i.handshakeHash(), bytes(v.hash), 'NK transcript hash equality');
  const ik = i.split(), rk = r.split();
  for (const record of v.records) {
    const data = Uint8Array.from({ length: record.size }, (_, n) => n % 251);
    const encoded = records.encodeProtectedRecord('binary', data, ik.send);
    eq(encoded, bytes(record.record), `protected record bytes at size ${record.size}`);
    const decoded = records.decodeProtectedRecord(bytes(record.record), rk.receive);
    check(decoded.kind === 'binary', 'authenticated binary frame kind');
    eq(decoded.data, data, 'Rust records decoded by Node');
    vectorCount++;
  }
  eq(records.encodeProtectedRecord('text', Buffer.from('中文 🦀'), rk.send), bytes(v.reverse), 'reverse directional key bytes');
  const c = new noise.CipherState();
  c.initializeKey(new Uint8Array(32).fill(7), 0x0102030405060708n);
  eq(c.encryptWithAd(Buffer.from('associated data'), Buffer.from('plaintext')), bytes(v.cipher), '64-bit LE nonce and AD bytes');
  const shared = crypto.deriveSharedKey(s.secretKey, fixedPair(4).publicKey);
  eq(shared, bytes(v.shared), 'NaCl HSalsa20 shared key equality');
  eq(new Uint8Array(crypto.decrypt(shared, arrayBuffer(bytes(v.legacy)))), Buffer.from([ ...Buffer.from('legacy vector'), 0, 255 ]), 'legacy nonce/tag/ciphertext layout');
  vectorCount += 8;
}

function transport() {
  return {
    sent: [], closes: [], received: [], errors: [], opened: false,
    send(data) { this.sent.push(wire(data)); },
    close(code, reason) { this.closes.push({ code, reason }); this.onclose?.(code, reason); },
  };
}
function events(t) {
  return { onopen() { t.opened = true; }, onmessage(data) { t.received.push(appFrame(data)); }, onerror(error) { t.errors.push(error); } };
}
const samples = [
  { kind: 'text', data: b64(Buffer.alloc(0)) },
  { kind: 'text', data: b64(Buffer.from('中文 🦀\n{"type":"hello"}')) },
  { kind: 'binary', data: b64(Buffer.from('UTF-8 bytes that must remain binary')) },
  { kind: 'binary', data: b64(Buffer.from([0, 255, 128, 13, 10])) },
  ...[0, 65512, 65513, 65514, 131026, 131027].map(size => ({ kind: 'binary', data: b64(Uint8Array.from({length:size}, (_, n)=>n%251)) })),
  { kind: 'text', data: b64(Buffer.from('界'.repeat(45000))) },
];

async function liveCase(nodeRole, mode, rustLegacy = false) {
  const t = transport();
  let channel;
  let hello, ready;
  if (nodeRole === 'client') {
    const init = await rpc({ op: 'daemon', minimum: mode });
    channel = mode === 'protected'
      ? await secure.openClientSecureChannel(t, { daemonPublicKeyB64: init.publicKey, minimumMode: mode, events: events(t) })
      : await legacy.createClientChannel(t, init.publicKey, events(t));
    hello = t.sent.shift();
    const accepted = await rpc({ op: 'wire', wire: hello });
    check(accepted.open && accepted.mode === mode, 'Rust daemon admission');
    ready = accepted.wire;
    await t.onmessage(inbound(ready));
  } else {
    const key = crypto.generateKeyPair();
    const opening = mode === 'protected'
      ? secure.openDaemonSecureChannel(t, { daemonKeyPair: key, minimumMode: mode, events: events(t) })
      : legacy.createDaemonChannel(t, key, events(t));
    const init = await rpc({ op: 'client', publicKey: crypto.exportPublicKey(key.publicKey), minimum: mode, legacy: rustLegacy });
    hello = init.wire;
    await t.onmessage(inbound(hello));
    channel = await opening;
    ready = t.sent.shift();
    const accepted = await rpc({ op: 'wire', wire: ready });
    check(accepted.open && accepted.mode === mode, 'Rust client admission');
  }
  check(t.opened && channel.isOpen(), 'Node channel is open');
  if (mode === 'protected') check(channel.securityMode() === mode, 'Node protected mode selected');
  // Duplicate ready/hello must not reset counters; exact retry gets same reply.
  if (nodeRole === 'client') {
    const retry = await rpc({ op: 'wire', wire: hello });
    check(JSON.stringify(retry.wire) === JSON.stringify(ready), 'Rust daemon exact retry');
    await t.onmessage(inbound(retry.wire));
  } else {
    await t.onmessage(inbound(hello));
    check(JSON.stringify(t.sent.shift()) === JSON.stringify(ready), 'Node daemon exact retry');
    const ignored = await rpc({ op: 'wire', wire: ready });
    check(ignored.ignored, 'Rust client ignores duplicate ready');
  }
  let lastWire;
  for (const frame of samples) {
    await channel.send(appValue(frame));
    const outbound = t.sent.shift();
    check(outbound !== undefined, 'Node emitted a record');
    const nodeBinary = frame.kind === 'binary' || (mode === 'protected' && packageInfo.version === '0.21.0');
    check((outbound.binary !== undefined) === nodeBinary, 'Node version-specific ciphertext opcode');
    wireOpcodes[nodeBinary ? 'node_binary' : 'node_text']++;
    const actualLength = outbound.text !== undefined ? Buffer.byteLength(outbound.text) : bytes(outbound.binary).length;
    check(channel.outboundWireByteLength(appValue(frame)) === actualLength, 'Node outbound sizing');
    const decoded = await rpc({ op: 'wire', wire: outbound });
    check(decoded.frame?.kind === frame.kind && decoded.frame?.data === frame.data, 'Node to Rust application frame');
    const encoded = await rpc({ op: 'send', frame });
    check(!encoded.error, 'Rust encrypted frame');
    const rustBinary = mode === 'protected' || frame.kind === 'binary';
    check((encoded.wire.binary !== undefined) === rustBinary, 'Rust v0.21 ciphertext opcode, legacy unchanged');
    wireOpcodes[rustBinary ? 'rust_binary' : 'rust_text']++;
    const encodedLength = encoded.wire.text !== undefined ? Buffer.byteLength(encoded.wire.text) : bytes(encoded.wire.binary).length;
    check(encoded.length === encodedLength, 'Rust outbound sizing');
    await t.onmessage(inbound(encoded.wire));
    const back = t.received.shift();
    check(back?.kind === frame.kind && back?.data === frame.data, 'Rust to Node application frame');
    lastWire = encoded.wire;
    frameCount += 2;
  }
  if (mode === 'protected') {
    // Replaying one authenticated record closes the receiving Node endpoint.
    await t.onmessage(inbound(lastWire));
    check(t.closes.at(-1)?.code === (nodeRole === 'client' ? 4003 : 1011), 'Node replay closes with correct role code');
    // A corrupt protected record also terminates the Rust peer.
    const corrupt = await rpc({ op: 'wire', wire: { binary: b64(new Uint8Array(24)) } });
    check(corrupt.close?.code === (nodeRole === 'client' ? 1011 : 4003), 'Rust authentication failure close code');
  }
  channel.close();
  check(t.errors.length === 0, 'no Node asynchronous errors');
  caseCount++;
}

async function base64OnlyAndPolicy() {
  const init = await rpc({ op: 'daemon', minimum: 'protected' });
  const i = noise.createNoiseInitiator({ remoteStatic: crypto.importPublicKey(init.publicKey), prologue: Buffer.from('paseo-relay-e2ee/1') });
  const msg = i.writeMessage(new Uint8Array([1, 0]));
  const hello = { text: JSON.stringify({ type: 'e2ee_hello', key: 'route', capabilities: {binaryCiphertext:true}, protected: { v: 1, message: b64(msg) } }) };
  const accepted = await rpc({ op: 'wire', wire: hello });
  check(accepted.open, 'base64-only protected handshake');
  const ready = JSON.parse(accepted.wire.text);
  eq(i.readMessage(bytes(ready.protected.message)), [1,0], 'authenticated selection overrides outer capabilities');
  const keys = i.split();
  for (const frame of [
    { kind: 'binary', data: b64(Buffer.from('valid binary UTF-8')) },
    { kind: 'text', data: b64(Buffer.from('中文 🦀'.repeat(10000))) },
  ]) {
    const encoded = await rpc({ op: 'send', frame });
    check(encoded.wire.text !== undefined, 'all kinds on base64-only wire');
    check(encoded.length === Buffer.byteLength(encoded.wire.text), 'base64-only exact budget');
    const decoded = records.decodeProtectedRecord(bytes(encoded.wire.text), keys.receive);
    check(decoded.kind === frame.kind, 'kind protected on text wire');
    eq(decoded.data, bytes(frame.data), 'base64-only payload');
    const outbound = records.encodeProtectedRecord(frame.kind, bytes(frame.data), keys.send);
    const received = await rpc({ op: 'wire', wire: { text: b64(outbound) } });
    check(received.frame?.kind === frame.kind && received.frame?.data === frame.data, 'base64-only Node to Rust');
  }
  const invalidUTF8 = records.encodeProtectedRecord('text', new Uint8Array([255]), keys.send);
  const rejected = await rpc({ op: 'wire', wire: { text: b64(invalidUTF8) } });
  check(rejected.close?.code === 1011, 'invalid UTF-8 closes daemon');
  const policy = await rpc({ op: 'daemon', minimum: 'protected' });
  const legacyHello = { type: 'e2ee_hello', key: crypto.exportPublicKey(crypto.generateKeyPair().publicKey) };
  const denied = await rpc({ op: 'wire', wire: { text: JSON.stringify(legacyHello) } });
  check(denied.close?.code === 1008, 'legacy refused by protected policy');
  // Presence of invalid protected is never treated as omission.
  for (const protectedValue of [null, {}, {v:2,message:'AAAA'}, {v:1,message:'!!!!'}]) {
    await rpc({ op: 'daemon', minimum: 'legacy' });
    const bad = await rpc({ op: 'wire', wire: { text: JSON.stringify({...legacyHello, protected: protectedValue}) } });
    check(bad.error && !bad.open, 'invalid protected does not downgrade');
  }
  caseCount += 2;
}

async function sizingAndBase64() {
  const sizes = [0,1,16,24,32,40,56,65512,65513,65514,87380,87384,87388,131026,174768,1000000,4294967295];
  const response = await rpc({ op:'sizing', sizes });
  for (const v of response.sizes) {
    check(v.legacyWire === legacy.base64EncryptedWireByteLength(v.size), 'legacy wire sizing equality');
    check(v.legacyMax === legacy.maxBase64EncryptedPlaintextByteLength(v.size), 'legacy capacity equality');
    check(v.securedMax === secure.maxSecuredPlaintextByteLength(v.size), 'conservative secured capacity equality');
    check(v.record === records.protectedRecordByteLength(v.size) && v.chunks === records.chunkCount(v.size), 'protected record sizing equality');
  }
  for (const text of ['', 'AA==', 'AB==', '_-_7AA', ' \n/+/7AA==\t', 'SGVsbG8']) {
    const decoded = await rpc({ op:'base64', text });
    check(decoded.encoded === wireBase64.arrayBufferToBase64(wireBase64.base64ToArrayBuffer(text)), 'wire base64 normalization equality');
  }
}

try {
  await vectors();
  await sizingAndBase64();
  await liveCase('client', 'protected');
  await liveCase('daemon', 'protected');
  await liveCase('client', 'legacy');
  await liveCase('daemon', 'legacy'); // protected hello falls back to old Node daemon
  await liveCase('daemon', 'legacy', true);
  await base64OnlyAndPolicy();
  console.log(JSON.stringify({ ok: true, reference: `@getpaseo/relay v${packageInfo.version}`, cases: caseCount, application_frames: frameCount, byte_vectors: vectorCount, sizing_cases: 17, base64_cases: 6, wire_opcodes: wireOpcodes, binary_ciphertext_disabled_frames: 4, transport: 'stdio only', production_access: false }));
} finally {
  if (pending) clearTimeout(pending.timer);
  child.stdin.end();
  child.kill();
  lines.close();
}
