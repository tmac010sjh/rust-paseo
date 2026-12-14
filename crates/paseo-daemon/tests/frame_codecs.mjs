// Observe the published SDK's transport boundary without persisting messages.
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';

const endpoint = process.argv[2];
assert.match(endpoint, /^127\.0\.0\.1:\d+$/);
assert.notEqual(endpoint, '127.0.0.1:6767');
const current = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client';
const legacy = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/client';

// A large deterministic string requires multiple direct frames even after deflate.
const bytes = Buffer.alloc(1200 * 1024);
let seed = 42;
for (let i = 0; i < bytes.length; i++) {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  bytes[i] = 97 + (seed >>> 28);
}
const large = bytes.toString();

async function check(root, version, capabilities, encoded, chunks) {
  const {createHostClient, createHostTransportFactory} = await import(`${root}/dist/node/index.js`);
  assert.equal(JSON.parse(await readFile(`${root}/package.json`, 'utf8')).version, version);
  const open = createHostTransportFactory(endpoint);
  const sent = [], received = [];
  function observe(frames, data) {
    if (typeof data === 'string') {
      frames.push('text');
      return;
    }
    const header = new Uint8Array(data).subarray(0, 4);
    assert.deepEqual([...header.subarray(0, 3)], [0x31, 1, 0]);
    frames.push(header[3]);
  }
  const client = createHostClient(endpoint, {
    clientId: 'rp-3k', clientType: 'cli', capabilities,
    localCredential: () => 'A'.repeat(43),
    reconnect: {enabled: false}, livenessHeartbeat: false,
    logger: {debug() {}, info() {}, warn() {}, error() {}},
    transportFactory(options) {
      const transport = open(options);
      const {send, onMessage} = transport;
      transport.send = data => { observe(sent, data); return send(data); };
      transport.onMessage = callback => onMessage((data, binary) => {
        observe(received, data);
        callback(data, binary);
      });
      return transport;
    },
  });
  try {
    await client.connect();
    assert.equal(sent[0], 'text');
    assert.equal(received[0], 'text');
    const info = client.getLastServerInfoMessage();
    assert.equal(info.features.binaryChunkingV1, true);
    if (root === current) assert.deepEqual(info.features.frameCodecs, ['deflate-raw']);
    sent.length = received.length = 0;
    const id = chunks ? large : '🦀'.repeat(2048);
    const result = await client.listProjects(id);
    assert.ok(result.requestId === id);
    assert.deepEqual(result.projects, []);
    if (chunks) {
      const bit = encoded ? 4 : 0;
      assert.ok(received.length > 1);
      assert.equal(received[0], 1 | bit);
      assert.equal(received.at(-1), 2 | bit);
      assert.ok(received.slice(1, -1).every(f => f === bit));
      assert.ok(sent.every(f => encoded ? (f & 4) === 4 : f === 'text' || (f & 4) === 0));
    } else {
      assert.deepEqual(sent, [encoded ? 7 : 'text']);
      assert.deepEqual(received, [encoded ? 7 : 'text']);
    }
    assert.equal((await client.listProjects('small')).requestId, 'small');
    assert.equal(sent.at(-1), 'text');
    assert.equal(received.at(-1), 'text');
  } finally {
    await client.close();
  }
}

await check(current, '0.21.0', {frame_codecs: ['deflate-raw']}, true, true);
await check(current, '0.21.0', {frame_codecs: ['deflate-raw'], binary_chunking_v1: false}, true, false);
await check(current, '0.21.0', undefined, false, false);
await check(legacy, '0.18.2', undefined, false, true);
console.log('4 SDK profiles passed');
