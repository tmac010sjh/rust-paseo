// Exercise only public SDK calls. Keep raw credentials, frames and errors inside the worker.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {lstatSync, readFileSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';

const [base, version, address, suffix, boot] = process.argv.slice(2);
const key = join(process.cwd(), '.paseo', 'local-credential');
const hash = value => createHash('sha256').update(JSON.stringify(value, (_, v) =>
  v && typeof v === 'object' && !Array.isArray(v)
    ? Object.fromEntries(Object.keys(v).sort().map(k => [k, v[k]])) : v)).digest('hex');

async function run() {
  assert.ok(boot === '1' || boot === '2');
  assert.ok(suffix === 'v021' || suffix === 'v0182');
  assert.equal(JSON.parse(readFileSync(join(base, 'client/package.json'))).version, version);
  assert.equal(process.env.PATH, join(process.cwd(), 'empty'));
  const credential = lstatSync(key);
  assert.ok(credential.isFile() && (credential.mode & 0o077) === 0);
  const port = Number(/^127[.]0[.]0[.]1:([1-9][0-9]{0,4})$/.exec(address)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const {createHostClient, createHostTransportFactory} =
    await import(pathToFileURL(join(base, 'client/dist/node/index.js')));
  const trace = [], factory = createHostTransportFactory(address);
  function record(side, raw) {
    const frame = JSON.parse(typeof raw === 'string' ? raw : Buffer.from(raw).toString());
    if (frame.type === 'session') trace.push([side, frame.message]);
  }
  const client = createHostClient(address, {clientId:'rp13l-queue', clientType:'cli',
    localCredential:() => readFileSync(key, 'utf8').trim(), connectTimeoutMs:6000,
    livenessHeartbeat:false, reconnect:{enabled:false}, frameCodecs:[],
    logger:{debug(){},info(){},warn(){},error(){}},
    transportFactory(options) {
      const t = factory(options), send = t.send.bind(t);
      t.onMessage(raw => record('response', raw));
      t.send = raw => { record('request', raw); return send(raw); };
      return t;
    }});
  try {
    await client.connect();
    assert.equal(trace.length, 1);
    const [side, greeting] = trace.pop();
    assert.equal(side, 'response');
    const wire = greeting.payload, sdk = client.getLastServerInfoMessage();
    assert.equal(wire.status, 'server_info');
    assert.ok(wire.serverId && wire.serverId === sdk.serverId);
    const flag = info => {
      if (!Object.hasOwn(info.features, 'agentMessageQueue')) return {};
      assert.equal(typeof info.features.agentMessageQueue, 'boolean');
      return {agentMessageQueue:info.features.agentMessageQueue};
    };
    const features = {wire:flag(wire), sdk:flag(sdk)};
    const rows = [];
    client.subscribeRawMessages(msg => trace.push(['callback', structuredClone(msg)]));
    for (const step of boot === '1' ? ['first','retry'] : ['reopen']) {
      for (const op of ['withdraw','promote']) {
        const method = op + 'AgentQueueItem';
        const id = 'rp13l.extensions.sdk.queue.' + version + '.' + op + '.' + step + '.' + suffix + '.r1';
        const args = ['rp13l-missing', 'rp13l-message'];
        if (op === 'promote') args.push('steer');
        let outcome;
        if (typeof client[method] === 'undefined') outcome = 'absent';
        else {
          assert.equal(typeof client[method], 'function');
          try {
            outcome = hash(['returned', await client[method](...args, {requestId:id, timeout:5000})]);
          } catch (err) {
            assert.equal(Object.getPrototypeOf(err), Error.prototype);
            assert.deepEqual(Object.getOwnPropertyNames(err).filter(key => key !== 'stack'), ['message']);
            outcome = hash(['threw', err.name, err.message]);
          }
        }
        assert.equal(client.isConnected, true);
        // One incoming session message can also generate an SDK callback.
        rows.push({case_id:id, outcome, trace:trace.splice(0).map(([layer, msg]) => [layer, hash(msg)])});
      }
    }
    return {server:hash(wire.serverId), ...features, rows};
  } finally {
    await client.close();
    assert.equal(trace.length, 0);
  }
}

run().then(data => console.log(JSON.stringify(data)), () => { process.exitCode = 2; });
