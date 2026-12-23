// Runs only as the isolated child of verify.mjs. No raw SDK values go over IPC.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { fixture, upstream } from './fixture.mjs';
import { compare, observation, phases, rejection, timedOut } from './report.mjs';

let step = 'setup';
function mark(name) {
  step = name;
  process.send({ step });
}

async function bounded(name, run) {
  mark(name);
  let timer;
  try {
    return await Promise.race([run(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException('Deadline', 'TimeoutError')), 6000);
    })]);
  } finally { clearTimeout(timer); }
}

async function request(client, DaemonRpcError, phase, check, trees) {
  const record = observation(phase, check, trees);
  const id = record.requestId;
  let payload;
  try {
    payload = await bounded(id, () => check.api === 'managed'
      ? client.getPaseoWorktreeList(check.input, id)
      : client.listCheckoutWorktrees(check.input.cwd, id));
  } catch (error) {
    const result = rejection(record, error, DaemonRpcError);
    process.send({ row: { ...record, ...result } });
    if (result.status !== 'unsupported') throw error;
    return;
  }
  const result = compare(record, check.rows, trees, payload);
  process.send({ row: { ...record, ...result } });
  assert.ok(!['invalid', 'rejected'].includes(result.status));
}

async function run() {
  let [message] = await once(process, 'message');
  mark('fixture');
  const { trees, checks, verifyGit } = await fixture();
  // These counts describe the upstream oracle, not successful SDK samples.
  process.send({ oracle: {
    gitTrees: trees.length, managedTrees: trees.filter(t => t.managed).length,
    managedQueries: checks.filter(c => c.api === 'managed').length,
    checkoutQueries: checks.filter(c => c.api === 'checkout').length,
  } });
  mark('sdk');
  const require = createRequire(join(upstream, 'client/package.json'));
  const { createHostClient } = await import(require.resolve('@getpaseo/client/node'));
  const { DaemonRpcError } = await import(require.resolve('@getpaseo/client'));
  let serverId;
  for (const phase of phases) {
    if (phase === 'restart') {
      const next = once(process, 'message');
      process.send({ checkpoint: 'restart' });
      [message] = await next;
    }
    const { generation, port } = message;
    assert.equal(generation, phase === 'restart' ? 2 : 1);
    assert.ok(Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767);
    const credential = readFileSync(join(process.cwd(), 'daemon/local-credential'), 'utf8').trim();
    assert.match(credential, /^[a-zA-Z0-9_-]{43}$/);
    const client = createHostClient(`127.0.0.1:${port}`, {
      clientId: 'rp-10d-managed', clientType: 'cli', localCredential: () => credential,
      connectTimeoutMs: 5000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    try {
      await bounded(`${phase}.connect`, () => client.connect());
      assert.equal(client.getConnectionState().status, 'connected');
      const info = client.getLastServerInfoMessage();
      assert.ok(info.serverId?.trim());
      serverId ??= info.serverId;
      assert.equal(info.serverId, serverId);
      for (const check of checks) await request(client, DaemonRpcError, phase, check, trees);
      await bounded(`${phase}.ping`, () => client.ping());
    } finally {
      const previous = step;
      await bounded(`${phase}.close`, () => client.close());
      assert.equal(client.getConnectionState().status, 'disposed');
      step = previous;
    }
    mark(`${phase}.git`);
    await verifyGit();
  }
}

if (!process.send) process.exitCode = 1;
else {
  try {
    await run();
    process.send({ checkpoint: 'done' }, () => process.exit(0));
  } catch (error) {
    const source = error?.stack?.match(/(scenario|fixture|report)\.mjs:(\d+):/);
    const failure = { step, reason: timedOut(error) ? 'timeout' : 'failed',
      location: source && `${source[1]}:${source[2]}` };
    process.send({ failure }, () => process.exit(1));
  }
}
