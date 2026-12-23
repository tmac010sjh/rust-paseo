// Private worker of verify.mjs. Only the sanitized report leaves this process.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { classify, summarize } from './compare.mjs';
import { gitView, stages } from './git.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const version = '0.21.0';
const delayMs = 800;
const report = { verificationComplete: false, compatible: false, sdk: version, method: 'listCheckoutWorktrees',
  delayMs, connections: 0, referenceVsGit: 0, stages: [] };
let phase = 'setup';

async function bounded(work) {
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException('deadline', 'TimeoutError')), 6000);
    })]);
  } finally { clearTimeout(timer); }
}

async function load() {
  for (const pkg of ['client', 'protocol', 'server']) {
    const meta = JSON.parse(readFileSync(join(upstream, pkg, 'package.json'), 'utf8'));
    assert.equal(meta.name, `@getpaseo/${pkg}`);
    assert.equal(meta.version, version);
  }
  const require = createRequire(join(upstream, 'client/package.json'));
  const loadPackage = name => import(pathToFileURL(require.resolve(`@getpaseo/${name}`)));
  const { createHostClient } = await loadPackage('client/node');
  const { DaemonRpcError } = await loadPackage('client');
  const { CheckoutWorktreesListRequestSchema, CheckoutWorktreesListResponseSchema } = await loadPackage('protocol/messages');
  const { listGitWorktrees } = await import(pathToFileURL(join(upstream, 'server/dist/server/utils/worktree.js')));
  return { createHostClient, DaemonRpcError, listGitWorktrees,
    request: CheckoutWorktreesListRequestSchema, response: CheckoutWorktreesListResponseSchema };
}

// The public method returns only the array and throws a plain Error for a
// checkout error. Also observe its correlated response; never turn a broken
// connection, an SDK exception or a deadline into an unsupported result.
async function observe(client, sdk, cwd, requestId) {
  const type = 'checkout.worktrees.list.request';
  sdk.request.parse({ type, cwd, requestId });
  const replies = [];
  const off = client.on('checkout.worktrees.list.response', message => replies.push(message));
  let rows, failure;
  try { rows = await bounded(() => client.listCheckoutWorktrees(cwd, requestId)); }
  catch (error) {
    if (error instanceof sdk.DaemonRpcError && error.requestType === type && error.requestId === requestId &&
        ['UNSUPPORTED_REQUEST', 'INVALID_REQUEST'].includes(error.code)) {
      assert.equal(replies.length, 0);
      return { rejection: error.code };
    }
    if (!replies.length || error.name === 'TimeoutError' || /timed?\s*out|deadline/i.test(error.message)) throw error;
    failure = error;
  } finally { off(); }
  assert.equal(replies.length, 1);
  const { payload } = sdk.response.parse(replies[0]);
  assert.equal(payload.requestId, requestId);
  assert.equal(payload.cwd, cwd);
  if (failure) {
    assert.equal(payload.error.message, failure.message);
    assert.deepEqual(payload.worktrees, []);
    return { rejection: payload.error.code };
  }
  assert.equal(payload.error, null);
  assert.deepEqual(payload.worktrees, rows);
  return { rows };
}

async function exercise(stage, client, sdk, previous) {
  const { name, views, plan } = stage;
  const start = performance.now();
  async function sample(round) {
    const results = [];
    for (const { cwd, label } of views) {
      phase = `${name}.${round}.${label}`;
      results.push(await observe(client, sdk, cwd, `rp10b-${phase}`));
    }
    return results;
  }
  // Sample every cwd before spending time on reference calls. Between the two
  // rounds nothing mutates the repository. Keep the delayed reads hot for the
  // next move/remove, rather than running slow reference calls after them.
  const first = await sample('first');
  const firstEndMs = Math.round(performance.now() - start);
  const expected = [];
  for (const view of views) {
    phase = `${name}.git.${view.label}`;
    const rows = gitView(stage, view);
    phase = `${name}.reference.${view.label}`;
    const oracle = await bounded(() => sdk.listGitWorktrees({ cwd: view.cwd }));
    assert.equal(classify({ rows: oracle }, rows).status, 'matched');
    report.referenceVsGit++;
    expected.push(rows);
  }
  await delay(delayMs);
  const delayedStartMs = Math.round(performance.now() - start);
  const delayed = await sample('delayed');
  phase = `${name}.compare`;
  const pairs = views.map(({ label }, i) => ({ cwd: label,
    first: classify(first[i], expected[i], previous), delayed: classify(delayed[i], expected[i], previous) }));
  const differences = pairs.filter(pair => pair.first.status !== 'matched' || pair.delayed.status !== 'matched');
  report.stages.push({ name, connection: report.connections,
    trees: Object.fromEntries(plan.map(({ label, branchName, head }) => [label, { branchName, head: head.slice(0, 12) }])),
    cwdCount: views.length, firstEndMs, delayedStartMs, differences });
  return pairs;
}

async function run() {
  const root = process.cwd();
  assert.ok(process.send);
  assert.match(root, /^\/tmp\/rp-10b-trees-[A-Za-z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const token = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(token, /^[A-Za-z0-9_-]{43}$/);
  phase = 'sdk-load';
  const sdk = await load();
  const pairs = [];
  let previous, client, serverId;
  async function connect() {
    client = sdk.createHostClient(endpoint, {
      clientId: 'rp-10b-sdk-trees', clientType: 'cli', localCredential: () => token,
      connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    await bounded(() => client.connect());
    assert.equal(client.getConnectionState().status, 'connected');
    const info = client.getLastServerInfoMessage();
    serverId ??= info.serverId;
    assert.ok(serverId.trim());
    assert.equal(info.serverId, serverId);
    report.connections++;
  }
  async function disconnect() {
    await bounded(() => client.close());
    assert.equal(client.getConnectionState().status, 'disposed');
  }
  try {
    phase = 'connect';
    await connect();
    phase = 'fixture';
    for (const stage of stages(root)) {
      if (stage.name === 'reconnected') {
        phase = 'reconnect';
        await disconnect();
        await connect();
      }
      pairs.push(...await exercise(stage, client, sdk, previous));
      previous = stage.rows;
      phase = `fixture.after-${stage.name}`;
    }
    phase = 'disconnect';
  } finally { if (client) await disconnect(); }
  phase = 'coverage';
  assert.equal(report.connections, 2);
  assert.deepEqual(report.stages.map(stage => [stage.name, stage.cwdCount]), [
    ['initial', 6], ['moved', 6], ['source-reused', 8], ['removed', 6],
    ['rebuilt', 8], ['hot-replaced', 8], ['reconnected', 8],
  ]);
  assert.equal(report.referenceVsGit, 50);
  assert.equal(pairs.length, 50);
  Object.assign(report, summarize(pairs));
  report.verdict = report.compatible ? 'compatible' : 'incompatible';
  report.verificationComplete = true;
}

try { await run(); }
catch (error) {
  const location = error.stack?.match(/(scenario|git|compare)\.mjs:(\d+):/);
  const timeout = error.name === 'TimeoutError' || ['ETIMEDOUT', 'DAEMON_REQUEST_TIMEOUT'].includes(error.code)
    || /timed?\s*out|deadline/i.test(error.message);
  report.verdict = timeout ? 'timeout' : 'error';
  report.failure = { phase, location: location && `${location[1]}:${location[2]}` };
}
if (process.send) process.send(report, () => process.exit(report.verificationComplete ? 0 : 1));
else process.exitCode = 1;
