// IPC worker of verify.mjs. Do not include paths, raw errors, frames or credentials in the report.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { cases, checkSeed, checkTrees, fixture, nativeControl } from './git.mjs';
import { checkoutOutcome, rejectionReason, requestType, rpcOutcome, summarize } from './report.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const root = process.cwd();
const report = { sdk: '0.21.0', method: 'checkoutMergeFromBase', connections: 0, results: [] };
let phase = 'setup';

async function bounded(work) {
  let timer;
  try {
    return await Promise.race([work, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException('deadline', 'TimeoutError')), 6000);
    })]);
  } finally { clearTimeout(timer); }
}

async function load() {
  for (const pkg of ['client', 'protocol', 'server']) {
    const meta = JSON.parse(readFileSync(join(upstream, pkg, 'package.json'), 'utf8'));
    assert.equal(meta.name, `@getpaseo/${pkg}`);
    assert.equal(meta.version, report.sdk);
  }
  const require = createRequire(join(upstream, 'client/package.json'));
  const loadPackage = name => import(pathToFileURL(require.resolve(`@getpaseo/${name}`)));
  const { createHostClient } = await loadPackage('client/node');
  const { DaemonRpcError } = await loadPackage('client');
  const { CheckoutMergeFromBaseRequestSchema, CheckoutMergeFromBaseResponseSchema } = await loadPackage('protocol/messages');
  const { mergeFromBase } = await import(pathToFileURL(join(upstream, 'server/dist/server/utils/checkout-git.js')));
  const { toCheckoutError } = await import(pathToFileURL(join(upstream, 'server/dist/server/server/checkout-git-utils.js')));
  return { createHostClient, DaemonRpcError, mergeFromBase, toCheckoutError,
    request: CheckoutMergeFromBaseRequestSchema, response: CheckoutMergeFromBaseResponseSchema };
}

// A positive control, independent of both the Rust daemon and the native repository.
async function reference(sdk, plan, input, control) {
  const repo = fixture(root, 'reference', plan);
  checkSeed(repo, control);
  let rejection;
  try { await bounded(sdk.mergeFromBase(repo.topic, input, { paseoHome: process.env.PASEO_HOME })); }
  catch (error) {
    if (!plan.code || isTimeout(error)) throw error;
    rejection = sdk.toCheckoutError(error);
    assert.equal(rejection.code, plan.code);
    assert.equal(rejectionReason(rejection), plan.effect);
    if (plan.effect === 'abort') assert.ok(error.conflictFiles.includes('base.txt'));
  }
  assert.equal(Boolean(rejection), Boolean(plan.code));
  checkTrees(repo, control.expected, true);
  return rejection?.code ?? 'success';
}

async function merge(client, sdk, cwd, input, requestId) {
  sdk.request.parse({ type: requestType, cwd, ...input, requestId });
  let payload;
  try { payload = await bounded(client.checkoutMergeFromBase(cwd, input, requestId)); }
  catch (error) {
    if (isTimeout(error) || !(error instanceof sdk.DaemonRpcError)) throw error;
    return rpcOutcome(error, requestId);
  }
  sdk.response.shape.payload.parse(payload);
  return checkoutOutcome(payload, cwd, requestId);
}

// Check both SDK views against Git, not just against a potentially stale first read.
async function readback(client, { repo, row, actual }, round) {
  const trees = [[repo.main, repo.side], [repo.topic, actual]];
  for (const [cwd, state] of trees) {
    phase = `${round}.${row.name}.${state.branch}`;
    const requestId = `rp10f-status-${phase}`;
    const status = await bounded(client.getCheckoutStatus(cwd, { requestId }));
    assert.equal(status.requestId, requestId);
    assert.equal(status.cwd, cwd);
    assert.equal(status.error, null);
    assert.equal(status.isGit, true);
    assert.equal(status.currentBranch, state.branch);
    assert.equal(status.isDirty, state.status.length > 0);
    const listed = await bounded(client.listCheckoutWorktrees(cwd, `rp10f-trees-${phase}`));
    assert.equal(listed.length, 2);
    for (const [path, expected] of trees) {
      const tree = listed.find(item => item.path === path);
      assert.equal(tree.branchName, expected.branch);
      assert.equal(tree.head, expected.head);
      assert.equal(tree.containsCwd, cwd === path);
    }
  }
  checkTrees(repo, actual);
  row[round] = true;
}

async function exercise(client, sdk, plan) {
  const input = { baseRef: 'main' };
  if (plan.clean !== undefined) input.requireCleanTarget = plan.clean;
  const row = { name: plan.name, input, native: plan.effect, requestId: `rp10f-merge-${plan.name}` };
  report.results.push(row);
  phase = `native.${plan.name}`;
  const control = nativeControl(fixture(root, 'native', plan));
  const { head, parents, tree, status } = control.expected;
  row.before = { topic: control.before.head, main: control.side.head };
  row.expected = { parents, tree, status };
  if (plan.effect !== 'merge') row.expected.head = head;
  phase = `reference.${plan.name}`;
  row.reference = await reference(sdk, plan, input, control);
  phase = `fixture.${plan.name}`;
  const repo = fixture(root, 'sdk', plan);
  checkSeed(repo, control);
  phase = `merge.${plan.name}`;
  Object.assign(row, await merge(client, sdk, repo.topic, input, row.requestId));
  phase = `check.${plan.name}`;
  const success = row.outcome === 'success';
  const actual = checkTrees(repo, success ? control.expected : repo.before, success);
  row.git = success ? 'native-match' : 'both-unchanged';
  row.actual = { head: actual.head, parents: actual.parents, tree: actual.tree, status: actual.status };
  const sample = { repo, row, actual };
  await readback(client, sample, 'initial');
  return sample;
}

async function run() {
  assert.ok(process.send);
  assert.match(root, /^\/tmp\/rp-10f-merge-[A-Za-z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const token = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(token, /^[A-Za-z0-9_-]{43}$/);
  phase = 'sdk-load';
  const sdk = await load();
  const samples = [];
  let serverId;
  for (const round of ['connect', 'reconnect']) {
    phase = round;
    const client = sdk.createHostClient(endpoint, {
      clientId: 'rp-10f-sdk-merge', clientType: 'cli', localCredential: () => token,
      connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    try {
      await bounded(client.connect());
      assert.equal(client.getConnectionState().status, 'connected');
      const info = client.getLastServerInfoMessage();
      serverId ??= info.serverId;
      assert.ok(serverId.trim());
      assert.equal(info.serverId, serverId);
      report.connections++;
      if (round === 'connect') {
        for (const plan of cases) samples.push(await exercise(client, sdk, plan));
      } else {
        for (const sample of samples) await readback(client, sample, 'reconnected');
      }
      phase = 'disconnect';
    } finally {
      await bounded(client.close());
      assert.equal(client.getConnectionState().status, 'disposed');
    }
  }
  assert.equal(report.connections, 2);
}

function isTimeout(error) {
  return error.name === 'TimeoutError' || ['ETIMEDOUT', 'DAEMON_REQUEST_TIMEOUT'].includes(error.code)
    || (error.code !== 'ERR_ASSERTION' && /timed?\s*out|deadline/i.test(error.message));
}

let failure;
try { await run(); }
catch (error) {
  const location = error.stack?.match(/(scenario|git|report)\.mjs:(\d+):/);
  // New Node versions append the actual/expected diff even to a custom
  // assertion message. Export only a known field label, never the diff.
  const field = /^(?:seed-|native-)?(?:target|side|unchanged)\.[a-z]+(?=\n|$)/.exec(error.message)?.[0];
  failure = { phase, field, location: location && `${location[1]}:${location[2]}`, timeout: isTimeout(error) };
}
Object.assign(report, summarize(report.results, failure));
if (process.send) process.send(report, () => process.exit(report.verificationComplete ? 0 : 1));
else process.exitCode = 1;
