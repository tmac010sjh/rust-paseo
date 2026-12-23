// Child of verify.mjs only. The upstream Git helper is a positive control,
// never a substitute for a successful SDK response from the pinned daemon.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { fixture } from './git.mjs';

const packages = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const root = process.cwd();
const reference = { commits: 0, empty_failures: 0 };
const results = [];
let phase = 'setup';
let sdk;

class Deadline extends Error {}
async function bounded(work) {
  let timer;
  try {
    return await Promise.race([work, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Deadline()), 5000);
    })]);
  } finally { clearTimeout(timer); }
}

async function checkReference() {
  const { commitChanges } = await import(pathToFileURL(join(packages, 'server/dist/server/utils/checkout-git.js')));
  const repo = fixture(root, 'reference');
  for (const item of repo.cases()) {
    phase = `reference.${item.step}`;
    const probe = repo.prepare(item);
    let committed = false;
    try {
      await bounded(commitChanges(item.cwd, { ...probe.input, message: probe.input.message.trim() }));
      committed = true;
    } catch (e) {
      if (!item.empty || !/Git command failed: git commit .*exit code: 1,/s.test(e.message)) throw e;
    }
    assert.equal(committed, !item.empty);
    probe.check(committed);
    reference[committed ? 'commits' : 'empty_failures']++;
  }
  assert.deepEqual(reference, { commits: 4, empty_failures: 2 });
}

async function run() {
  assert.match(root, /^\/tmp\/rp-9u-commit-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);

  phase = 'versions';
  for (const pkg of ['client', 'protocol', 'server']) {
    const { name, version } = JSON.parse(readFileSync(join(packages, pkg, 'package.json'), 'utf8'));
    assert.equal(name, `@getpaseo/${pkg}`);
    assert.equal(version, '0.21.0');
    if (pkg === 'client') sdk = version;
  }
  phase = 'reference';
  await checkReference();
  phase = 'sdk-load';
  const require = createRequire(join(packages, 'client/package.json'));
  const { createHostClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
  const { DaemonRpcError } = await import(pathToFileURL(require.resolve('@getpaseo/client')));
  const repo = fixture(root, 'sdk');
  const client = createHostClient(endpoint, {
    clientId: 'rp-9u-sdk-commit', clientType: 'cli', localCredential: () => credential,
    connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  try {
    phase = 'connect';
    await bounded(client.connect());
    assert.ok(client.getLastServerInfoMessage()?.serverId);
    for (const item of repo.cases()) {
      const { step, cwd, empty = false } = item;
      phase = `control.${step}`;
      const probe = repo.prepare(item);
      const { before, expected, input } = probe;
      const requestId = `rp-9u-${step}`;
      const row = {
        step, branch: before.branch, addAll: input.addAll ?? 'omitted',
        before: { head: before.head, status: before.status },
        native: { commit: !empty, parents: expected.parents, tree: expected.tree, remaining: expected.status },
        outcome: 'deviation',
      };
      results.push(row);
      phase = `sdk.${step}`;
      let payload;
      try {
        payload = await bounded(client.checkoutCommit(cwd, input, requestId));
      } catch (e) {
        if (e instanceof Deadline) row.outcome = 'timeout';
        if (!(e instanceof DaemonRpcError)) throw e;
        assert.equal(e.requestId, requestId);
        assert.equal(e.requestType, 'checkout_commit_request');
        row.outcome = 'rpc_rejected';
        row.code = /^[A-Z_]{1,48}$/.test(e.code) ? e.code : 'OTHER';
        probe.check(false);
        row.git = 'both-unchanged';
        assert.equal(e.code, 'UNSUPPORTED_REQUEST');
        continue;
      }
      assert.equal(payload.requestId, requestId);
      assert.equal(payload.cwd, cwd);
      assert.equal(typeof payload.success, 'boolean');
      const actual = probe.check(payload.success);
      assert.equal(payload.success, !empty);
      if (empty) {
        assert.equal(payload.error?.code, 'UNKNOWN');
        assert.ok(payload.error.message.trim());
        row.git = 'both-unchanged';
        row.outcome = 'empty_failure';
      } else {
        assert.equal(payload.error, null);
        row.head = actual.head;
        row.git = 'matches-native-side-unchanged';
        row.outcome = 'committed';
      }
    }
    assert.equal(results.length, 6);
    phase = 'close';
  } finally { await bounded(client.close()); }
}

let failure;
try { await run(); } catch (e) {
  const line = e?.stack?.match(/(scenario|git)\.mjs:(\d+):/);
  const field = /^(?:control\.(?:seed|empty)|side|unchanged|target)\.[a-z]+$/.test(e?.message) ? e.message : undefined;
  failure = { phase, field, location: line && `${line[1]}:${line[2]}`, timeout: e instanceof Deadline || e.code === 'ETIMEDOUT' };
}
const count = outcome => results.filter(row => row.outcome === outcome).length;
const sdk_successes = count('committed');
const empty_failures = count('empty_failure');
const rpc_rejections = count('rpc_rejected');
const timeouts = count('timeout');
const compatible = !failure && sdk_successes === 4 && empty_failures === 2 && !rpc_rejections && !timeouts;
const verdict = failure ? (failure.timeout ? 'timeout' : 'deviation') : compatible ? 'compatible' :
  rpc_rejections === results.length ? 'unsupported' : 'partial';
console.log(JSON.stringify({ verification_complete: !failure, compatible, verdict, sdk, reference,
  sdk_successes, empty_failures, rpc_rejections, timeouts, results, failure }));
if (failure) process.exitCode = 1;
