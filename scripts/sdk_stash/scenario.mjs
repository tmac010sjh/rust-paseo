// Executed only by verify.mjs, with a fresh daemon, HOME and Git environment.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { entries, repository, trees } from './git.mjs';

const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
const requestTypes = { stashSave: 'stash_save_request', stashList: 'stash_list_request', stashPop: 'stash_pop_request' };
const results = [];
const git = { native_controls: [], stacks: {} };
let phase = 'setup';
let reconnected = false;

async function bounded(work) {
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => { phase += '.timeout'; reject(new Error()); }, 5000);
    })]);
  } finally { clearTimeout(timer); }
}

async function run() {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-8r-stash-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);

  phase = 'sdk-load';
  const { name, version } = JSON.parse(readFileSync(manifest, 'utf8'));
  assert.equal(name, '@getpaseo/client');
  assert.equal(version, '0.21.0');
  const require = createRequire(manifest);
  const { createHostClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
  const { DaemonRpcError } = await import(pathToFileURL(require.resolve('@getpaseo/client')));
  let client;
  async function connect() {
    client = createHostClient(endpoint, {
      clientId: 'rp-8r-sdk-stash', clientType: 'cli', localCredential: () => credential,
      connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    await bounded(() => client.connect());
    const { serverId } = client.getLastServerInfoMessage();
    assert.ok(serverId);
    return serverId;
  }

  phase = 'git-init';
  const repo = repository(root);
  assert.deepEqual(repo.snapshot().stack, []);
  function control(step, operation, before = repo.snapshot()) {
    phase = `git.${step}`;
    operation.native();
    operation.check(before, repo.snapshot());
    git.native_controls.push(step);
  }

  async function request(step, tree, method, argument, operation, conflict = false) {
    phase = step;
    const before = repo.snapshot();
    const cwd = repo.dirs[tree];
    const requestId = `rp-8r-${results.length + 1}`;
    const row = { step, tree, method, status: 'deviation' };
    if (method === 'stashPop') row.index = argument;
    if (conflict) row.expected = 'conflict-retained';
    results.push(row);
    let payload;
    try {
      payload = await bounded(() => client[method](cwd, argument, requestId));
    } catch (error) {
      if (!(error instanceof DaemonRpcError && error.requestId === requestId &&
          error.requestType === requestTypes[method] && error.code === 'UNSUPPORTED_REQUEST')) throw error;
      // Unsupported is valid evidence only if the request did nothing. Native
      // controls then supply real entries for testing independently supported RPCs.
      assert.deepEqual(repo.snapshot(), before);
      row.git = 'unchanged';
      row.status = 'unsupported';
      row.code = error.code;
      if (operation) control(step, operation, before);
      return;
    }
    assert.equal(payload.requestId, requestId);
    assert.equal(payload.cwd, cwd);
    const after = repo.snapshot();
    if (method === 'stashList') {
      assert.deepEqual(after, before);
      row.git = 'unchanged';
      const expected = entries(before.stack, argument?.paseoOnly !== false);
      if (payload.error !== null || !isDeepStrictEqual(payload.entries, expected)) {
        row.reason = payload.error ? 'list-error' : 'entries-mismatch';
        return; // safe to measure the other views; still fail verification
      }
    } else {
      assert.equal(payload.success, !conflict);
      if (conflict) {
        assert.ok(['UNKNOWN', 'MERGE_CONFLICT'].includes(payload.error?.code));
        assert.ok(payload.error.message.trim());
      } else assert.equal(payload.error, null);
      operation.check(before, after);
      row.git = conflict ? 'conflict-retained' : method === 'stashSave' ? 'saved' : 'restored';
    }
    row.status = 'success';
  }

  async function lists(stage, expected) {
    phase = `git.${stage}`;
    const before = repo.snapshot();
    const all = entries(before.stack, false);
    assert.deepEqual(all.map(item => item.branch), expected);
    git.stacks[stage] = { branches: expected, default_indices: entries(before.stack, true).map(item => item.index) };
    for (const tree of trees) {
      await request(`${stage}.default`, tree, 'stashList', undefined);
      await request(`${stage}.all`, tree, 'stashList', { paseoOnly: false });
    }
    assert.deepEqual(repo.snapshot(), before);
  }

  try {
    phase = 'connect';
    const serverId = await connect();
    phase = 'git-changes';
    repo.change('main');
    repo.change('topic');
    await request('save-main', 'main', 'stashSave', { branch: '  main  ' }, repo.push('main', 'main'));
    repo.change('main', 'ordinary');
    control('ordinary', repo.push('main', null));
    repo.guard('main', true);
    await request('save-topic', 'topic', 'stashSave', { branch: 'topic' }, repo.push('topic', 'topic'));
    await lists('stacked', ['topic', null, 'main']);

    repo.guard('main', false);
    repo.guard('topic', true);
    await request('pop-main', 'main', 'stashPop', 2, repo.pop('main', 2));
    await lists('after-main', ['topic', null]);
    repo.guard('topic', false);
    await request('pop-topic', 'topic', 'stashPop', 0, repo.pop('topic', 0));
    await lists('after-topic', [null]);

    // Save the restored main work again; leave topic dirty throughout the conflict.
    await request('save-unnamed', 'main', 'stashSave', undefined, repo.push('main', 'unnamed'));
    repo.diverge('main');
    await request('pop-conflict', 'main', 'stashPop', 0, repo.pop('main', 0, true), true);
    git.conflict_retained = true;
    await lists('conflict', ['unnamed', null]);

    phase = 'reconnect';
    const before = repo.snapshot();
    await bounded(() => client.close());
    assert.equal(await connect(), serverId);
    reconnected = true;
    assert.deepEqual(repo.snapshot(), before);
    await lists('reconnected', ['unnamed', null]);
    assert.deepEqual(repo.snapshot(), before);
    git.reconnect_unchanged = true;
    phase = 'close';
    return version;
  } finally { if (client) await bounded(() => client.close()); }
}

let sdk, failure;
try { sdk = await run(); } catch (error) {
  const line = error?.stack?.match(/(scenario|git)\.mjs:(\d+):/);
  failure = { phase, location: line && `${line[1]}:${line[2]}` };
}
const successful = { stashSave: 0, stashList: 0, stashPop: 0 };
for (const row of results) if (row.status === 'success' && !row.expected) successful[row.method]++;
const deviation = Boolean(failure) || results.some(row => row.status === 'deviation');
const compatible = !deviation && Object.values(successful).every(n => n > 0) && results.every(row => row.status === 'success');
const verdict = deviation ? 'deviation' : compatible ? 'compatible' :
  results.some(row => row.status === 'success') ? 'partial' : 'unsupported';
console.log(JSON.stringify({ verification_complete: !failure, compatible, verdict, sdk,
  sdk_successes: successful, reconnected, results, git, failure }));
if (deviation) process.exitCode = 1;
