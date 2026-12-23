// Run only as verify.mjs's isolated child. Send individual observations, never raw frames.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { original, prefix, renamed, repository, trees } from './git.mjs';
import { compare, failure } from './report.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const version = '0.21.0';
const filters = [
  ['main', { query: 'FEATURE/APPLE' }],
  ['linked', { query: 'feature/应用' }],
  ['main', { query: 'feature/app' }],
  ['linked', { query: 'FEATURE/APP', limit: 2 }],
  ['main', { query: '应用' }],
  ['linked', { query: '  REFS/HEADS/Feature/App  ' }],
  ['main', { query: 'origin/feature/apple' }],
  ['linked', { query: 'feature/app', refMode: 'exact' }],
  ['main', { query: 'refs/heads/feature/应用', refMode: 'exact' }],
  ['linked', {}],
  ['main', { query: 'feature/app-tag' }],
  ['linked', { query: '不存在/none' }],
];
const changes = [
  ['create', 'main', [], [original]],
  ['rename', 'linked', [original], [renamed]],
  ['delete', 'main', [renamed], []],
];
const requestMs = 1500;
const settleMs = 750;
let phase = 'setup';
let sequence = 0;

async function bounded(ms, work) {
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException('Deadline', 'TimeoutError')), ms);
    })]);
  } finally { clearTimeout(timer); }
}

async function run() {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-9x-branches-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[a-zA-Z0-9_-]{43}$/);

  phase = 'upstream';
  for (const pkg of ['client', 'protocol', 'server']) {
    const manifest = JSON.parse(readFileSync(join(upstream, pkg, 'package.json'), 'utf8'));
    assert.equal(manifest.name, `@getpaseo/${pkg}`);
    assert.equal(manifest.version, version);
  }
  const require = createRequire(join(upstream, 'client/package.json'));
  const { createHostClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
  const { listBranchSuggestions } = await import(pathToFileURL(join(upstream, 'server/dist/server/utils/checkout-git.js')));
  phase = 'fixture';
  const repo = repository(root);
  let client, connection = 0;
  async function connect() {
    client = createHostClient(endpoint, {
      clientId: 'rp-9x-branches', clientType: 'cli', localCredential: () => credential,
      connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    await bounded(5000, () => client.connect());
    const { serverId } = client.getLastServerInfoMessage();
    assert.ok(serverId);
    connection++;
    return serverId;
  }

  async function ask(stage, tree, options, control, change) {
    phase = `${stage}.${tree}`;
    const cwd = repo.dirs[tree];
    const heads = repo.snapshot(tree);
    const oracle = await bounded(3000, () => listBranchSuggestions(cwd, { ...options }));
    for (const detail of oracle) {
      const name = options.refMode === 'exact' ? detail.name.slice('refs/heads/'.length) : detail.name;
      assert.equal(heads.get(name), detail.committerDate);
      assert.ok(detail.hasLocal && !detail.hasRemote);
    }
    const expected = oracle.map(b => b.name);
    assert.equal(new Set(expected).size, expected.length);
    if (control) assert.deepEqual(expected, control);
    const requestId = `rp-9x-${++sequence}`;
    const row = { requestId, stage, tree, connection, options, heads: heads.size, expected };
    const start = performance.now();
    if (change) {
      row.writer = change.writer;
      row.afterMs = Math.round(start - change.at);
    }
    let payload, observed;
    try {
      payload = await bounded(requestMs, () => client.getBranchSuggestions({ cwd, ...options }, requestId));
    } catch (error) { observed = failure(error); }
    row.elapsedMs = Math.round(performance.now() - start);
    observed ??= compare(row, payload, heads, change?.previous);
    process.send({ row: { ...row, ...observed } });
  }

  try {
    phase = 'connect';
    const serverId = await connect();
    for (const [tree, options] of filters) await ask('filter', tree, options);
    for (const tree of trees) await ask('warm', tree, { query: prefix }, []);
    for (const [step, writer, previous, next] of changes) {
      phase = `git.${step}`;
      repo.change(step, writer);
      const at = performance.now();
      const order = [writer === 'main' ? 'linked' : 'main', writer];
      for (const tree of order) {
        await ask(`${step}.immediate`, tree, { query: prefix }, next, { writer, at, previous });
      }
      // Check again even on a hit, and never replace the immediate observation.
      await delay(settleMs);
      for (const tree of order) {
        await ask(`${step}.settled`, tree, { query: prefix }, next, { writer, at });
      }
      if (step === 'rename') {
        phase = 'reconnect';
        await bounded(2500, () => client.close());
        assert.equal(await connect(), serverId);
        for (const tree of trees) {
          await ask('reconnect', tree, { query: prefix }, [renamed]);
          await ask('old-name', tree, { query: original }, []);
        }
      }
    }
    phase = 'close';
  } finally { if (client) await bounded(2500, () => client.close()); }
  assert.equal(sequence, filters.length + trees.length * (3 + 2 * changes.length));
  process.send({ complete: true, sdk: version, requests: sequence, reconnected: connection === 2, requestMs, settleMs });
}

try { await run(); } catch (error) {
  const location = error?.stack?.match(/(scenario|git|report)\.mjs:(\d+):/);
  process.send?.({ failure: { phase, location: location && `${location[1]}:${location[2]}` } });
  process.exitCode = 1;
}
