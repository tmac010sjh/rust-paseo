// Run only under verify.mjs, in the isolated daemon's private directory.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { history } from './git.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const version = '0.21.0';
let phase = 'sdk-load';
async function step(label, work) {
  phase = label;
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => { phase += '.timeout'; reject(new Error()); }, 6000);
    })]);
  } finally { clearTimeout(timer); }
}

// Reconstruct unified lines using the numerical ranges too. Ignore highlighting.
function render(file, oldPath) {
  assert.ok(file && file.hunks.length > 0);
  if (file.status !== undefined) assert.equal(file.status, 'ok');
  if (file.oldPath !== undefined) assert.equal(file.oldPath, oldPath);
  const { path, isNew, isDeleted, additions, deletions } = file;
  function range(start, count) {
    assert.ok(Number.isSafeInteger(start) && Number.isSafeInteger(count));
    return count === 1 ? `${start}` : `${start},${count}`;
  }
  const prefixes = { add: '+', remove: '-', context: ' ' };
  const lines = file.hunks.flatMap(({ oldStart, oldCount, newStart, newCount, lines: [header, ...body] }) => {
    const text = `@@ -${range(oldStart, oldCount)} +${range(newStart, newCount)} @@`;
    assert.equal(header.type, 'header');
    assert.equal(header.content, text);
    return [text, ...body.map(({ type, content }) => {
      assert.ok(Object.hasOwn(prefixes, type));
      return prefixes[type] + content;
    })];
  });
  return { path, isNew, isDeleted, additions, deletions, lines };
}

function compareHistory(result, expected) {
  assert.ok(Array.isArray(result.commits) && result.commits.length > 0);
  assert.deepEqual(result, expected);
}

async function checkList(client, { cwd, label, expected }) {
  const id = `rp-8x-list-${label}`;
  try {
    const result = await step(`list.${label}`, () => client.listCheckoutCommits(cwd, id));
    compareHistory(result, expected);
    return 'matched';
  } catch (error) {
    if (error.name !== 'DaemonRpcError' || error.code !== 'UNSUPPORTED_REQUEST' ||
        error.requestType !== 'checkout.commits.list.request' || error.requestId !== id) throw error;
    return 'UNSUPPORTED_REQUEST';
  }
}

async function exercise(client, reference, root) {
  const changes = new Map();
  const cases = [];
  let requests = 0, listStatus, exact = 0, splitStats, nullControls = 0;
  const counts = ({ additions, deletions }) => ({ additions, deletions });
  async function diff(cwd, sha, path, label) {
    const id = `rp-8x-file-${++requests}`;
    const { file } = await step(`diff.${label}`, () => client.getCommitFileDiff(cwd, sha, path, id));
    return file;
  }

  phase = 'git';
  for (const snapshot of history(root)) {
    const { label, cwd, expected } = snapshot;
    const status = await checkList(client, snapshot);
    listStatus ??= status;
    assert.equal(status, listStatus);

    // A separate, actual upstream read exercises the range oracle even when
    // Rust rejects the RPC. Never count this read as an SDK response.
    const upstreamList = await step(`reference.${label}`, () => reference.listCheckoutCommits({
      cwd, context: { paseoHome: process.env.PASEO_HOME },
    }));
    compareHistory(upstreamList, expected);
    const base = upstreamList.commits.filter(c => c.isOnBase).length;
    cases.push({ label, base, workspace: upstreamList.commits.length - base });
    for (const change of snapshot.changes) changes.set(`${change.sha}:${change.expected.path}`, change);

    const head = expected.commits[0].sha;
    if (label === 'merge') {
      const merge = snapshot.changes.find(c => c.sha === head);
      // Use a different cache key from the later dirty read by immutable SHA.
      assert.deepEqual(render(await diff(cwd, 'HEAD', 'join.txt', 'clean-merge')), merge.expected);
    }
    if (label === 'dirty') {
      // Test every distinct file seen in Git, even the now out-of-window root.
      for (const { sha, subject, expected: patch, split } of changes.values()) {
        const actual = render(await diff(cwd, sha, patch.path, subject), split?.[0].path);
        if (!split) {
          assert.deepEqual(actual, patch);
          exact++;
          continue;
        }
        const [removed, added] = split;
        const upstreamFile = await step('reference.rename', () => reference.getCommitFileDiff({ cwd, sha, path: patch.path }));
        assert.deepEqual(render(upstreamFile, removed.path), patch);
        if (isDeepStrictEqual(actual, patch)) {
          exact++;
        } else {
          // Recognize only the exact --no-renames decomposition on BOTH paths.
          phase = 'diff.rename-destination';
          assert.deepEqual(actual, added);
          const source = render(await diff(cwd, sha, removed.path, 'rename-source'));
          assert.deepEqual(source, removed);
          splitStats = { gitRename: counts(patch), sdkDestination: counts(actual), sdkSource: counts(source) };
        }
      }
      for (const path of ['notes.txt', 'scratch.txt']) {
        assert.equal(await diff(cwd, head, path, 'unchanged'), null);
        nullControls++;
      }
    }
    phase = 'git';
  }
  phase = 'coverage';
  const entries = [...changes.values()];
  const commits = new Set(entries.map(c => c.sha)).size;
  assert.deepEqual(cases.map(c => c.label), ['base-9', 'base-10', 'base-11', 'merge', 'dirty']);
  assert.equal(commits, 22);
  assert.equal(changes.size, 25);
  assert.equal(entries.filter(c => c.split).length, 1);
  assert.equal(exact + (splitStats ? 1 : 0), changes.size);
  assert.equal(nullControls, 2);
  const supported = listStatus === 'matched';
  return {
    verificationComplete: true, compatible: supported && !splitStats, sdk: version,
    listCheckoutCommits: { status: listStatus, requests: cases.length, matched: supported ? cases.length : 0,
      pagination: 'not-in-v0.21', baseLimit: 10 },
    referenceVsGit: cases,
    getCommitFileDiff: { requests, commits, distinctFilesAtCommit: changes.size, exact,
      rename: splitStats ? 'incompatible-delete-plus-add' : 'matched', splitStats, cleanMergeRechecked: true, nullControls },
  };
}

async function run() {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-8x-commits-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(process.argv[2])?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  for (const pkg of ['client', 'server']) {
    const meta = JSON.parse(readFileSync(join(upstream, pkg, 'package.json'), 'utf8'));
    assert.equal(meta.name, `@getpaseo/${pkg}`);
    assert.equal(meta.version, version);
  }
  const sdk = createRequire(join(upstream, 'client/package.json')).resolve('@getpaseo/client/node');
  const { createHostClient } = await import(pathToFileURL(sdk));
  const reference = await import(pathToFileURL(join(upstream, 'server/dist/server/utils/checkout-git.js')));
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);
  const client = createHostClient(process.argv[2], {
    clientId: 'rp-8x-sdk-commits', clientType: 'cli', localCredential: () => credential,
    connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  try {
    await step('connect', () => client.connect());
    return await exercise(client, reference, root);
  } finally { await client.close(); }
}

try {
  console.log(JSON.stringify(await run()));
} catch (error) {
  const line = error?.stack?.match(/(scenario|git)\.mjs:(\d+):/);
  if (line) phase += `.${line[1]}.${line[2]}`;
  console.log(JSON.stringify({ verificationComplete: false, phase }));
  process.exitCode = 1;
}
