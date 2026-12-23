// RP-8M: run only under verify.mjs. All writes are native Git or workspace registration.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const sdkRoot = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const root = process.cwd(), repo = join(root, 'main');
const trees = ['a', 'b'].map(name => ({ name, cwd: join(root, name) }));
const event = 'checkout_status_update';
const result = { passed: false, step: 'setup', checkpoints: [], freshQueries: 0, updates: 0, releases: 0, firstDifference: null };
function step(name) {
  result.step = name;
  process.send({ step: name });
}

function git(cwd, ...args) {
  return execFileSync('/usr/bin/git', ['-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false',
    '-c', 'user.name=fixture', '-c', 'user.email=fixture@example.invalid', ...args], {
    cwd, timeout: 3000, killSignal: 'SIGKILL', encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'],
  }).trim();
}

function fixture() {
  git(root, 'init', '-q', '--template=', '-b', 'main', repo);
  writeFileSync(join(repo, 'tracked'), 'base\n');
  git(repo, 'add', 'tracked');
  git(repo, 'commit', '-qm', 'base');
  assert.equal(git(repo, 'remote'), '');
  for (const { name, cwd } of trees) git(repo, 'worktree', 'add', '-qb', `start-${name}`, cwd);
  return git(repo, 'rev-parse', 'HEAD');
}

function native({ cwd }) {
  const repoRoot = git(cwd, 'rev-parse', '--show-toplevel');
  const mainRepoRoot = dirname(git(cwd, 'rev-parse', '--path-format=absolute', '--git-common-dir'));
  assert.equal(repoRoot, cwd);
  assert.equal(mainRepoRoot, repo);
  return {
    head: git(cwd, 'rev-parse', 'HEAD'),
    status: {
      cwd, repoRoot, mainRepoRoot, currentBranch: git(cwd, 'branch', '--show-current') || null,
      isDirty: git(cwd, 'status', '--porcelain=v1') !== '', isGit: true, error: null,
      isPaseoOwnedWorktree: false, hasRemote: false, remoteUrl: null, upstreamRef: null, upstreamState: 'none',
    },
  };
}

// Only known fixture labels, never server-provided paths, IDs, error text or Git hashes.
function label(value) {
  if (value === undefined) return 'missing';
  if (value === null || typeof value === 'boolean') return value;
  if (value === repo) return 'main';
  for (const { cwd, name } of trees) if (value === cwd) return name;
  if (typeof value === 'string' && /^(none|tracked|gone|unknown|(start|topic|after)-[ab])$/.test(value)) return value;
  return 'other';
}
function differ(tree, source, field, expected, actual) {
  // The SDK catches observer exceptions, so latch a fault for the main task to raise.
  result.firstDifference ??= { step: result.step, tree: tree?.name ?? 'unknown', source, field,
    expected: label(expected), actual: label(actual) };
}
function healthy() { assert.equal(result.firstDifference, null); }
function mismatch(expected, actual) {
  return Object.keys(expected).find(key => !isDeepStrictEqual(expected[key], actual?.[key]));
}
function compare(tree, source, expected, actual) {
  const key = mismatch(expected, actual);
  if (key) differ(tree, source, key, expected[key], actual?.[key]);
}

async function run() {
  assert.match(root, /^\/tmp\/rp-8m-checkout-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  for (const name of ['client', 'protocol']) {
    const pkg = JSON.parse(readFileSync(join(sdkRoot, name, 'package.json'), 'utf8'));
    assert.equal(pkg.name, `@getpaseo/${name}`);
    assert.equal(pkg.version, '0.21.0');
    result.sdk = pkg.version;
  }
  const require = createRequire(join(sdkRoot, 'client/package.json'));
  const { createHostClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
  const token = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(token, /^[a-zA-Z0-9_-]{43}$/);
  let serial = 0;
  function client() {
    return createHostClient(endpoint, {
      clientId: `checkout-${++serial}`, clientType: 'cli', localCredential: () => token,
      connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
  }

  step('git-init');
  const base = fixture();
  const reader = client();
  const owners = [];
  let changing;
  try {
    step('register');
    await reader.connect();
    const ids = new Set();
    for (const tree of trees) {
      const created = await reader.createWorkspace({ source: { kind: 'directory', path: tree.cwd } });
      assert.equal(created.error, null);
      assert.ok(!created.agent && created.workspace.id);
      ids.add(created.workspace.id);
      tree.git = native(tree);
      assert.equal(tree.git.status.currentBranch, `start-${tree.name}`);
      assert.equal(tree.git.head, base);
    }
    assert.equal(ids.size, 2);

    // release() itself removes SDK listeners. Keep the independent raw-message tap
    // alive through the release ACK, next Git change and final connection fence.
    reader.subscribeRawMessages(({ type, payload }) => {
      if (type !== event && type !== 'subscription.release.response') return;
      const owner = owners.find(item => item.id && item.id === payload.subscriptionId);
      if (type === 'subscription.release.response') {
        if (!owner) return; // Unrelated SDK-managed subscriptions.
        if (!owner.releasing || owner.released) differ(null, owner.name, 'unexpectedRelease', false, true);
        owner.released = true;
        result.releases++;
      } else if (!owner || owner.released) {
        const tree = trees.find(item => item.cwd === payload.cwd);
        differ(tree, 'wire', owner ? 'afterRelease' : 'unknownOwner', false, true);
      }
    });
    async function subscribe(name) {
      const handle = reader.observeEvents([event], { timeout: 4000 });
      const owner = { name, handle, latest: new Map(), released: false };
      owners.push(owner);
      handle.subscribe({
        snapshot({ subscriptionId }) { owner.id = subscriptionId; },
        update({ type, payload }) {
          const tree = trees.find(item => item.cwd === payload.cwd);
          if (!tree || type !== event || payload.subscriptionId !== owner.id || owner.released) {
            differ(tree, name, 'routedToActiveOwner', true, false);
            return;
          }
          // Duplicates are legal. A changed status for the untouched tree is not,
          // even if a subsequent replay happens to repair its final value.
          if (tree !== changing) {
            compare(tree, name, tree.git.status, payload);
          } else {
            compare(tree, name, { repoRoot: tree.cwd, mainRepoRoot: repo }, payload);
            const other = trees.find(item => item !== tree);
            if (payload.currentBranch === other.git.status.currentBranch && payload.currentBranch !== null) {
              differ(tree, name, 'currentBranch', tree.git.status.currentBranch, payload.currentBranch);
            }
          }
          owner.latest.set(tree, payload);
          result.updates++;
        },
        error() { differ(null, name, 'subscriptionError', false, true); },
      });
      const ack = await handle.ready;
      assert.ok(owner.id && owner.id === ack.subscriptionId && owner.id === handle.subscriptionId);
      return owner;
    }

    async function checkpoint() {
      const active = owners.filter(owner => !owner.released);
      const deadline = performance.now() + 4500;
      // Let the actual push converge before querying (the daemon has a short Git
      // cache). Never fill the subscriber's view with a read or a resubscription.
      if (active.length === 0) await sleep(1200);
      while (active.some(owner => trees.some(t => mismatch(t.git.status, owner.latest.get(t))))) {
        healthy();
        if (performance.now() >= deadline) break;
        await sleep(20);
      }
      // Freeze the push verdict before any reads. A query that happens to wake a
      // stalled publisher must not turn a missed deadline into a pass.
      changing = undefined;
      for (const owner of active) for (const tree of trees) {
        compare(tree, owner.name, tree.git.status, owner.latest.get(tree));
      }
      const fresh = client();
      try {
        await fresh.connect();
        const reads = new Map();
        for (const tree of trees) {
          const status = await fresh.getCheckoutStatus(tree.cwd);
          result.freshQueries++;
          compare(tree, 'fresh', tree.git.status, status);
          reads.set(tree, status);
        }
        await reader.ping();
        for (const owner of active) for (const tree of trees) {
          const read = reads.get(tree);
          compare(tree, owner.name, tree.git.status, owner.latest.get(tree));
          compare(tree, `${owner.name}-vs-fresh`, {
            baseRef: read.baseRef, aheadBehind: read.aheadBehind,
            aheadOfOrigin: read.aheadOfOrigin, behindOfOrigin: read.behindOfOrigin,
          }, owner.latest.get(tree));
        }
        healthy();
        result.checkpoints.push(result.step);
      } finally { await fresh.close(); }
      healthy();
    }

    step('initial');
    const first = await subscribe('primary');
    const second = await subscribe('witness');
    assert.notEqual(first.id, second.id);
    await checkpoint();

    async function mutate(tree, action, write, branch, dirty = false) {
      step(`${tree.name}.${action}`);
      changing = tree;
      write();
      for (const current of trees) {
        const before = current.git, after = native(current);
        if (current === tree) {
          compare(tree, 'git', { currentBranch: branch, isDirty: dirty }, after.status);
          // Every action has a visible effect, including detached commit (dirty -> clean).
          assert.ok(mismatch(before.status, after.status));
        } else {
          compare(current, 'git-isolation', before.status, after.status);
        }
        const expectHeadChange = current === tree && ['commit', 'return'].includes(action);
        if ((before.head !== after.head) !== expectHeadChange) {
          differ(current, 'git', 'headChanged', expectHeadChange, !expectHeadChange);
        }
        if (action === 'return' && current === tree && after.head !== base) {
          differ(tree, 'git', 'restoredBase', true, false);
        }
        healthy();
        current.git = after;
      }
      await checkpoint();
    }
    for (const tree of trees) {
      const { name, cwd } = tree;
      await mutate(tree, 'switch', () => git(cwd, 'switch', '-qc', `topic-${name}`), `topic-${name}`);
      await mutate(tree, 'detach', () => git(cwd, 'switch', '-q', '--detach', 'HEAD'), null);
      await mutate(tree, 'edit', () => writeFileSync(join(cwd, 'tracked'), `edit-${name}\n`), null, true);
      await mutate(tree, 'commit', () => git(cwd, 'commit', '-qam', `detached-${name}`), null);
      await mutate(tree, 'return', () => git(cwd, 'switch', '-q', `start-${name}`), `start-${name}`);
    }
    for (const [index, owner] of owners.entries()) {
      step(`release.${owner.name}`);
      owner.releasing = true;
      await owner.handle.release();
      if (!owner.released || owner.handle.subscriptionId !== null) differ(null, owner.name, 'releaseConfirmed', true, false);
      healthy();
      const tree = trees[index], branch = `after-${tree.name}`;
      await mutate(tree, 'after-release', () => git(tree.cwd, 'switch', '-qc', branch), branch);
    }
    healthy();
  } finally { await reader.close(); }
  healthy();
  result.passed = true;
}

try { await run(); } catch { process.exitCode = 1; }
process.send(result);
