// Only seed commits have fixed dates. Never run the native merge on either
// the SDK or the upstream-helper fixture, even if the RPC is unsupported.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export const cases = [
  { name: 'synced', effect: 'noop' },
  { name: 'topic-ahead', effect: 'noop' },
  { name: 'fast-forward', effect: 'ff', clean: true },
  { name: 'diverged', effect: 'merge', targetRoot: true },
  { name: 'conflict', effect: 'abort', code: 'MERGE_CONFLICT' },
  { name: 'dirty-default', effect: 'gate', code: 'UNKNOWN' },
  { name: 'dirty-required', effect: 'gate', clean: true, code: 'UNKNOWN' },
  { name: 'dirty-preserved', effect: 'ff', clean: false, targetRoot: true },
  { name: 'dirty-overlap', effect: 'overwrite-refused', clean: false, code: 'UNKNOWN' },
];

function git(cwd, args, status = 0) {
  const env = { ...process.env };
  if (args[0] === 'commit') env.GIT_AUTHOR_DATE = env.GIT_COMMITTER_DATE = '2025-01-01T00:00:00Z';
  const run = spawnSync('/usr/bin/git', ['--no-optional-locks', ...args], {
    cwd, env, encoding: 'utf8', timeout: 3000, killSignal: 'SIGKILL',
  });
  if (run.error) throw run.error;
  assert.equal(run.status, status, `git.${args[0]}`);
  return status ? run.stderr + run.stdout : run.stdout;
}

function snapshot(cwd) {
  const [head, tree, ...parents] = git(cwd, ['log', '-1', '--format=%H %T %P']).trim().split(' ');
  const dir = git(cwd, ['rev-parse', '--absolute-git-dir']).trim();
  const markers = ['MERGE_HEAD', 'MERGE_MODE', 'MERGE_MSG', 'MERGE_AUTOSTASH', 'AUTO_MERGE'];
  const index = git(cwd, ['ls-files', '--stage', '-z']).split('\0').filter(Boolean);
  return {
    head, tree, parents, branch: git(cwd, ['symbolic-ref', '--short', 'HEAD']).trim(),
    index, unmerged: index.filter(entry => / [123]\t/.test(entry)),
    merge: Object.fromEntries(markers.filter(key => existsSync(join(dir, key)))
      .map(key => [key, readFileSync(join(dir, key), 'utf8').trim()])),
    status: git(cwd, ['status', '--porcelain=v1', '-z', '-uall']).split('\0').filter(Boolean),
    // Flat fixtures: include the full bytes of staged-then-edited and untracked files.
    files: Object.fromEntries(readdirSync(cwd).filter(name => name !== '.git')
      .map(name => [name, readFileSync(join(cwd, name))])),
  };
}

function same(actual, expected, label) {
  for (const key of Object.keys(expected)) assert.deepEqual(actual[key], expected[key], `${label}.${key}`);
}

function write(cwd, file, value) { writeFileSync(join(cwd, file), `${value}\n`); }
function commit(cwd, title) {
  git(cwd, ['add', '-A']);
  git(cwd, ['commit', '-qm', title]);
}
function mixed(cwd, label) {
  write(cwd, 'local.txt', `${label} staged`);
  git(cwd, ['add', 'local.txt']);
  write(cwd, 'local.txt', `${label} unstaged`);
  write(cwd, 'private file', `${label} untracked`);
}
const mixedStatus = ['MM local.txt', '?? private file'];

export function fixture(root, role, plan) {
  assert.match(root, /^\/tmp\/rp-10f-merge-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.ok(['native', 'reference', 'sdk'].includes(role) && cases.includes(plan));
  const { name, targetRoot } = plan;
  const dir = join(root, `${role}-${name}`);
  mkdirSync(dir);
  const main = join(dir, 'main');
  const topic = join(dir, 'topic tree');
  const [primary, linked] = targetRoot ? [topic, main] : [main, topic];
  mkdirSync(primary);
  git(primary, ['init', '-q', '--template=', '--object-format=sha1', '-b', targetRoot ? 'topic' : 'main']);
  git(primary, ['config', 'user.name', 'Merge Fixture']);
  git(primary, ['config', 'user.email', 'fixture@example.invalid']);
  for (const file of ['base.txt', 'local.txt', 'topic.txt']) write(primary, file, 'seed');
  commit(primary, 'common');
  git(primary, ['worktree', 'add', '-qb', targetRoot ? 'main' : 'topic', linked]);
  assert.equal(git(linked, ['rev-parse', '--path-format=absolute', '--git-common-dir']).trim(), join(primary, '.git'));
  assert.equal(git(primary, ['remote']), '');
  if (!['synced', 'topic-ahead'].includes(name)) {
    write(main, 'base.txt', 'main committed');
    commit(main, 'base change');
  }
  if (['topic-ahead', 'diverged', 'conflict'].includes(name)) {
    write(topic, name === 'conflict' ? 'base.txt' : 'topic.txt', 'topic committed');
    commit(topic, 'topic change');
  }
  mixed(main, 'side');
  let status = [];
  if (name === 'dirty-default') {
    write(topic, 'private file', 'new');
    status = ['?? private file'];
  } else if (name === 'dirty-required') {
    write(topic, 'local.txt', 'index only');
    git(topic, ['add', 'local.txt']);
    status = ['M  local.txt'];
  } else if (name === 'dirty-preserved') {
    mixed(topic, 'target');
    status = mixedStatus;
  } else if (name === 'dirty-overlap') {
    write(topic, 'base.txt', 'do not overwrite');
    status = [' M base.txt'];
  }
  const before = snapshot(topic), side = snapshot(main);
  assert.equal(before.branch, 'topic');
  assert.equal(side.branch, 'main');
  assert.deepEqual(before.status, status);
  assert.deepEqual(side.status, mixedStatus);
  return { role, plan, main, topic, before, side };
}

export function nativeControl(repo) {
  const { topic, main, plan, before, side } = repo;
  assert.equal(repo.role, 'native');
  const { effect } = plan;
  const gate = (plan.clean ?? true) && before.status.length > 0;
  assert.equal(gate, effect === 'gate');
  if (effect === 'abort') {
    assert.match(git(topic, ['merge', 'main'], 1), /CONFLICT/);
    const conflict = snapshot(topic);
    assert.equal(conflict.merge.MERGE_HEAD, side.head);
    assert.deepEqual(conflict.status, ['UU base.txt']);
    assert.deepEqual(conflict.unmerged.map(entry => entry.split(' ').at(-1)),
      ['1\tbase.txt', '2\tbase.txt', '3\tbase.txt']);
    git(topic, ['merge', '--abort']);
  } else if (effect === 'overwrite-refused') {
    assert.match(git(topic, ['merge', 'main'], 1), /local changes .*overwritten by merge/);
  } else if (!gate) git(topic, ['merge', 'main']);

  const expected = snapshot(topic);
  same(snapshot(main), side, 'native-side');
  assert.deepEqual(expected.merge, {});
  assert.deepEqual(expected.unmerged, []);
  assert.deepEqual(expected.status, before.status);
  if (effect === 'ff') {
    assert.notEqual(expected.head, before.head);
    assert.equal(expected.head, side.head);
    assert.equal(expected.tree, side.tree);
    assert.deepEqual(expected.parents, [before.head]);
  } else if (effect === 'merge') {
    assert.deepEqual(expected.parents, [before.head, side.head]);
    assert.ok(![before.tree, side.tree].includes(expected.tree));
  } else same(expected, before, 'native-unchanged');
  return { before, side, expected };
}

export function checkSeed(repo, control) {
  same(repo.before, control.before, 'seed-target');
  same(repo.side, control.side, 'seed-side');
}

// Fresh merge commit IDs may differ by timestamp; topology, tree, branch,
// index and all worktree bytes must still match. On reconnect require exact ID.
export function checkTrees(repo, expected, allowNewMergeId = false) {
  same(snapshot(repo.main), repo.side, 'side');
  const actual = snapshot(repo.topic);
  if (allowNewMergeId && repo.plan.effect === 'merge') {
    assert.ok(![repo.before.head, repo.side.head].includes(actual.head));
    expected = { ...expected, head: actual.head };
  }
  same(actual, expected, 'target');
  return actual;
}
