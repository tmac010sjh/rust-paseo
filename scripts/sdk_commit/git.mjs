// Only the fixture and the native reference touch files directly. All fixture
// files are flat UTF-8 text; keep the actual bytes, including untracked files.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, mkdirSync, readdirSync, readFileSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

function git(cwd, args, { input, status = 0 } = {}) {
  const run = spawnSync('/usr/bin/git', ['--no-optional-locks', ...args], {
    cwd, input, encoding: 'utf8', timeout: 3000, killSignal: 'SIGKILL',
  });
  if (run.error) throw run.error;
  assert.equal(run.status, status, `git.${args[0]}`);
  return run.stdout;
}

function init(cwd, branch) {
  mkdirSync(cwd);
  git(cwd, ['init', '-q', '--template=', '--object-format=sha1', '-b', branch]);
  git(cwd, ['config', 'user.name', 'Checkout Commit Fixture']);
  git(cwd, ['config', 'user.email', 'fixture@example.invalid']);
  assert.equal(git(cwd, ['remote']), '');
}

function snapshot(cwd) {
  const [head, parents, tree, message] = git(cwd, ['log', '-1', '--pretty=format:%H%x00%P%x00%T%x00%B']).split('\0');
  return {
    head, parents, tree, message,
    branch: git(cwd, ['symbolic-ref', '--short', 'HEAD']).trim(),
    index: git(cwd, ['ls-files', '--stage', '-z']),
    staged: git(cwd, ['diff', '--cached', '--binary']),
    unstaged: git(cwd, ['diff', '--binary']),
    status: git(cwd, ['status', '--porcelain=v1', '-z', '-uall']).split('\0').filter(Boolean),
    files: Object.fromEntries(readdirSync(cwd).filter(name => name !== '.git')
      .map(name => [name, readFileSync(join(cwd, name), 'utf8')])),
  };
}

function match(actual, expected, label) {
  for (const field of Object.keys(expected)) {
    assert.deepEqual(actual[field], expected[field], `${label}.${field}`);
  }
}

const tracked = 'tracked.txt';
const removed = 'removed.txt';
const extra = 'new file.txt';
const text = (first, last) => `${first}\n${'unchanged\n'.repeat(10)}${last}\n`;

function mixed(cwd, label) {
  const first = `${label} staged`;
  writeFileSync(join(cwd, tracked), text(first, 'last'));
  git(cwd, ['add', '--', tracked]);
  writeFileSync(join(cwd, tracked), text(first, `${label} unstaged`));
  unlinkSync(join(cwd, removed));
  // The retry may already have committed extra on main.
  const untracked = git(cwd, ['ls-files', '--', extra]) ? 'another.txt' : extra;
  writeFileSync(join(cwd, untracked), `${label} untracked\n`);
  assert.equal(git(cwd, ['show', `:${tracked}`]), text(first, 'last'));
  assert.deepEqual(snapshot(cwd).status, [` D ${removed}`, `MM ${tracked}`, `?? ${untracked}`]);
}

export function fixture(home, scope) {
  assert.match(home, /^\/tmp\/rp-9u-commit-[a-zA-Z0-9]{6}$/);
  assert.ok(scope === 'reference' || scope === 'sdk');
  const root = join(home, scope);
  mkdirSync(root);
  const main = join(root, 'main');
  const topic = join(root, 'linked tree');
  init(main, 'main');
  writeFileSync(join(main, tracked), text('first', 'last'));
  writeFileSync(join(main, removed), 'delete me\n');
  git(main, ['add', '-A']);
  git(main, ['commit', '-qm', 'base']);
  git(main, ['worktree', 'add', '-qb', 'topic', topic]);
  assert.equal(git(topic, ['rev-parse', '--path-format=absolute', '--git-common-dir']).trim(), join(main, '.git'));

  // Each next probe works even when the daemon has explicitly declined the
  // previous one. No native commit advances either SDK worktree after setup.
  function* cases() {
    mixed(topic, 'topic');
    assert.deepEqual(snapshot(main).status, []);
    yield { step: 'empty', cwd: main, empty: true };
    writeFileSync(join(main, extra), 'only untracked\n');
    assert.deepEqual(snapshot(main).status, [`?? ${extra}`]);
    yield { step: 'untracked-index', cwd: main, addAll: false, empty: true };
    yield { step: 'untracked-retry', cwd: main, addAll: true };
    mixed(main, 'main');
    yield { step: 'partial-index', cwd: topic, addAll: false };
    yield { step: 'remaining-retry', cwd: topic, addAll: true };
    writeFileSync(join(topic, 'guard.txt'), 'topic only\n');
    yield { step: 'default-all', cwd: main };
  }

  function prepare({ step, cwd, addAll, empty = false }) {
    const other = cwd === main ? topic : main;
    const before = snapshot(cwd);
    const side = snapshot(other);
    assert.ok(side.status.length > 0, 'missing side changes');
    const input = { message: `  fixture: ${step}\n\nsecond line  ` };
    if (addAll !== undefined) input.addAll = addAll;
    const expected = nativeControl(join(root, step), main, before, input, empty);
    return {
      input, branch: before.branch, before, expected,
      check(committed) {
        match(snapshot(other), side, 'side');
        const actual = snapshot(cwd);
        if (!committed) match(actual, before, 'unchanged');
        else {
          assert.ok(!empty && actual.head !== before.head, 'target.head');
          // Commit timestamps can differ. Every parent, the complete tree,
          // message, branch, index, patches and remaining files must match.
          match(actual, { ...expected, head: actual.head }, 'target');
        }
        return actual;
      },
    };
  }
  return { cases, prepare };
}

// Recreate the pre-request state in a separate repository. Copy only objects,
// never linked-worktree metadata, config or refs pointing back into the test.
function nativeControl(cwd, main, before, input, empty) {
  init(cwd, before.branch);
  cpSync(join(main, '.git/objects'), join(cwd, '.git/objects'), { recursive: true });
  git(cwd, ['update-ref', 'HEAD', before.head]);
  git(cwd, ['update-index', '-z', '--index-info'], { input: before.index });
  for (const [name, content] of Object.entries(before.files)) writeFileSync(join(cwd, name), content);
  match(snapshot(cwd), before, 'control.seed');

  if (input.addAll ?? true) git(cwd, ['add', '-A']);
  const message = input.message.trim();
  const output = git(cwd, ['commit', '-m', message], { status: empty ? 1 : 0 });
  const after = snapshot(cwd);
  if (empty) {
    assert.match(output, /nothing (?:added )?to commit/);
    match(after, before, 'control.empty');
    return after;
  }
  assert.equal(after.parents, before.head);
  assert.notEqual(after.tree, before.tree);
  assert.equal(after.message, `${message}\n`);
  assert.equal(after.staged, '');
  assert.deepEqual(after.files, before.files);
  if (input.addAll === false) {
    assert.ok(before.staged && before.unstaged);
    assert.equal(after.index, before.index);
    assert.equal(after.unstaged, before.unstaged);
    assert.deepEqual(after.status, [` D ${removed}`, ` M ${tracked}`, `?? ${extra}`]);
  } else {
    assert.deepEqual(after.status, []);
    assert.equal(after.unstaged, '');
  }
  return after;
}
