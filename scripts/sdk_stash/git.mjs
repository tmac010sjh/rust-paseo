// Small, flat text fixture. Only this module touches the worktrees directly.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, readdirSync, readFileSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export const trees = ['main', 'topic'];
const tracked = 'tracked.txt';
const extra = 'extra file.txt';
const base = 'base\n';
const diverged = 'committed divergence\n';
const prefix = 'paseo-auto-stash: ';

function git(cwd, args, expected = 0) {
  const result = spawnSync('/usr/bin/git', args, {
    cwd, encoding: 'utf8', timeout: 3000, killSignal: 'SIGKILL',
    stdio: ['ignore', 'pipe', 'ignore'],
  });
  if (result.error) throw result.error;
  assert.equal(result.status, expected, `git ${args[0]}`);
  return result.stdout;
}

function stack(cwd) {
  const lines = git(cwd, ['stash', 'list', '--format=%gd%x00%H%x00%s']).trimEnd();
  if (!lines) return [];
  return lines.split('\n').map((line, i) => {
    const [ref, oid, message] = line.split('\0');
    assert.equal(ref, `stash@{${i}}`);
    assert.match(oid, /^[0-9a-f]{40}$/);
    return { oid, message };
  });
}

// Filter *after* numbering. In particular the older Paseo entry is #2, not #1.
export function entries(stack, paseoOnly) {
  return stack.map(({ message }, index) => {
    const isPaseo = message.includes(prefix);
    const branch = isPaseo ? message.split(prefix)[1] : null;
    return { index, message, isPaseo, branch };
  }).filter(row => !paseoOnly || row.isPaseo);
}

function workspace(cwd) {
  const files = Object.fromEntries(readdirSync(cwd).filter(name => name !== '.git')
    .map(name => [name, readFileSync(join(cwd, name), 'utf8')]));
  return {
    head: git(cwd, ['rev-parse', 'HEAD']).trim(), files,
    index: git(cwd, ['ls-files', '--stage']),
    status: git(cwd, ['--no-optional-locks', 'status', '--porcelain=v1', '-uall']),
  };
}

// A stash commit stores the worktree, parent 2 the index and parent 3 the
// untracked files. Inspect those objects, not just the subject or the diffstat.
function blobs(cwd, oid) {
  assert.equal(git(cwd, ['ls-tree', '-r', '--name-only', oid]), `${tracked}\n`);
  assert.equal(git(cwd, ['ls-tree', '-r', '--name-only', `${oid}^3`]), `${extra}\n`);
  return {
    [tracked]: git(cwd, ['show', `${oid}:${tracked}`]),
    [extra]: git(cwd, ['show', `${oid}^3:${extra}`]),
  };
}

function isolated(tree, before, after) {
  const other = tree === 'main' ? 'topic' : 'main';
  assert.deepEqual(after[other], before[other]);
  assert.equal(after[tree].head, before[tree].head);
}

export function repository(root) {
  assert.match(root, /^\/tmp\/rp-8r-stash-[a-zA-Z0-9]{6}$/);
  const dirs = { main: join(root, 'main'), topic: join(root, 'linked tree') };
  const { main, topic } = dirs;
  mkdirSync(main);
  git(main, ['init', '-q', '-b', 'main', '--object-format=sha1']);
  git(main, ['config', 'user.name', 'Stash Fixture']);
  git(main, ['config', 'user.email', 'fixture@example.invalid']);
  writeFileSync(join(main, tracked), base);
  git(main, ['add', tracked]);
  git(main, ['commit', '-qm', 'base']);
  git(main, ['worktree', 'add', '-qb', 'topic', topic]);
  for (const cwd of [main, topic]) {
    assert.equal(git(cwd, ['rev-parse', '--path-format=absolute', '--git-common-dir']).trim(), join(main, '.git'));
  }

  function snapshot() {
    for (const tree of trees) assert.equal(git(dirs[tree], ['branch', '--show-current']).trim(), tree);
    const shared = stack(main);
    assert.deepEqual(stack(topic), shared);
    return { stack: shared, main: workspace(main), topic: workspace(topic) };
  }

  function change(tree, label = tree) {
    const cwd = dirs[tree];
    assert.equal(workspace(cwd).status, '');
    writeFileSync(join(cwd, tracked), `${label} staged\n`);
    git(cwd, ['add', tracked]);
    writeFileSync(join(cwd, tracked), `${label} working\n`);
    writeFileSync(join(cwd, extra), `${label} untracked\n`);
    assert.equal(git(cwd, ['show', `:${tracked}`]), `${label} staged\n`);
    assert.equal(workspace(cwd).status, `MM ${tracked}\n?? "${extra}"\n`);
  }

  function guard(tree, enabled) {
    const file = join(dirs[tree], 'guard.txt');
    if (enabled) writeFileSync(file, `${tree} only\n`);
    else unlinkSync(file);
  }

  function push(tree, branch) {
    const cwd = dirs[tree];
    const label = branch === null ? 'ordinary Git entry' : prefix + branch;
    return {
      native: () => git(cwd, ['stash', 'push', '-u', '-m', label]),
      check(before, after) {
        isolated(tree, before, after);
        assert.equal(after[tree].status, '');
        assert.deepEqual(after[tree].files, { [tracked]: base });
        const [saved, ...older] = after.stack;
        assert.deepEqual(older, before.stack);
        assert.equal(saved.message, `On ${tree}: ${label}`);
        const { oid } = saved;
        assert.equal(git(cwd, ['rev-parse', `${oid}^1`]).trim(), before[tree].head);
        assert.deepEqual(blobs(cwd, oid), before[tree].files);
        const format = '--format=%(objectmode) %(objectname) 0%x09%(path)';
        assert.equal(git(cwd, ['ls-tree', '-r', format, `${oid}^2`]), before[tree].index);
      },
    };
  }

  function diverge(tree) {
    const cwd = dirs[tree];
    assert.equal(workspace(cwd).status, '');
    writeFileSync(join(cwd, tracked), diverged);
    git(cwd, ['commit', '-qam', 'force three-way conflict']);
    assert.equal(workspace(cwd).status, '');
  }

  function pop(tree, index, conflict = false) {
    const cwd = dirs[tree];
    return {
      native: () => git(cwd, ['stash', 'pop', `stash@{${index}}`], conflict ? 1 : 0),
      check(before, after) {
        isolated(tree, before, after);
        assert.equal(before[tree].status, '');
        const saved = blobs(cwd, before.stack[index].oid);
        const result = after[tree];
        if (!conflict) {
          assert.deepEqual(after.stack, before.stack.filter((_, i) => i !== index));
          assert.deepEqual(result.files, saved);
          assert.equal(result.index, before[tree].index); // pop without --index
          assert.equal(result.status, ` M ${tracked}\n?? "${extra}"\n`);
          return;
        }
        assert.deepEqual(after.stack, before.stack); // same OIDs, including the failed pop
        assert.equal(result.status, `UU ${tracked}\n?? "${extra}"\n`);
        assert.equal(result.files[extra], saved[extra]);
        const lines = result.files[tracked].split('\n');
        assert.match(lines[0], /^<<<<<<< /);
        assert.deepEqual(lines.slice(1, 4), [diverged.trimEnd(), '=======', saved[tracked].trimEnd()]);
        assert.match(lines[4], /^>>>>>>> /);
        assert.deepEqual(lines.slice(5), ['']);
        for (const [stage, value] of [[1, base], [2, diverged], [3, saved[tracked]]]) {
          assert.equal(git(cwd, ['show', `:${stage}:${tracked}`]), value);
        }
      },
    };
  }

  return { dirs, snapshot, change, guard, push, pop, diverge };
}
