import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, realpathSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const subdir = '代码 子目录';
function git(cwd, ...args) {
  return execFileSync('/usr/bin/git', args, {
    cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 4000, killSignal: 'SIGKILL',
  });
}

// Parse -z, not the quoted, line-delimited format. No trim on a path.
function porcelain(cwd) {
  const raw = git(cwd, 'worktree', 'list', '--porcelain', '-z');
  assert.ok(raw.endsWith('\0\0'));
  return raw.slice(0, -2).split('\0\0').map(record => {
    const fields = record.split('\0');
    // This fixture never creates bare, missing, locked or prunable entries.
    assert.equal(fields.length, 3);
    const [, path] = /^worktree (.+)$/.exec(fields[0]);
    const [, head] = /^HEAD ([0-9a-f]{40})$/.exec(fields[1]);
    const branchName = fields[2] === 'detached' ? null : /^branch refs\/heads\/(.+)$/.exec(fields[2])[1];
    assert.equal(realpathSync(path), path);
    return { path, head, branchName };
  });
}

// The expected plan is not derived from the SDK or upstream implementation.
function snapshot(name, plan) {
  const rows = porcelain(plan[0].path);
  assert.equal(rows.length, plan.length);
  assert.equal(rows[0].path, plan[0].path);
  assert.equal(new Set(rows.map(row => row.path)).size, rows.length);
  const views = [];
  for (const { label, ...expected } of plan) {
    assert.deepEqual(rows.find(row => row.path === expected.path), expected);
    for (const nested of [false, true]) {
      views.push({ label: nested ? `${label}/sub` : label, top: expected.path,
        cwd: nested ? join(expected.path, subdir) : expected.path });
    }
  }
  return { name, rows, plan, views };
}

export function gitView(stage, { cwd, top }) {
  const root = git(cwd, 'rev-parse', '--show-toplevel').replace(/\n$/, '');
  assert.equal(root, top);
  const rows = porcelain(cwd);
  assert.deepEqual(rows, stage.rows);
  return rows.map(row => ({ ...row, containsCwd: row.path === root }));
}

export function* stages(root) {
  assert.match(root, /^\/tmp\/rp-10b-trees-[A-Za-z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.cwd(), root);
  const main = join(root, '主 仓库');
  const source = join(root, '功能 工作树');
  const moved = join(root, '迁移 后');
  const detached = join(root, '分离 HEAD');
  git(root, 'init', '-q', '-b', 'main', main);
  git(main, 'config', 'user.name', 'Worktree Fixture');
  git(main, 'config', 'user.email', 'trees@example.invalid');
  mkdirSync(join(main, subdir));
  const commits = [];
  for (let i = 0; i < 6; i++) {
    writeFileSync(join(main, subdir, '版本.txt'), `${i}\n`);
    git(main, 'add', '--all');
    git(main, 'commit', '-qm', `revision ${i}`);
    commits.push(git(main, 'rev-parse', 'HEAD').trim());
  }
  assert.equal(new Set(commits).size, 6);
  const primary = { label: 'main', path: main, head: commits[5], branchName: 'main' };
  const fixed = { label: 'detached', path: detached, head: commits[0], branchName: null };
  const add = (label, path, branchName, head) => {
    git(main, 'worktree', 'add', '-q', '-b', branchName, path, head);
    return { label, path, head, branchName };
  };
  const stage = (name, ...links) => snapshot(name, [primary, ...links, fixed]);
  git(main, 'worktree', 'add', '-q', '--detach', detached, fixed.head);
  const original = add('source', source, 'feature/原始', commits[1]);
  yield stage('initial', original);

  git(main, 'worktree', 'move', source, moved);
  assert.ok(!existsSync(source));
  const migrated = { ...original, label: 'moved', path: moved };
  yield stage('moved', migrated);

  const reuse = add('source', source, 'feature/reuse', commits[2]);
  yield stage('source-reused', migrated, reuse);

  git(main, 'worktree', 'remove', moved);
  assert.ok(!existsSync(moved));
  yield stage('removed', reuse);

  const rebuilt = add('moved', moved, 'feature/rebuilt', commits[3]);
  yield stage('rebuilt', rebuilt, reuse);

  // No intervening read at the missing path: even the set of valid paths is identical.
  git(main, 'worktree', 'remove', moved);
  assert.ok(!existsSync(moved));
  const replaced = add('moved', moved, 'feature/replaced', commits[4]);
  yield stage('hot-replaced', replaced, reuse);
  yield stage('reconnected', replaced, reuse);
}
