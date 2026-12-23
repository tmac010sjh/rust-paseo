// These are user-owned Git checkouts, not daemon-managed worktrees. Neither
// workspace archive nor recovery should replace, dirty or unregister either one.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const root = process.cwd();
const repo = join(root, 'repo');
function git(cwd, ...args) {
  return execFileSync('/usr/bin/git', ['-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false',
    '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid', ...args], {
    cwd, encoding: 'utf8', timeout: 2500, killSignal: 'SIGKILL', stdio: ['ignore', 'pipe', 'ignore'],
  }).trimEnd();
}

export function fixture() {
  assert.match(root, /^\/tmp\/rp-9p-archive-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  git(root, 'init', '-q', '--template=', '-b', 'main', repo);
  git(repo, 'commit', '--allow-empty', '-qm', 'base');
  const trees = [
    { slot: 'A', project: 'north', branch: 'orchid', title: 'Cobalt' },
    { slot: 'B', project: 'south', branch: 'tundra', title: 'Maple' },
  ];
  for (const tree of trees) {
    const cwd = tree.cwd = join(root, tree.project);
    git(repo, 'worktree', 'add', '-qb', tree.branch, cwd, 'main');
    writeFileSync(join(cwd, 'tracked'), `${tree.slot}\n`);
    git(cwd, 'add', 'tracked');
    git(cwd, 'commit', '-qm', tree.slot);
    tree.head = git(cwd, 'rev-parse', 'HEAD');
    tree.inode = statSync(cwd).ino;
  }
  assert.notEqual(trees[0].head, trees[1].head);
  const registration = git(repo, 'worktree', 'list', '--porcelain');
  function verify(equal) {
    equal('git.remote', '', git(repo, 'remote'));
    equal('git.worktrees', registration, git(repo, 'worktree', 'list', '--porcelain'));
    for (const { slot, cwd, branch, head, inode } of trees) {
      const key = `git.${slot}.`;
      equal(key + 'inode', inode, statSync(cwd).ino);
      equal(key + 'root', cwd, git(cwd, 'rev-parse', '--show-toplevel'));
      equal(key + 'common', join(repo, '.git'), git(cwd, 'rev-parse', '--path-format=absolute', '--git-common-dir'));
      equal(key + 'branch', branch, git(cwd, 'branch', '--show-current'));
      equal(key + 'head', head, git(cwd, 'rev-parse', 'HEAD'));
      equal(key + 'status', '', git(cwd, 'status', '--porcelain', '--untracked-files=all', '--ignored=matching'));
      equal(key + 'tracked', `${slot}\n`, readFileSync(join(cwd, 'tracked'), 'utf8'));
    }
  }
  return { trees, verify };
}
