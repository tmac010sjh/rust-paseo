// Local Git is the authority on ref existence, independent of both Paseo implementations.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';

export const trees = ['main', 'linked'];
export const prefix = 'sync/中文';
export const original = `${prefix}-初版`;
export const renamed = `${prefix}-改名`;

function git(cwd, ...args) {
  return execFileSync('/usr/bin/git', args, {
    cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 3000, killSignal: 'SIGKILL',
  }).trimEnd();
}

// The fixture has no origin/* aliases, symbolic refs or remote-tracking refs.
function heads(cwd) {
  const refs = git(cwd, 'for-each-ref', '--sort=refname', '--format=%(refname)%09%(committerdate:unix)',
    'refs/heads/', 'refs/remotes/');
  return new Map(refs.split('\n').map(line => {
    const [ref, date] = line.split('\t');
    assert.match(ref, /^refs\/heads\/.+/);
    assert.ok(Number(date) > 0);
    return [ref.slice('refs/heads/'.length), Number(date)];
  }));
}

export function repository(root) {
  assert.match(root, /^\/tmp\/rp-9x-branches-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  const dirs = { main: join(root, 'main'), linked: join(root, '关联 tree') };
  const { main, linked } = dirs;
  mkdirSync(main);
  git(main, 'init', '-q', '-b', 'main');
  git(main, 'config', 'user.name', 'Branches Fixture');
  git(main, 'config', 'user.email', 'branches@example.invalid');
  function commit(day, names) {
    // Distinct committer dates without depending on the speed of the machine.
    const date = `2024-01-0${day}T12:00:00Z`;
    execFileSync('/usr/bin/git', ['commit', '--allow-empty', '-qm', `day-${day}`], {
      cwd: main, env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date },
      stdio: 'ignore', timeout: 3000, killSignal: 'SIGKILL',
    });
    for (const name of names) git(main, 'branch', name);
  }
  // Enough heads to distinguish the SDK default page from a 20-item page.
  commit(1, ['feature/app', ...Array.from({ length: 14 }, (_, i) => `bulk/b${10 + i}`)]);
  commit(2, ['feature/apple', 'feature/apply', 'feature/应用', 'feature/应用程序']);
  commit(3, ['chore/feature/app', 'fix/应用']);
  git(main, 'tag', 'feature/app-tag');
  git(main, 'worktree', 'add', '-qb', 'linked', linked);
  for (const tree of trees) {
    assert.equal(git(dirs[tree], 'rev-parse', '--path-format=absolute', '--git-common-dir'), join(main, '.git'));
    assert.equal(git(dirs[tree], 'branch', '--show-current'), tree);
    assert.equal(git(dirs[tree], 'remote'), '');
  }
  const initial = heads(main);
  assert.equal(initial.size, 23);
  assert.deepEqual(heads(linked), initial);
  let current;
  function snapshot(tree) {
    const actual = heads(dirs[tree]);
    const expected = new Map(initial);
    if (current) expected.set(current, initial.get('main'));
    assert.deepEqual(actual, expected);
    return actual;
  }
  function change(step, writer) {
    const cwd = dirs[writer];
    switch (step) {
      case 'create': git(cwd, 'branch', original); current = original; break;
      case 'rename': git(cwd, 'branch', '-m', original, renamed); current = renamed; break;
      case 'delete': git(cwd, 'branch', '-d', renamed); current = undefined; break;
      default: assert.fail('unexpected step');
    }
  }
  return { dirs, snapshot, change };
}
