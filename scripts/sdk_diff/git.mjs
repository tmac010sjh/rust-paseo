// Independent oracle for this small, tracked, newline-terminated text fixture.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export function repository(root) {
  assert.match(root, /^\/tmp\/rp-8a-diff-[a-zA-Z0-9]{6}$/);
  const cwd = join(root, 'repo');
  mkdirSync(cwd);
  function git(...args) {
    return execFileSync('/usr/bin/git', ['--no-optional-locks', ...args], {
      cwd, encoding: 'utf8', timeout: 3000, killSignal: 'SIGKILL',
      env: { HOME: root, PATH: '/usr/bin:/bin', LANG: 'C', TMPDIR: root,
        GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0' },
      stdio: ['ignore', 'pipe', 'ignore'],
    });
  }
  const write = (name, text) => writeFileSync(join(cwd, name), text);
  let intended;
  function edit(value) {
    intended = `before\n${value}\nafter\n`;
    write('state.txt', intended);
  }
  const from = 'old name.txt', to = 'new name.txt';
  git('init', '-q', '-b', 'main');
  git('config', 'user.name', 'Diff Fixture');
  git('config', 'user.email', 'fixture@example.invalid');
  edit('clean');
  write(from, 'move me\nwithout edits\n');
  // Switching refs changes the removed line but not paths or line counts.
  for (const version of ['early', 'recent', 'tip']) {
    write('history.txt', `${version}\n`);
    git('add', '--all');
    git('commit', '-qm', version);
    if (version !== 'tip') git('branch', version);
  }

  // A direct diff against the branch tip must not pass as a merge-base diff.
  git('switch', '-q', 'early');
  write('history.txt', 'side branch only\n');
  git('commit', '-qam', 'diverge');
  git('switch', '-q', 'main');
  assert.equal(git('status', '--porcelain'), '');

  function files({ mode, baseRef }) {
    assert.equal(readFileSync(join(cwd, 'state.txt'), 'utf8'), intended);
    assert.ok(['uncommitted', 'base', 'all'].includes(mode));
    const base = mode === 'uncommitted' ? 'HEAD' : git('merge-base', baseRef, 'HEAD').trim();
    const revisions = mode === 'base' ? [base, 'HEAD'] : [base];
    const diff = (...flags) => git('diff', '--no-renames', '--no-color', ...revisions, ...flags);
    const fields = diff('--name-status', '-z', '--').split('\0');
    assert.equal(fields.pop(), '');
    const result = [];
    for (let i = 0; i < fields.length; i += 2) {
      const status = fields[i], path = fields[i + 1];
      assert.match(status, /^[AMD]$/);
      // Compare the actual unified patch, not just a path set or a substring.
      const patch = diff('--patch', '--unified=3', '--', path);
      const start = patch.indexOf('@@ ');
      assert.ok(start >= 0 && patch.endsWith('\n'));
      const lines = patch.slice(start, -1).split('\n');
      result.push({ path, isNew: status === 'A', isDeleted: status === 'D',
        additions: lines.filter(line => line.startsWith('+')).length,
        deletions: lines.filter(line => line.startsWith('-')).length, lines });
    }
    return result;
  }

  return {
    cwd, edit, files,
    stage() {
      assert.equal(git('diff', '--name-status'), 'M\tstate.txt\n');
      git('add', '--', 'state.txt');
      assert.equal(git('diff', '--cached', '--name-status'), 'M\tstate.txt\n');
      assert.equal(git('diff', '--name-status'), '');
    },
    rename() {
      git('mv', '--', from, to);
      assert.equal(git('diff', '--cached', '--find-renames=100%', '--name-status', '-z', '--', from, to),
        `R100\0${from}\0${to}\0`);
    },
    commit() {
      git('commit', '-qm', 'only the staged version and rename');
      assert.equal(git('diff', '--name-status'), 'M\tstate.txt\n');
    },
  };
}
