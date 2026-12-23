// Independent Git oracle for newline-terminated text, including edited renames.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export function* history(root) {
  assert.match(root, /^\/tmp\/rp-8x-commits-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  const cwd = join(root, 'repo');
  mkdirSync(cwd);
  let clock = 1700000000;
  function git(...args) {
    const date = `${clock} +0000`;
    return execFileSync('/usr/bin/git', args, {
      cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 3000, killSignal: 'SIGKILL',
      env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date },
    });
  }
  const write = (path, text) => writeFileSync(join(cwd, path), text);
  const rev = name => git('rev-parse', name).trim();
  const revisions = range => git('rev-list', range).trim().split('\n').filter(Boolean);
  function commit(subject, seconds = 1) {
    clock += seconds;
    git('add', '-A');
    git('commit', '-qm', subject);
  }
  git('init', '-q', '-b', 'main');
  git('config', 'user.name', 'History Fixture');
  git('config', 'user.email', 'fixture@example.invalid');
  const empty = git('mktree').trim();

  function patch(parent, sha, mode, ...paths) {
    const raw = git('diff', mode, '--numstat', '--patch', '--unified=3', parent, sha, '--', ...paths);
    assert.match(raw, /^\d+\t\d+\t/);
    assert.equal(raw.match(/^diff --git /gm)?.length, 1);
    const [additions, deletions] = raw.split('\t', 2).map(Number);
    const start = raw.indexOf('\n@@ ');
    assert.ok(start > 0 && additions + deletions > 0);
    // SDK hunk headers omit Git's optional trailing function context.
    const lines = raw.slice(start + 1, -1).replace(/^(@@ .+? @@).*$/gm, '$1').split('\n');
    return { path: paths.at(-1), isNew: /^new file mode /m.test(raw), isDeleted: /^deleted file mode /m.test(raw),
      additions, deletions, lines };
  }

  const records = new Map();
  function record(sha) {
    if (records.has(sha)) return records.get(sha);
    const [shortSha, authorName, authorDate, subject, parents] = git('show', '-s',
      '--format=%h%x00%an%x00%aI%x00%s%x00%P', sha).trimEnd().split('\0');
    const parent = parents.split(' ')[0] || empty;
    const fields = git('diff', '-M', '--name-status', '-z', parent, sha, '--').split('\0');
    assert.equal(fields.pop(), '');
    const files = [], changes = [];
    for (let i = 0; i < fields.length;) {
      const status = { A: 'added', M: 'modified', D: 'deleted', R: 'renamed' }[fields[i++][0]];
      assert.ok(status);
      const paths = status === 'renamed' ? [fields[i++], fields[i++]] : [fields[i++]];
      const expected = patch(parent, sha, '-M', ...paths);
      const { path, additions, deletions } = expected;
      files.push({ path, status, additions, deletions });
      const split = status === 'renamed' ? paths.map(p => patch(parent, sha, '--no-renames', p)) : null;
      changes.push({ sha, subject, expected, split });
    }
    assert.ok(files.length);
    const entry = { sha, shortSha, authorName, authorDate, subject, files };
    records.set(sha, { entry, changes });
    return records.get(sha);
  }

  function snapshot(label, totalBase, totalWork = 0) {
    const baseRef = git('branch', '--show-current').trim() === 'main' ? null : 'main';
    const base = revisions(baseRef ? git('merge-base', baseRef, 'HEAD').trim() : 'HEAD');
    const work = baseRef ? revisions(`${baseRef}..HEAD`) : [];
    assert.equal(base.length, totalBase);
    assert.equal(work.length, totalWork);
    const hashes = [...work, ...base.slice(0, 10)];
    assert.equal(new Set(hashes).size, hashes.length);
    if (baseRef) assert.ok(!hashes.includes(rev(baseRef)));
    const remote = new Set(revisions('--remotes'));
    const commits = hashes.map((sha, i) => ({
      ...record(sha).entry, isOnBase: i >= work.length, isOnRemote: remote.has(sha),
    }));
    return { label, cwd, expected: { baseRef, commits }, changes: hashes.flatMap(sha => record(sha).changes) };
  }

  const text = (first, last) => `${first}\nline 2\nline 3\nline 4\nline 5\nline 6\nline 7\nline 8\n${last}\n`;
  write('notes.txt', 'root\n');
  write('old name.txt', text('rename source', 'end'));
  write('obsolete.txt', 'removed later\n');
  write('join.txt', text('top', 'bottom'));
  commit('root');
  assert.equal(git('show', '-s', '--format=%P', 'HEAD'), '\n');
  for (let n = 2; n <= 11; n++) {
    write('notes.txt', `base ${n}\n`);
    commit(`base-${n}`);
    // Local tracking ref only, no remote URL or network access.
    if (n === 7) git('update-ref', 'refs/remotes/offline/published', 'HEAD');
    if (n >= 9) yield snapshot(`base-${n}`, n);
  }

  git('branch', 'topic');
  write('main-only.txt', 'outside the merge base\n');
  commit('main-only');
  git('switch', '-q', 'topic');
  write('notes.txt', 'first edit\n');
  commit('same-a');
  write('notes.txt', 'second edit\n');
  commit('same-b', 0);
  assert.equal(new Set(git('log', '-2', '--format=%ct').trim().split('\n')).size, 1);
  git('mv', 'old name.txt', 'new name.txt');
  write('new name.txt', text('edited', 'end'));
  commit('rename');
  git('rm', 'obsolete.txt');
  commit('delete');
  for (let n = 5; n <= 8; n++) {
    write('notes.txt', text(`topic ${n}`, `footer ${n}`));
    commit(`topic-${n}`);
  }
  // Both parent comparisons change the same file with the same line counts,
  // but only the first-parent patch changes the bottom line.
  git('switch', '-qc', 'side');
  write('join.txt', text('top', 'side'));
  commit('side');
  git('switch', '-q', 'topic');
  write('join.txt', text('topic', 'bottom'));
  commit('first-parent');
  const first = rev('HEAD'), second = rev('side');
  clock++;
  git('merge', '--no-ff', '-m', 'merge', 'side');
  assert.equal(git('show', '-s', '--format=%P', 'HEAD').trim(), `${first} ${second}`);
  assert.notDeepEqual(patch(first, 'HEAD', '-M', 'join.txt'), patch(second, 'HEAD', '-M', 'join.txt'));
  assert.equal(git('status', '--porcelain'), '');
  const clean = snapshot('merge', 11, 11);
  yield clean;

  write('join.txt', 'index only\n');
  git('add', 'join.txt');
  write('join.txt', 'worktree only\n');
  write('scratch.txt', 'untracked only\n');
  const dirty = 'MM join.txt\n?? scratch.txt\n';
  assert.equal(git('status', '--porcelain'), dirty);
  assert.equal(git('diff', 'HEAD^1', 'HEAD', '--', 'notes.txt', 'scratch.txt'), '');
  yield { ...clean, label: 'dirty' };
  assert.equal(rev('HEAD'), clean.expected.commits[0].sha);
  assert.equal(git('status', '--porcelain'), dirty);
  assert.equal(git('show', ':join.txt'), 'index only\n');
  assert.equal(readFileSync(join(cwd, 'join.txt'), 'utf8'), 'worktree only\n');
  assert.equal(readFileSync(join(cwd, 'scratch.txt'), 'utf8'), 'untracked only\n');
}
