// Each case has three independent repositories (native Git, v0.21, SDK).
// Fixed dates make their commit and index object IDs directly comparable.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { lstatSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const feature = 'feature/next';
export const cases = [
  { name: 'clean', branch: feature },
  { name: 'linked', branch: feature, linked: true },
  { name: 'same', branch: 'main' },
  { name: 'missing', branch: 'absent', reject: 'missing' },
  { name: 'occupied', branch: 'parked', reject: 'occupied' },
  { name: 'carry', branch: feature, dirty: 'mixed', reject: 'dirty' },
  { name: 'overwrite-tracked', branch: feature, dirty: 'tracked', reject: 'dirty', linked: true },
  { name: 'overwrite-untracked', branch: feature, dirty: 'untracked', reject: 'dirty' },
  { name: 'dirty-same', branch: 'main', dirty: 'mixed', reject: 'dirty' },
  { name: 'dirty-missing', branch: 'absent', dirty: 'mixed', reject: 'missing' },
];
const date = '2026-01-01T00:00:00Z';
function git(cwd, args, rejected) {
  const run = spawnSync('/usr/bin/git', ['--no-optional-locks', '-c', 'user.name=Fixture',
    '-c', 'user.email=fixture@example.invalid', ...args], {
    cwd, encoding: 'utf8', timeout: 3500, killSignal: 'SIGKILL',
    env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date },
  });
  if (run.error) throw run.error;
  if (rejected) {
    assert.ok([1, 128].includes(run.status));
    assert.match(run.stderr, rejected);
  } else assert.equal(run.status, 0, `git.${args[0]}`);
  return run.stdout.trimEnd();
}

function tree(cwd) {
  const files = {};
  for (const name of readdirSync(cwd)) {
    if (name === '.git') continue;
    const path = join(cwd, name), stat = lstatSync(path);
    assert.ok(stat.isFile()); // flat fixture, no symlinks or subdirectories
    files[name] = { mode: stat.mode, bytes: readFileSync(path) };
  }
  return {
    branch: git(cwd, ['rev-parse', '--abbrev-ref', 'HEAD']),
    head: git(cwd, ['rev-parse', 'HEAD']),
    index: git(cwd, ['ls-files', '--stage', '-v', '-z']).split('\0').filter(Boolean),
    status: git(cwd, ['status', '--porcelain=v1', '-z', '-uall']).split('\0').filter(Boolean),
    files,
  };
}

function mixed(cwd, label) {
  writeFileSync(join(cwd, 'keep'), `${label} staged\n`);
  git(cwd, ['add', 'keep']);
  writeFileSync(join(cwd, 'keep'), `${label} unstaged\n`);
  writeFileSync(join(cwd, 'private'), `${label} untracked\n`);
  assert.equal(git(cwd, ['show', ':keep']), `${label} staged`);
}
const mixedStatus = ['MM keep', '?? private'];

export function fixture(spec, role) {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-10g-switch-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.ok(cases.includes(spec) && ['git', 'upstream', 'sdk'].includes(role));
  const dir = join(root, `${spec.name}-${role}`);
  const main = join(dir, 'main'), linked = join(dir, 'linked tree');
  const [target, side] = spec.linked ? [linked, main] : [main, linked];
  mkdirSync(dir);
  git(dir, ['init', '-q', '--template=', '-b', 'main', main]);
  assert.equal(git(main, ['remote']), '');
  writeFileSync(join(main, 'keep'), `common ${spec.name}\n`);
  writeFileSync(join(main, 'change'), 'base\n');
  git(main, ['add', '-A']);
  git(main, ['commit', '-qm', 'base']);
  git(main, ['checkout', '-qb', feature]);
  writeFileSync(join(main, 'change'), 'next\n');
  writeFileSync(join(main, 'added'), 'new tracked file\n');
  git(main, ['add', '-A']);
  git(main, ['commit', '-qm', 'feature']);
  const destination = tree(main);
  git(main, ['checkout', '-q', 'main']);
  git(main, ['worktree', 'add', '-qb', 'parked', linked]);
  writeFileSync(join(linked, 'change'), 'linked\n');
  git(linked, ['commit', '-qam', 'parked']);
  assert.equal(git(linked, ['rev-parse', '--path-format=absolute', '--git-common-dir']), join(main, '.git'));
  mixed(side, 'side');
  if (spec.dirty === 'mixed') mixed(target, 'target');
  if (spec.dirty === 'tracked') writeFileSync(join(target, 'change'), 'private edit\n');
  if (spec.dirty === 'untracked') writeFileSync(join(target, 'added'), 'private new file\n');

  function snapshot() {
    return {
      target: tree(target), side: tree(side),
      refs: git(main, ['show-ref']),
      worktrees: git(main, ['worktree', 'list', '--porcelain']).replaceAll(`${dir}/`, ''),
    };
  }
  const before = snapshot();
  assert.equal(before.target.branch, spec.linked ? 'parked' : 'main');
  assert.equal(before.side.branch, spec.linked ? 'main' : 'parked');
  assert.equal(new Set([before.target.head, before.side.head, destination.head]).size, 3);
  assert.deepEqual(before.side.status, mixedStatus);
  assert.deepEqual(before.target.status, {
    mixed: mixedStatus, tracked: [' M change'], untracked: ['?? added'],
  }[spec.dirty] ?? []);
  return { main, target, side, snapshot, before, destination };
}

export function nativeControl(spec) {
  const { target, snapshot, before, destination } = fixture(spec, 'git');
  const reason = {
    missing: /pathspec .* did not match/, occupied: /already (?:used by worktree|checked out)/,
    'dirty-missing': /pathspec .* did not match/,
    'overwrite-tracked': /local changes .*would be overwritten by checkout/,
    'overwrite-untracked': /untracked working tree files would be overwritten by checkout/,
  }[spec.name];
  git(target, ['checkout', spec.branch], reason);
  const after = snapshot();
  const outcome = reason ? 'refused' : spec.branch === before.target.branch ? 'same' : 'switched';
  if (outcome !== 'switched') assert.deepEqual(after, before);
  else {
    assert.deepEqual(after.side, before.side);
    assert.equal(after.refs, before.refs);
    assert.equal(after.target.branch, spec.branch);
    if (!spec.dirty) assert.deepEqual(after.target, destination);
    else {
      // Native Git really carried both layers of the edit plus the private file.
      assert.equal(spec.name, 'carry');
      const { keep, private: extra } = before.target.files;
      const index = destination.index.map(line => line.endsWith('\tkeep')
        ? before.target.index.find(item => item.endsWith('\tkeep')) : line);
      assert.deepEqual(after.target, { ...destination, index, status: mixedStatus,
        files: { ...destination.files, keep, private: extra } });
    }
  }
  return { outcome, before, after };
}
