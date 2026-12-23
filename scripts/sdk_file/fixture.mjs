// Disk is the oracle. Also compare to the intended bytes so a failed edit
// cannot turn a stale SDK result into a match.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { lstatSync, mkdirSync, readFileSync, renameSync, unlinkSync, utimesSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export function repository(root) {
  assert.match(root, /^\/tmp\/rp-8u-file-[a-zA-Z0-9]{6}$/);
  const cwd = join(root, 'repo');
  const target = 'src/note.txt', other = 'control/note.txt';
  const file = join(cwd, target);
  const control = '旁路文件 — never replace me\n';
  let content = 'initial 一\n';
  function git(...args) {
    execFileSync('/usr/bin/git', args, { cwd, timeout: 3000, killSignal: 'SIGKILL', stdio: 'ignore' });
  }
  mkdirSync(cwd);
  git('init', '-q', '-b', 'main');
  mkdirSync(join(cwd, 'src'));
  mkdirSync(join(cwd, 'control'));
  writeFileSync(file, content);
  writeFileSync(join(cwd, other), control);
  git('add', '--', target, other);
  git('-c', 'user.name=File Fixture', '-c', 'user.email=file@example.invalid', 'commit', '-qm', 'initial');

  function disk(path, expected) {
    const absolute = join(cwd, path);
    const stat = lstatSync(absolute, { bigint: true, throwIfNoEntry: false });
    if (expected === null) {
      assert.equal(stat, undefined);
      return { path, status: 'missing' };
    }
    assert.ok(stat?.isFile());
    const bytes = readFileSync(absolute);
    assert.deepEqual(bytes, Buffer.from(expected));
    assert.equal(bytes.length, Number(stat.size));
    return { path, status: 'ready', bytes, ino: stat.ino, mtimeNs: stat.mtimeNs,
      size: bytes.length, modifiedAt: stat.mtime.toISOString() };
  }
  const sentinel = disk(other, control);
  return {
    cwd, target,
    inspect() {
      assert.deepEqual(disk(other, control), sentinel);
      return { target: disk(target, content), sentinel };
    },
    edit(text) {
      const before = lstatSync(file).ino;
      writeFileSync(file, text);
      assert.equal(lstatSync(file).ino, before);
      content = text;
    },
    replace(text) {
      const before = lstatSync(file);
      const staged = join(cwd, 'src/.note.tmp');
      // Keep length equal, but give this save a distinct timestamp even on
      // coarse filesystems. Only the rename publishes it at the watched path.
      assert.equal(Buffer.byteLength(text), before.size);
      assert.notEqual(content, text);
      writeFileSync(staged, text, { flag: 'wx' });
      const stamp = Math.floor(before.mtimeMs / 1000) - 5;
      utimesSync(staged, stamp, stamp);
      const replacement = lstatSync(staged).ino;
      assert.notEqual(before.ino, replacement);
      renameSync(staged, file);
      assert.equal(lstatSync(file).ino, replacement);
      content = text;
    },
    remove() {
      unlinkSync(file);
      content = null;
    },
    recreate(text) {
      writeFileSync(file, text, { flag: 'wx' });
      content = text;
    },
  };
}
