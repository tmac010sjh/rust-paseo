import assert from 'node:assert/strict';
import {
  closeSync, mkdirSync, openSync, readdirSync, readFileSync, renameSync, rmSync,
  statSync, symlinkSync, utimesSync,
} from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const baseline = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
export const version = '0.21.0';

export function manifest(pkg) {
  const file = join(baseline, pkg, 'package.json');
  const info = JSON.parse(readFileSync(file, 'utf8'));
  assert.equal(info.name, `@getpaseo/${pkg}`);
  assert.equal(info.version, version);
  return file;
}

export async function loadOracle() {
  const service = new URL('dist/server/server/file-explorer/service.js', pathToFileURL(manifest('server')));
  const { listDirectoryEntries } = await import(service);
  return listDirectoryEntries;
}

// Advance only after the caller finishes all observations of the previous state.
export function* changes(root) {
  const left = '左 侧';
  const right = 'right';
  const name = '同 名';
  const renamed = '改 名';
  const old = join(left, name);
  const other = join(right, name);
  const moved = join(left, renamed);
  const touch = path => closeSync(openSync(join(root, path), 'wx'));
  const leftFiles = ['左.txt', '.secret'];
  const sibling = { path: other, names: ['右.txt'] };
  const top = [left, right, '.隐藏', 'empty', '.dot', 'z-newest.txt', 'dangling'];
  for (const dir of [old, other, '.隐藏', 'empty']) mkdirSync(join(root, dir), { recursive: true });
  for (const file of leftFiles) touch(join(old, file));
  touch(join(other, '右.txt'));
  touch('.隐藏/有 空格');
  touch('.dot');
  touch('z-newest.txt');
  symlinkSync('absent-target', join(root, 'dangling'));
  // Force a non-alphabetic first entry and ties, independent of filesystem timing.
  for (const entry of top) {
    if (entry === 'dangling') continue;
    const t = entry === 'z-newest.txt' ? 1700000010 : 1700000000;
    utimesSync(join(root, entry), t, t);
  }
  yield { step: 'root', path: '.', names: top };
  yield { step: 'hidden', path: '.隐藏', names: ['有 空格'] };
  yield { step: 'empty', path: 'empty', names: [] };
  yield { step: 'left', path: left, names: [name] };
  yield { step: 'right', path: right, names: [name] };
  yield { step: 'left-child', path: old, names: leftFiles };
  yield { step: 'right-child', ...sibling };

  renameSync(join(root, old), join(root, moved));
  yield { step: 'rename-parent', path: left, names: [renamed] };
  yield { step: 'rename-old', path: old, names: null };
  yield { step: 'rename-new', path: moved, names: leftFiles };
  yield { step: 'rename-sibling', ...sibling };

  rmSync(join(root, moved), { recursive: true });
  yield { step: 'delete-parent', path: left, names: [] };
  yield { step: 'delete-old', path: moved, names: null };
  yield { step: 'delete-sibling', ...sibling };

  mkdirSync(join(root, moved));
  yield { step: 'recreate-parent', path: left, names: [renamed] };
  yield { step: 'recreate-empty', path: moved, names: [] };
  touch(join(moved, '重 建.txt'));
  yield { step: 'recreate-refresh', path: moved, names: ['重 建.txt'] };
  yield { step: 'recreate-sibling', ...sibling };
}

// The disk view is independent of the SDK and the server. A missing directory
// is never represented by an empty list. Only the known broken link may drop.
export function diskView(root, { path, names }) {
  const dir = join(root, path);
  if (names === null) {
    assert.throws(() => readdirSync(dir), { code: 'ENOENT' });
    return null;
  }
  const children = readdirSync(dir, { withFileTypes: true });
  assert.deepEqual(children.map(c => c.name).sort(), [...names].sort());
  const entries = [];
  for (const child of children) {
    const { name } = child;
    const entry = join(dir, name);
    if (path === '.' && name === 'dangling') {
      assert.ok(child.isSymbolicLink());
      assert.throws(() => statSync(entry), { code: 'ENOENT' });
      continue;
    }
    assert.ok(child.isDirectory() || child.isFile());
    const { size, mtime } = statSync(entry);
    entries.push({ name, path: join(path, name), kind: child.isDirectory() ? 'directory' : 'file',
      size, modifiedAt: mtime.toISOString() });
  }
  entries.sort((a, b) => Date.parse(b.modifiedAt) - Date.parse(a.modifiedAt) || a.name.localeCompare(b.name));
  return { path, entries };
}

export async function offlineView(listDirectoryEntries, root, path) {
  try { return await listDirectoryEntries({ root, relativePath: path }); }
  catch (error) {
    if (error.code === 'ENOENT') return null;
    throw error;
  }
}

// Only report labels, counts and known fixture names, never raw SDK output.
export function differences(expected, actual) {
  if (expected === null) return actual === null ? {} : { stale_path: true };
  if (!Array.isArray(actual?.entries)) return { invalid_listing: true };
  const diff = {};
  if (actual.path !== expected.path) diff.path = true;
  const wanted = expected.entries.map(e => e.name);
  const found = new Map(actual.entries.map(e => [e.name, e]));
  if (found.size !== actual.entries.length) diff.duplicates = true;
  const missing = wanted.filter(name => !found.has(name));
  const extra = [...found.keys()].filter(name => !wanted.includes(name));
  if (missing.length) diff.filtered = missing;
  if (extra.length) diff.extra = extra.length;
  if (!missing.length && !extra.length && !diff.duplicates &&
      wanted.some((name, i) => name !== actual.entries[i].name)) diff.order = true;
  for (const entry of expected.entries) {
    const row = found.get(entry.name);
    if (!row) continue;
    for (const key of ['path', 'kind', 'size', 'modifiedAt']) {
      if (entry[key] !== row[key]) (diff[key + '_mismatch'] ??= []).push(entry.name);
    }
  }
  return diff;
}
