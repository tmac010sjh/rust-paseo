// Only RP-9J's filesystem primitives are reused. Its host-specific loader is not called.
import assert from 'node:assert/strict';
import {lstatSync, mkdirSync, readdirSync, readlinkSync, renameSync, statSync, symlinkSync,
  unlinkSync, utimesSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {isDeepStrictEqual} from 'node:util';
import {changes, diskView} from '../../sdk_folder/tree.mjs';

// Compare the whole fixture across a read, including siblings and the dangling
// link itself. atime can change on a read. Local file identifiers never leave JS.
function stamp(root) {
  const rows = [];
  function walk(path) {
    const s = lstatSync(path, {bigint: true});
    rows.push([path, s.ino, s.mode, s.size, s.mtimeNs, s.ctimeNs]);
    if (s.isDirectory()) for (const name of readdirSync(path).sort()) walk(join(path, name));
  }
  walk(root);
  return rows;
}

function* refresh(root) {
  yield* changes(root);
  const base = join(root, 'links');
  const target = join(base, 'target');
  const alias = join(base, 'alias');
  const moved = join(base, 'moved');
  mkdirSync(base);
  mkdirSync(target);
  writeFileSync(join(target, 'leaf'), '甲', {flag: 'wx'});
  for (const name of [target, join(target, 'leaf')]) utimesSync(name, 1700000000, 1700000000);
  symlinkSync('target', alias);
  yield {step: 'link-directory', path: 'links', link: 'target'};
  yield {step: 'link-child', path: 'links/alias', names: ['leaf']};
  renameSync(target, moved);
  yield {step: 'link-dangling', path: 'links', link: 'target'};
  renameSync(moved, target);
  yield {step: 'link-restored', path: 'links', link: 'target'};
  unlinkSync(alias);
  symlinkSync('target/leaf', alias);
  yield {step: 'link-file', path: 'links', link: 'target/leaf'};
  unlinkSync(alias);
  yield {step: 'link-removed', path: 'links', names: ['target']};
}

function linkedDirectory(root, check, version) {
  const base = join(root, check.path);
  assert.equal(readlinkSync(join(base, 'alias')), check.link);
  const dangling = check.step === 'link-dangling';
  assert.deepEqual(readdirSync(base).sort(), ['alias', dangling ? 'moved' : 'target']);
  const entries = [];
  for (const name of readdirSync(base).sort()) {
    const path = join(check.path, name);
    const file = join(root, path);
    const source = lstatSync(file);
    assert.equal(source.isSymbolicLink(), name === 'alias');
    if (dangling && name === 'alias') {
      assert.throws(() => statSync(file), {code: 'ENOENT'});
      continue;
    }
    const target = statSync(file);
    assert.equal(target.mtimeMs, 1700000000000);
    const kind = (version === '0.18.2' ? source : target).isDirectory() ? 'directory' : 'file';
    entries.push({name, path, kind, size: target.size, modifiedAt: target.mtime.toISOString()});
  }
  return {path: check.path, entries};
}

function prepare(root, check, spec, version) {
  assert.equal(check.step, spec.label);
  assert.equal(check.path, spec.path);
  // Explicit ties, including children created in later steps. Never touch the
  // dangling link. Times are exact fixture values, not normalization targets.
  for (const name of check.names ?? []) {
    const file = join(root, check.path, name);
    const stat = lstatSync(file);
    if (stat.isSymbolicLink()) continue;
    const t = name === 'z-newest.txt' ? 1700000010 : 1700000000;
    if (stat.mtimeMs !== t * 1000) utimesSync(file, t, t);
  }
  const expected = check.link ? linkedDirectory(root, check, version) : diskView(root, check);
  if (spec.kinds) assert.deepEqual(expected.entries.map(e => e.kind), spec.kinds);
  assert.deepEqual(expected?.entries.map(e => e.name) ?? null, spec.names);
  return expected;
}

export function folderJourney(work, version) {
  const cwd = join(work, '文件 树');
  const steps = refresh(cwd);
  return {
    done() { assert.equal(steps.next().done, true); },
    step(c, trace, wire) {
      const check = steps.next().value;
      const expected = prepare(cwd, check, c.folder, version);
      const before = stamp(cwd);
      const requestId = 'rp13b-' + c.scenario;
      const path = check.path;
      const payload = () => trace.find(t => t.direction === 'out' &&
        t.message.type === 'file_explorer_response' && t.message.payload?.requestId === requestId)?.message.payload;
      return {
        async run(client) {
          if (expected === null) {
            await assert.rejects(client.listDirectory(cwd, path, requestId), error =>
              error.name === 'Error' && error.message.startsWith('ENOENT:') &&
              error.message.includes(join(cwd, path)) && error.message === payload()?.error);
          } else {
            const actual = await client.listDirectory(cwd, path, requestId);
            assert.deepEqual(actual, expected);
          }
          assert.deepEqual(payload(), {requestId, cwd, path, mode: 'list', file: null,
            directory: expected, error: expected === null ? payload().error : null});
          assert.deepEqual(trace[0].message, {type: 'file_explorer_request', cwd, path, mode: 'list', requestId});
        },
        evidence() {
          const p = payload();
          const entries = p?.directory?.entries;
          const names = c.folder.names ?? [];
          const listed = Array.isArray(entries);
          const result = !p ? (trace.some(t => t.message.type === 'rpc_error') ? 'rpc-error' : 'no-reply') :
            listed && p.error === null ? 'listed' :
            p.directory === null && p.error?.startsWith('ENOENT:') ? 'enoent' : 'other';
          const replies = trace.filter(t => t.direction === 'out').map(t => t.message);
          const summary = {result, aligned: isDeepStrictEqual(wire, replies),
            order: listed ? entries.map(e => names.indexOf(e.name)) : null,
            exact: isDeepStrictEqual(p?.directory, expected), unchanged: isDeepStrictEqual(stamp(cwd), before)};
          if (c.folder.kinds) summary.kinds = listed ? entries.map(e =>
            ['directory', 'file'].includes(e.kind) ? e.kind : 'other') : null;
          return {summary, disk: {path, entries: expected?.entries ?? null}};
        },
      };
    },
  };
}
