#!/usr/bin/env node
/** Offline timeline differential test; no CLI process or daemon is contacted.
 * Build: CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3c-rust-cli cargo build -p paseo-cli --example cli_contract
 * Run: node scripts/cli_timeline_oracle.mjs --rust-driver /dev/shm/rust-paseo-wt-rp-3c-rust-cli/debug/examples/cli_contract
 */
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';
import vm from 'node:vm';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
assert.equal(process.argv[2], '--rust-driver');
assert.equal(process.argv.length, 4, 'Pass only a built offline Rust driver path');
const baseline = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';
assert.equal(JSON.parse(await readFile(path.join(baseline, 'package.json'), 'utf8')).version, '0.18.2');
const source = await readFile(path.join(baseline, 'dist/chunks/chunk-JQ45ALSL.js'), 'utf8');
// Drop every import so the VM has no filesystem, network or provider capabilities.
const body = source.slice(source.indexOf('\n') + 1)
  .replace(/import[^;]*?from"[^"]*";/g, '')
  .replace(/import"[^"]*";/g, '')
  .replace(/export\{[^}]*\};/g, '');
const corpus = JSON.parse(await readFile(path.join(root, 'crates/paseo-cli/tests/fixtures/contracts.json'), 'utf8'));
function page(start, end, hasOlder) {
  return {
    epoch: 'epoch-fixture', hasOlder, startCursor: { epoch: 'epoch-fixture', seq: start },
    entries: Array.from({ length: end - start + 1 }, (_, i) => ({
      seqStart: start + i, timestamp: '2026-12-08T00:00:00Z',
      item: { type: 'assistant_message', text: String(start + i) },
    })),
  };
}
corpus.historyCases = [
  { tail: 0, pages: [] },
  { pages: [page(5, 7, true), page(3, 4, true), page(1, 2, false)] },
  { tail: 205, pages: [page(6, 205, true), page(1, 5, true)] },
  { tail: 5, pages: [{ messageTooLarge: true }, page(4, 5, true), page(2, 3, true), page(1, 1, true)] },
  { sinceMs: Date.parse('2026-12-08T00:00:00Z'), pages: [page(3, 4, true), { ...page(1, 2, false), entries: page(1, 2, false).entries.map(e => ({ ...e, timestamp: '2026-12-07T00:00:00Z' })) }] },
];
const histories = [];
for (const test of corpus.historyCases) {
  let index = 0;
  const requests = [];
  const client = { async fetchAgentTimeline(agentId, request) {
    requests.push({ ...request, cursor: request.cursor ?? null });
    const value = test.pages[index++];
    assert.ok(value, 'Oracle requested an unexpected page');
    if (value.messageTooLarge) throw new Error('Logical message too large');
    return value;
  } };
  const items = await vm.runInNewContext(`${body}\n;O(client, 'agent-fixture', test.sinceMs, test.tail)`, { client, test, Error }, { timeout: 2000 });
  assert.equal(index, test.pages.length);
  histories.push({ requests, items });
}
const logs = [];
for (const filter of [undefined, 'text', 'tools', 'errors', 'permissions', 'MESSAGE']) {
  for (const tail of [undefined, 0, 1, 3, 100]) {
    const input = { filter, tail, items: corpus.timeline };
    const result = vm.runInNewContext(`${body}\n;(() => {
      const snapshot = JSON.parse(_('agent-fixture', input.items.filter(item => g(item, input.filter)), input.tail));
      let follow = ''; const writer = D(input.filter, line => { follow += line; });
      input.items.forEach(item => writer.push(item)); writer.end();
      return { snapshot, follow };
    })()`, { input }, { timeout: 2000 });
    logs.push(result);
  }
}
const result = spawnSync(path.resolve(process.argv[3]), [], {
  input: JSON.stringify(corpus), encoding: 'utf8', timeout: 15000, maxBuffer: 4 * 1024 * 1024,
  env: { PATH: process.env.PATH },
});
assert.equal(result.status, 0, 'Offline Rust driver failed');
const actual = JSON.parse(result.stdout);
// Normalize VM realms and compare NDJSON structurally (object key ordering is immaterial).
const normalizeLogs = entries => entries.map(({ snapshot, follow }) => ({
  snapshot, follow: follow.trim() ? follow.trim().split('\n').map(line => JSON.parse(line)) : [],
}));
assert.deepEqual(actual.histories, JSON.parse(JSON.stringify(histories)), 'Timeline pagination differs from v0.18.2');
assert.deepEqual(normalizeLogs(actual.logs), JSON.parse(JSON.stringify(normalizeLogs(logs))), 'Logs snapshot or follow differs from v0.18.2');
console.log(JSON.stringify({ baseline: '@getpaseo/cli@0.18.2', histories: histories.length, logs: logs.length, result: 'pass', transport: 'offline-in-memory-stubs', sourceSha256: createHash('sha256').update(source).digest('hex') }, null, 2));
