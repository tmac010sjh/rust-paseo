#!/usr/bin/env node
// PRD: docs/prd/bug-20261216-b85087-logs-tail.md.
// Offline, read-only v0.21.0 oracle; only the committed sanitized fixture is read.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { dirname, resolve } from 'node:path';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const baseline = process.env.PASEO_ORACLE_ROOT ??
  '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
assert.equal(JSON.parse(await readFile(resolve(baseline, 'server/package.json'), 'utf8')).version, '0.21.0');
const { TimelineProjection } = await import(pathToFileURL(resolve(baseline,
  'server/dist/server/server/agent/timeline-projection.js')).href);
const fixtureRoot = resolve(root, 'crates/paseo-cli/tests/fixtures');
const rows = (await readFile(resolve(fixtureRoot, 'logs_tail_interleaved.jsonl'), 'utf8'))
  .trim().split('\n').map(JSON.parse);
const expected = JSON.parse(await readFile(resolve(fixtureRoot, 'logs_tail_oracle.json'), 'utf8'));
const view = new TimelineProjection();
rows.forEach(row => view.append(row));
assert.deepEqual(view.rows.map(({seqStart, seqEnd, sourceSeqRanges}) =>
  ({seqStart, seqEnd, sourceSeqRanges})), expected.projected);
assert.deepEqual(JSON.parse(JSON.stringify(view.rows.map(row => row.item))), expected.items);
const bounds = {minSeq: 1, maxSeq: rows.length, nextSeq: rows.length + 1};
const tail = view.selectPage({direction: 'tail', limit: 18, bounds});
assert.deepEqual({start: tail.startSeq, end: tail.endSeq, anchors: tail.entries.map(r => r.seqStart)}, expected.tail18);
// Small before pages must recover every display anchor exactly once, including
// merges whose seqEnd crosses the cursor. No source-coverage truncation is allowed.
let pages = 0;
for (const limit of [1, 2, 17, 18, 19, 28, 200]) {
  let page = view.selectPage({direction: 'tail', limit, bounds});
  const chunks = [];
  for (;;) {
    chunks.unshift(page.entries);
    pages++;
    if (!page.hasOlder) break;
    page = view.selectPage({direction: 'before', cursorSeq: page.startSeq, limit, bounds});
    assert.ok(page.entries.length <= limit);
  }
  assert.deepEqual(chunks.flat().map(r => r.seqStart), expected.projected.map(r => r.seqStart));
}
console.log(JSON.stringify({baseline: expected.baseline, sourceRows: rows.length,
  projectedRows: view.rows.length, tail18Returned: tail.entries.length,
  tail18Start: tail.startSeq, tail18End: tail.endSeq, pages, result: 'pass'}, null, 2));
