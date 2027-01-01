import test from 'node:test';
import assert from 'node:assert/strict';
import {providerTime} from './timestamp.mjs';

const iso = '2026-12-26T01:02:03';
test('normalize only the raw and result provider timestamps', () => {
  for (const suffix of ['Z', '.1Z', '.123Z', '.123456789Z']) {
    const stamp = iso + suffix;
    const payload = {fetchedAt:stamp, nested:{fetchedAt:stamp}};
    const dirty = {trace:[{side:'in',data:payload}, {side:'raw',data:{payload}},
      {side:'sdk',data:{payload:{fetchedAt:iso+'.999Z'}}}],result:{...payload}};
    const clean = structuredClone(dirty);
    providerTime(clean);
    assert.equal(clean.trace[1].data.payload.fetchedAt, '$time');
    assert.equal(clean.result.fetchedAt, '$time');
    assert.deepEqual(clean.trace[0],dirty.trace[0]);
    assert.deepEqual(clean.trace[2],dirty.trace[2]);
    assert.deepEqual(clean.result.nested, dirty.result.nested);
  }
});

test('preserve invalid or non-UTC provider timestamps', () => {
  for (const stamp of [null, 0, false, iso+'.1234567890Z', iso+'+00:00',
    '2026-02-30T01:02:03.001Z', '2026-12-26T24:00:00Z']) {
    const data = {trace:[{side:'raw',data:{payload:{fetchedAt:stamp}}}],result:{}};
    const before = structuredClone(data);
    providerTime(data);
    assert.deepEqual(data,before);
  }
});
