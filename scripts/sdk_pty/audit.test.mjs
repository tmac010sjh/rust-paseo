import assert from 'node:assert/strict';
import test from 'node:test';
import { lanes, seq, Stream, summarize, unsupportedRequest } from './audit.mjs';

const identity = lane => ({ terminalId: `term_${lane}`, subscriptionId: `sub_${lane}` });
const lines = (lane, from, to) => Array.from({ length: to - from + 1 }, (_, i) =>
  `@${lane}:term_${lane}:${seq(lane, from + i)}!\r\n`).join('');
function stream(role = 'default', lane = 'L') {
  const s = new Stream(role, lane, identity(lane).terminalId);
  s.snapshot({ ...identity(lane), slot: lanes.indexOf(lane), error: null });
  return s;
}
function replay(s, type, text = '') {
  s.receive({ ...identity(s.lane), type: 'replay', replay: { type, data: Buffer.from(text) } });
}
function output(s, text) {
  s.receive({ ...identity(s.lane), type: 'output', data: Buffer.from(text) });
}
function restored(split = 6, lane = 'L') {
  const s = stream('default', lane);
  s.through = 9;
  replay(s, 'begin');
  const data = '\x1bc\x1b[0m' + lines(lane, 1, split) + '\x1b[?25h\x1b>';
  for (const c of data) replay(s, 'data', c);
  replay(s, 'end');
  const tail = lines(lane, split + 1, 9);
  output(s, tail.slice(0, 3));
  output(s, tail.slice(3));
  return s;
}

test('ACK is not the replay boundary: both racing markers may fall on either side', () => {
  for (const split of [5, 6, 7]) assert.deepEqual(restored(split).row().issues, []);
  for (const split of [4, 8]) assert.deepEqual(restored(split).row().issues, ['boundary']);
});

test('detect wrong terminal, subscription, lane and input sequence even at the same slot', () => {
  for (const line of ['@L:term_R:109!', '@R:term_L:109!', '@L:term_L:209!']) {
    const s = restored();
    output(s, line);
    assert.equal(summarize([s]).verdict, 'cross_stream');
  }
  const s = restored();
  s.receive({ ...identity('L'), subscriptionId: 'stale', type: 'output', data: Buffer.from('') });
  assert.ok(s.row().issues.includes('cross_stream'));
});

test('one duplicate cannot hide a loss, and ordering matters across frames', () => {
  const s = restored();
  s.output = lines('L', 6, 7) + lines('L', 9, 9);
  assert.deepEqual(s.row().duplicates, [106]);
  assert.deepEqual(s.row().missing, [108]);
  assert.deepEqual(s.row().issues, ['loss', 'duplicate']);
  s.output = lines('L', 8, 9) + lines('L', 7, 7);
  assert.deepEqual(s.row().issues, ['out_of_order']);
});

test('a PTY stalled before write is not evidence of transport loss', () => {
  const s = stream('initial');
  s.through = 2;
  const report = summarize([s], 'timeout', { L: new Set([101]) });
  assert.equal(report.verdict, 'timeout');
  assert.deepEqual(report.rows[0].missing, [101]);
  assert.deepEqual(report.rows[0].unconfirmed, [102]);
});

test('live omits history only, with no replay envelopes or delayed historical output', () => {
  const s = stream('live');
  s.through = 14;
  output(s, lines('L', 14, 14));
  assert.deepEqual(s.row().missing, [113]);
  assert.equal(s.row().expectedOmissions.length, 12);
  output(s, lines('L', 10, 10));
  assert.ok(s.row().issues.includes('unexpected_history'));
  replay(s, 'begin');
  assert.ok(s.row().issues.includes('boundary'));
});

test('reordered or absent replay framing is invalid even with all the data', () => {
  const s = stream();
  s.through = 9;
  replay(s, 'begin');
  replay(s, 'data', lines('L', 1, 5));
  output(s, lines('L', 6, 9));
  replay(s, 'end');
  assert.deepEqual(s.row().issues, ['boundary']);
  replay(s, 'begin');
  assert.deepEqual(s.row().issues, ['boundary']);
});

test('unsupported requires the exact typed RPC rejection, not a timeout or unrelated error', () => {
  class Rejection extends Error {}
  const check = err => unsupportedRequest(err, Rejection, 'subscribe_terminal_request', 'default-R');
  const fields = { code: 'UNSUPPORTED_REQUEST', requestType: 'subscribe_terminal_request', requestId: 'default-R' };
  assert.equal(check(fields), false);
  assert.equal(check(Object.assign(new Rejection(), fields)), true);
  for (const field of Object.keys(fields)) {
    assert.equal(check(Object.assign(new Rejection(), fields, { [field]: 'other' })), false);
  }
});

test('an observation failure is not a normal exit; wrong lane exit fails', () => {
  const s = stream('live');
  s.expectExit = true;
  s.update({ type: 'terminal_stream_exit', payload: { ...identity('L'), error: 'failed' } });
  assert.equal(s.exits, 0);
  assert.ok(s.row().issues.includes('observation_error'));
  s.update({ type: 'terminal_stream_exit', payload: identity('R') });
  assert.ok(s.row().issues.includes('cross_stream'));
});

test('compatibility requires the complete two-lane matrix, nonempty samples and both exits', () => {
  for (const failure of [null, 'timeout', 'unsupported', 'fixture']) {
    const result = summarize([], failure);
    assert.equal(result.validSamples, 0);
    assert.equal(result.compatible, false);
    assert.equal(result.verdict, failure ?? 'deviation');
  }
  const [left, right] = lanes.map(lane => {
    const always = stream('continuous', lane), initial = stream('initial', lane), live = stream('live', lane);
    initial.through = 2;
    output(initial, lines(lane, 1, 2));
    for (const s of [always, live]) {
      s.through = lane === 'L' ? 15 : 17;
      output(s, lines(lane, s === always ? 1 : 13, s.through));
      s.expectExit = true;
      s.update({ type: 'terminal_stream_exit', payload: identity(lane) });
    }
    return [always, initial, restored(5, lane), live];
  });
  const streams = [left[0], right[0], left[1], right[1], right[2], left[2], right[3], left[3]];
  assert.equal(summarize(streams).compatible, true);
  assert.equal(summarize([...streams.slice(0, 6), left[3], right[3]]).compatible, false);
  assert.equal(summarize(streams).validSamples, 4);
  assert.equal(summarize(streams.slice(1)).compatible, false);
  assert.equal(summarize(streams, 'timeout').compatible, false);
  output(streams.at(-1), lines('R', 17, 17));
  assert.equal(summarize(streams).compatible, false);
});
