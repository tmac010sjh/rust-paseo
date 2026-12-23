// All comparisons are local to one socket generation and one terminal. In
// particular, a default restore repeating a line seen on the old socket is OK.
export const lanes = ['L', 'R'];
export const seq = (lane, n) => (lane === 'L' ? 100 : 200) + n;
const range = (lane, from, to) => Array.from({ length: to - from + 1 }, (_, i) => seq(lane, from + i));
// Order is the order of completed subscriptions, not output interleaving.
const plan = [
  ['continuous', 'L', 15, true], ['continuous', 'R', 17, true],
  ['initial', 'L', 2, false], ['initial', 'R', 2, false],
  ['default', 'R', 9, false], ['default', 'L', 9, false],
  ['live', 'R', 17, true], ['live', 'L', 15, true],
];

export function unsupportedRequest(error, DaemonRpcError, requestType, requestId) {
  return error instanceof DaemonRpcError && error.code === 'UNSUPPORTED_REQUEST' &&
    error.requestType === requestType && error.requestId === requestId;
}

export class Stream {
  constructor(role, lane, terminalId) {
    this.role = role;
    this.lane = lane;
    this.terminalId = terminalId;
    this.through = { continuous: 0, initial: 0, default: 5, live: 12 }[role];
    this.issues = new Set();
    this.replay = '';
    this.output = '';
    this.state = 'none';
    this.expectExit = false;
    this.exits = 0;
  }

  snapshot(ack) {
    if (this.subscriptionId || ack.error !== null || !ack.subscriptionId ||
        !Number.isInteger(ack.slot) || ack.slot < 0 || ack.slot > 255) this.issues.add('invalid_ack');
    if (ack.terminalId !== this.terminalId) this.issues.add('cross_stream');
    this.subscriptionId = ack.subscriptionId;
    this.slot = ack.slot;
  }

  identity(event) {
    if (event.terminalId !== this.terminalId || !this.subscriptionId ||
        event.subscriptionId !== this.subscriptionId) this.issues.add('cross_stream');
  }

  update(message) {
    if (message.type !== 'terminal_stream_exit') return this.issues.add('unexpected_update');
    this.identity(message.payload);
    if (message.payload.error !== undefined) return this.issues.add('observation_error');
    this.exits++;
    if (!this.expectExit || this.exits !== 1) this.issues.add('unexpected_exit');
  }

  // SDK catches exceptions from receive(). Record violations here; fail outside
  // the callback. Keep chunks until a barrier, since markers may span frames.
  receive(event) {
    this.identity(event);
    if (this.exits) this.issues.add('after_exit');
    const full = this.role === 'default';
    if (event.type === 'output') {
      if (full && this.state !== 'ended') this.issues.add('boundary');
      this.append('output', event.data);
      return;
    }
    if (!full || event.type !== 'replay') this.issues.add('boundary');
    const replay = event.replay;
    switch (replay?.type) {
      case 'begin':
        if (this.state !== 'none') this.issues.add('boundary');
        this.state = 'open';
        break;
      case 'data':
        if (this.state !== 'open') this.issues.add('boundary');
        this.append('replay', replay.data);
        break;
      case 'end':
        if (this.state !== 'open') this.issues.add('boundary');
        this.state = 'ended';
        break;
      default: this.issues.add('boundary');
    }
  }

  append(field, data) {
    if (!(data instanceof Uint8Array) || this[field].length + data.length > 65536) {
      return this.issues.add('invalid_bytes');
    }
    this[field] += Buffer.from(data).toString('latin1');
  }

  row(emitted) {
    const { role, lane, through, exits, slot } = this;
    const issues = new Set(this.issues);
    if (!this.subscriptionId) issues.add('invalid_ack');
    if (this.expectExit && !exits) issues.add('missing_exit');
    const decode = text => {
      const found = [];
      const rest = text.replace(/@([LR]):([\w-]+):(\d{3})!/g, (_, side, id, n) => {
        if (side !== lane || id !== this.terminalId || n[0] !== (lane === 'L' ? '1' : '2')) {
          issues.add('cross_stream');
        } else found.push(Number(n));
        return '';
      });
      if (rest.trim()) issues.add('unexpected_bytes');
      return found;
    };
    // The fixture uses plain short ASCII lines only. Ignore ANSI repaint and
    // cursor controls in the snapshot, never in live output.
    const replay = decode(this.replay.replace(/\x1b(?:\[[0-?]*[ -/]*[@-~]|[78cH=>])/g, ''));
    const output = decode(this.output);
    if (role === 'default' && (this.state !== 'ended' || replay.length < 5 ||
        replay.some(n => n > seq(lane, 7)) || output.some(n => n <= seq(lane, 5)))) {
      issues.add('boundary');
    }
    const actual = [...replay, ...output];
    const expected = range(lane, role === 'live' ? 13 : 1, through);
    const history = role === 'live' ? range(lane, 1, 12) : [];
    const expectedOmissions = history.filter(n => !actual.includes(n));
    const unconfirmed = emitted ? expected.filter(n => !emitted.has(n)) : [];
    const missing = expected.filter(n => !actual.includes(n) && !unconfirmed.includes(n));
    const duplicates = actual.filter((n, i) => actual.indexOf(n) !== i);
    if (history.length !== expectedOmissions.length) issues.add('unexpected_history');
    if (unconfirmed.length) issues.add('unconfirmed');
    if (missing.length) issues.add('loss');
    if (duplicates.length) issues.add('duplicate');
    if (actual.some((n, i) => n < actual[i - 1])) issues.add('out_of_order');
    if (actual.some(n => !expected.includes(n) && !history.includes(n))) issues.add('unexpected_sequence');
    return { role, lane, slot, replay, output, expectedOmissions, exits, missing, unconfirmed, duplicates, issues: [...issues] };
  }
}

export function summarize(streams, failure = null, emitted = {}) {
  const rows = streams.map(s => s.row(emitted[s.lane]));
  const issues = new Set(rows.flatMap(r => r.issues));
  const finished = plan.map(([role, lane, last, exits], index) => {
    const stream = streams[index];
    return stream?.role === role && stream.lane === lane && stream.through === last && stream.expectExit === exits;
  });
  const complete = streams.length === plan.length && finished.every(Boolean);
  const validSamples = rows.filter((r, i) => (r.role === 'default' || r.role === 'live') &&
    finished[i] && !r.issues.length && r.output.length).length;
  const compatible = complete && !failure && !issues.size && validSamples === 4;
  return { verification_complete: complete && !failure, compatible, validSamples,
    verdict: compatible ? 'compatible' : issues.has('cross_stream') ? 'cross_stream' : failure ?? 'deviation',
    failure, issues: [...issues], rows };
}
