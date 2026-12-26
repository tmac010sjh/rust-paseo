// Shared request IDs must be scoped to the socket, including after a rejoin.
import assert from 'node:assert/strict';
import {setImmediate} from 'node:timers/promises';

export async function connectionJourney(cases, create, runCase, jsonHash) {
  const live = new Map();
  const results = [];
  let stray = false;

  async function connect(channel) {
    const peer = {active: null, ready: false};
    function record(direction, message) {
      if (!peer.ready) return;
      if (!peer.active) { stray = true; return; }
      const {shared, trace} = peer.active;
      if (direction === 'in') shared.sent.push(channel);
      trace.push({direction, message: structuredClone(message)});
    }
    function receive(data) {
      if (!peer.ready) return;
      let message;
      try {
        const envelope = JSON.parse(typeof data === 'string' ? data : Buffer.from(data).toString('utf8'));
        if (envelope.type !== 'session') return;
        message = envelope.message;
      } catch { message = null; }
      if (!peer.active) { stray = true; return; }
      const {shared, wire} = peer.active;
      shared.first_reply_after ??= shared.sent.length;
      wire.push(message);
    }
    peer.client = create(channel === 'A1' ? 'rp13b-sdk-a' : 'rp13b-sdk-b', record, receive);
    live.set(channel, peer);
    await peer.client.connect();
    peer.client.subscribeRawMessages(message => record('out', message));
    peer.ready = true;
  }

  async function disconnect(channel) {
    const {client} = live.get(channel);
    assert.ok(client.isConnected);
    await client.close();
    assert.ok(!client.isConnected);
    live.delete(channel);
  }

  try {
    await connect('A1');
    await connect('B1');
    for (let i = 0; i < cases.length;) {
      const {batch, participants} = cases[i].connection;
      const group = cases.slice(i, i + participants.length);
      i += group.length;
      if (batch === 'survivor') await disconnect('B1');
      if (batch === 'rejoin') await connect('B2');
      const open = [...live.keys()].filter(key => live.get(key).client.isConnected);
      assert.deepEqual(open, participants);
      const shared = {open, sent: [], first_reply_after: null, settled: false};
      const peers = group.map(c => live.get(c.connection.channel));
      for (const peer of peers) peer.active = {shared, trace: [], wire: []};
      const rows = await Promise.all(group.map((c, j) => {
        const {client, active} = peers[j];
        return runCase(client, c, active.trace, active.wire, null, null);
      }));
      // Let pending callbacks run before retiring this batch. Compare with
      // each completed operation so a second delivery cannot vanish silently.
      await setImmediate();
      shared.settled = !stray && peers.every(({client, active}, j) => {
        const obs = rows[j].observation;
        return client.isConnected && active.trace.length === obs.sequence.length &&
          active.wire.length === obs.listing.wire.length;
      });
      for (const peer of peers) peer.active = null;
      const overlapping = shared.first_reply_after === group.length &&
        shared.sent.length === group.length && participants.every((k, j) => shared.sent[j] === k);
      const traces = rows.map(r => [r.case_id, r.observation.trace_sha256]);
      const batch_sha256 = jsonHash([batch, shared, traces]);
      for (const [j, row] of rows.entries()) {
        const obs = row.observation;
        obs.connection = {...shared, batch, channel: group[j].connection.channel, batch_sha256};
        if (!overlapping || !shared.settled) obs.correlated = obs.assertion_ok = obs.success = false;
        results.push(row);
      }
    }
    await disconnect('B2');
    await disconnect('A1');
    assert.ok(!stray);
    return results;
  } finally {
    await Promise.all([...live.values()].map(peer => peer.client.close()));
  }
}
