// RP-9N: SDK + relay worker. IPC carries only loopback addresses, fixed phase
// labels and counts. The temporary daemon owns its credential and identity.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { Inbox, MockRelay, WebSocket, closed, deadline, quiet } from '../relay_bridge_harness.mjs';

const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client';
const { version } = JSON.parse(readFileSync(join(latest, 'package.json')));
assert.equal(version, '0.21.0');
const { DaemonClient } = await import(`${latest}/dist/daemon-client.js`);
const relay = new MockRelay();
const clients = [];
const phase = name => process.send({ phase: name });
const projection = 'projected';
const direction = 'after';

function reader(name, url, publicKey) {
  const modes = [];
  const client = new DaemonClient({
    url, clientId: `pages-${name}`, clientType: 'cli', logger: quiet,
    localCredential: () => relay.token, connectTimeoutMs: 5000, livenessHeartbeat: false,
    // Wait for the daemon's control pong before explicitly reconnecting the
    // same SDK objects; a timer could race the mock's empty route table.
    reconnect: { enabled: false },
    webSocketFactory: target => {
      assert.equal(target, url);
      return new WebSocket(target);
    },
    ...(publicKey && { e2ee: { enabled: true, daemonPublicKeyB64: publicKey,
      minimumMode: 'protected', onSecurityMode: mode => modes.push(mode) } }),
  });
  const losses = new Inbox();
  client.subscribeConnectionStatus(({ status }) => {
    if (status === 'disconnected') losses.push(status);
  });
  clients.push(client);
  return { client, modes, losses, protectedRoute: Boolean(publicKey) };
}

async function connect({ client, modes, protectedRoute }) {
  await deadline(client.connect(), 'connect');
  assert.equal(client.getLastServerInfoMessage().serverId, 'loopback-oracle');
  assert.deepEqual(modes.splice(0), protectedRoute ? ['protected'] : []);
}

async function seed(direct, lane) {
  const { id, turns, name } = lane;
  phase(`${name}.create`);
  const agent = await deadline(direct.createAgent({ agentId: id, provider: 'pi', cwd: process.cwd() }), 'create');
  assert.equal(agent.id, id);
  const expected = [];
  for (const turn of turns) {
    phase(`${name}.prompt`);
    const prompt = `turn ${turn}`;
    const messageId = `prompt-${turn}`;
    await deadline(direct.sendAgentMessage(id, prompt, { messageId }), 'send');
    await deadline((async () => {
      for (;;) {
        const { agent } = await direct.fetchAgent(id);
        assert.equal(agent.id, id);
        if (agent.status === 'idle') return;
        assert.equal(agent.status, 'running');
        await sleep(20);
      }
    })(), 'settle');
    expected.push(['user_message', messageId, prompt]);
    for (let part = 1; part <= 8; ++part) {
      expected.push(['assistant_message', `offline-${turn}-${part}`,
        part === 6 || part === 7 ? '重复回复' : `reply ${turn}.${part}`]);
    }
  }
  phase(`${name}.direct`);
  const page = await deadline(direct.fetchAgentTimeline(id, { projection, direction, limit: 0 }), 'direct');
  assert.equal(page.agentId, id);
  assert.ok(page.epoch && !page.hasNewer && !page.hasOlder);
  assert.deepEqual(page.entries.map(({ item }) => [item.type, item.messageId, item.text]), expected);
  let previous = 0;
  for (const { seqStart, seqEnd } of page.entries) {
    assert.ok(Number.isSafeInteger(seqStart) && seqStart > previous);
    assert.ok(Number.isSafeInteger(seqEnd) && seqEnd >= seqStart);
    previous = seqEnd;
  }
  lane.baseline = page;
}

async function readPage(lane, round) {
  const { id, client, baseline, cursor, limit, received } = lane;
  // Intentionally collide request IDs across clients. A reply on the wrong
  // connection must not be hidden by the SDK's requestId selector.
  const requestId = `page-${round}`;
  const page = await deadline(client.fetchAgentTimeline(id, {
    projection, direction, limit, cursor, requestId,
  }), 'page');
  assert.equal(page.requestId, requestId);
  assert.equal(page.agentId, id);
  assert.equal(page.epoch, baseline.epoch);
  assert.equal(page.projection, projection);
  assert.equal(page.direction, direction);
  for (const key of ['reset', 'gap', 'staleCursor']) assert.equal(page[key], false);
  const start = received.length;
  const expected = baseline.entries.slice(start, start + limit);
  assert.equal(page.entries.length, expected.length);
  for (const [index, entry] of page.entries.entries()) {
    assert.deepEqual(entry, expected[index], `${lane.name}.item.${start + index}`);
  }
  assert.equal(page.hasOlder, start > 0);
  assert.equal(page.hasNewer, start + expected.length < baseline.entries.length);
  if (!expected.length) {
    assert.equal(page.startCursor, null);
    assert.equal(page.endCursor, null);
    lane.eof = true;
    return;
  }
  const first = page.entries[0];
  const last = page.entries.at(-1);
  assert.deepEqual(page.startCursor, { epoch: page.epoch, seq: first.seqStart });
  assert.deepEqual(page.endCursor, { epoch: page.epoch, seq: last.seqEnd });
  assert.ok(first.seqStart > (cursor?.seq ?? 0));
  if (received.at(-1)?.item.text === first.item.text) {
    assert.notEqual(received.at(-1).item.messageId, first.item.messageId);
    lane.split++;
  }
  received.push(...page.entries);
  lane.sizes.push(page.entries.length);
  lane.cursor = page.endCursor;
}

async function reconnect(lanes) {
  const generation = relay.generations;
  assert.equal(relay.routes.size, lanes.length);
  const routes = [...relay.routes.values()];
  // Relay-side close and SDK-side disconnect are separate events. Wait for
  // both instead of assuming that a control pong orders client callbacks.
  await Promise.all([relay.reconnect(), ...routes.map(route => closed(route.daemon)),
    ...lanes.map(lane => lane.losses.take())]);
  assert.equal(relay.generations, generation + 1);
  assert.equal(relay.routes.size, 0);
  for (const { client } of lanes) assert.equal(client.getConnectionState().status, 'disconnected');
  await Promise.all(lanes.map(connect));
  assert.equal(relay.routes.size, lanes.length);
  for (const old of routes) assert.ok(!relay.routes.has(old.id));
}

async function run(listen) {
  phase('control');
  await relay.controls.take();
  await relay.pong();
  const home = process.env.PASEO_HOME;
  relay.token = readFileSync(join(home, 'local-credential'), 'utf8').trim();
  const { publicKeyB64 } = JSON.parse(readFileSync(join(home, 'daemon-keypair.json')));
  assert.ok(relay.token && publicKeyB64);
  phase('direct.connect');
  const direct = reader('direct', `ws://${listen}/ws`);
  await connect(direct);
  // Splits 7|8 on A and 16|17 on B both fall between replies 6 and 7.
  const lanes = [
    { name: 'A', turns: [11, 12], limit: 7 },
    { name: 'B', turns: [21, 22, 23], limit: 8 },
  ].map(spec => ({ ...spec, id: randomUUID(), received: [], sizes: [], responses: [], split: 0 }));
  for (const lane of lanes) {
    await seed(direct.client, lane);
    Object.assign(lane, reader(lane.name, relay.url(), publicKeyB64));
    lane.client.subscribeRawMessages(message => {
      if (message.type === 'fetch_agent_timeline_response') {
        lane.responses.push([message.payload.agentId, message.payload.requestId]);
      }
    });
  }
  phase('protected.connect');
  assert.equal(relay.generations, 1);
  await Promise.all(lanes.map(connect));
  const rounds = Math.max(...lanes.map(l => Math.ceil(l.baseline.entries.length / l.limit)));
  for (let round = 1; round <= rounds + 1; ++round) {
    if (round > 1 && round <= rounds) {
      phase(`reconnect.${round - 1}`);
      await reconnect(lanes);
    }
    phase(`page.${round}`);
    await Promise.all(lanes.filter(l => !l.eof).map(async lane => {
      try { await readPage(lane, round); }
      catch (error) {
        phase(`${lane.name}.page.${round}`);
        throw error;
      }
    }));
  }
  phase('reconcile');
  for (const lane of lanes) {
    assert.ok(lane.eof && lane.sizes.at(-1) < lane.limit && lane.split > 0);
    assert.deepEqual(lane.received, lane.baseline.entries);
    assert.deepEqual(lane.responses, Array.from({ length: lane.sizes.length + 1 },
      (_, i) => [lane.id, `page-${i + 1}`]));
  }
  assert.equal(direct.client.getConnectionState().status, 'connected');
  return { sdk: version, reconnects: relay.generations - 1,
    lanes: lanes.map(l => ({ name: l.name, items: l.received.length, pages: l.sizes,
      duplicateSplits: l.split, emptyAfterEnd: l.eof })) };
}

try {
  await relay.start();
  const ready = once(process, 'message');
  process.send({ relayPort: relay.wss.address().port });
  const [{ listen }] = await deadline(ready, 'daemon');
  const summary = await run(listen);
  phase('close');
  await deadline(Promise.all(clients.map(client => client.close())), 'close');
  await relay.stop();
  process.send({ summary });
} catch (error) {
  // Only report a fixture index or a source line, never the error itself.
  const item = /^[AB]\.item\.\d+$/.test(error.message) ? error.message : undefined;
  const line = error.stack?.match(/pages\.mjs:(\d+):\d+/)?.[1];
  process.send({ at: item ?? (line && `pages:${line}`) });
  process.exitCode = 1;
  await Promise.allSettled(clients.map(client => client.close()));
  if (relay.wss) await relay.stop();
}
