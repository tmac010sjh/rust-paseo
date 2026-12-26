// Use one pinned SDK (current or legacy) against the matching JS server or Rust.
// Never print diagnostics, message bodies, credentials or temporary paths.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFileSync, rmSync, statSync, utimesSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import {repository} from '../../sdk_file/fixture.mjs';
import {observe} from '../../sdk_file/observe.mjs';
import {folderJourney} from './folder-journey.mjs';
import {workspaceStep} from './workspace-title.mjs';
import {workspaceWatch} from './workspace-watch.mjs';
import {scheduleStep} from './schedule.mjs';
import {browserHost} from './browser-host.mjs';
import {signalStep} from './session-signals.mjs';
import {connectionJourney} from './agent-connections.mjs';
import {configJourney, configEvidence, editConfig, stamp} from './config-journey.mjs';

const [base, target, version, spec] = process.argv.slice(2);
const root = process.cwd();
assert.ok(['0.18.2', '0.21.0'].includes(version));
const tree = version === '0.18.2' ? '../catalog/legacy/ws-tree.json' : '../catalog/ws-tree.json';
const registered = new Set(JSON.parse(readFileSync(new URL(tree, import.meta.url)))
  .filter(row => row.layer.startsWith('session.')).map(row => `${row.layer.slice(8)}:${row.type}`));
const home = join(root, '.paseo');
const load = path => import(pathToFileURL(join(base, path)));
const hash = value => createHash('sha256').update(value).digest('hex');
const jsonHash = value => hash(JSON.stringify(value, (_, v) =>
  v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a],[b]) => a < b ? -1 : a > b ? 1 : 0)) : v));

// Send-side observations precede the socket write. Receive-side observations
// are SDK session messages, including reassembled binary file reads. Neither
// is a claim that the on-wire fragmentation or frame encoding is identical.
function instrument(factory, record, receiveSession) {
  return options => {
    const transport = factory(options);
    transport.onMessage(receiveSession);
    const send = transport.send.bind(transport);
    transport.send = data => {
      if (typeof data === 'string') {
        const envelope = JSON.parse(data);
        if (envelope.type === 'session') record('in', envelope.message);
      }
      return send(data);
    };
    return transport;
  };
}

function correlate(c, trace) {
  const requests = trace.filter(t => t.direction === 'in');
  const replies = trace.filter(t => t.direction === 'out' && !c.events?.includes(t.message.type));
  const ids = requests.map(t => t.message.requestId);
  assert.equal(new Set(ids).size, c.exchanges.length);
  assert.equal(requests.length, c.exchanges.length);
  assert.equal(replies.length, requests.length);
  for (const [i, [sent, received]] of c.exchanges.entries()) {
    const id = ids[i];
    assert.ok(typeof id === 'string' && id.length > 0);
    assert.equal(requests[i].message.type, sent);
    const matching = replies.filter(t => t.message.payload?.requestId === id);
    assert.equal(matching.length, 1);
    assert.equal(matching[0].message.type, received);
    if (sent === 'ping') {
      assert.equal(matching[0].message.payload.clientSentAt, requests[i].message.clientSentAt);
    }
    assert.ok(trace.indexOf(requests[i]) < trace.indexOf(matching[0]));
  }
  for (const type of c.events ?? []) assert.ok(trace.some(t => t.message.type === type));
  if (c.watch) {
    const expected = [c.workspace.request.type, ...c.events, c.workspace.response.type];
    assert.deepEqual(trace.map(t => t.message.type), expected);
  }
  if (c.scenario === 'inflight-pair' || c.scenario === 'concurrent-unicode') {
    assert.ok(trace.indexOf(requests[1]) < trace.indexOf(replies[0]));
  }
  if (c.scenario === 'edit-release') {
    const event = trace.find(t => t.message.type === 'fs.file.update');
    assert.ok(trace.indexOf(replies[0]) < trace.indexOf(event) && trace.indexOf(event) < trace.indexOf(requests[1]));
  }
}

// Only generated identities, temporary fixture roots and observed times are
// symbolic. Preserve equality relationships, order, field presence and errors.
function diskTime(file) {
  // Upstream uses BigIntStats (integer milliseconds), not Stats which rounds.
  return statSync(file, {bigint: true}).mtime.toISOString();
}

function revision(repo, path) {
  const {dev, ino, size, mtimeNs} = statSync(join(repo.cwd, path), {bigint: true});
  return `${dev}:${ino}:${size}:${mtimeNs}`;
}

function evidence(trace, revisions, fixedTimes) {
  const generated = new Map();
  function alias(key, value) {
    if (!generated.has(value)) generated.set(value, `$${key}-${generated.size}`);
    return generated.get(value);
  }
  return jsonHash(JSON.parse(JSON.stringify(trace, (key, value) => {
    if (value === null || value === undefined) return value;
    if (key === 'modifiedAt' && fixedTimes) return value;
    if (key === 'revision' && revisions.has(value)) return alias(key, value);
    if (key === 'requestId' && typeof value === 'string' && !value.startsWith('rp13b-')) return alias(key, value);
    if (['sessionId', 'principalId', 'subscriptionId', 'connectedAt', 'modifiedAt'].includes(key) &&
        typeof value === 'string' && value) return alias(key, value);
    if (['serverSentAt', 'serverReceivedAt', 'clientSentAt'].includes(key) && Number.isSafeInteger(value)) return '$clock';
    if (typeof value === 'string') return value.replaceAll(root + '/', '$fixture/');
    return value;
  })));
}

async function concurrent(promises) {
  // A rejected first RPC must not leak its peer into the next operation.
  const settled = await Promise.allSettled(promises);
  for (const result of settled) if (result.status === 'rejected') throw result.reason;
}

async function ping(client, id) {
  const before = Date.now();
  const pong = await client.ping({requestId: id, timeoutMs: 5000});
  assert.equal(pong.requestId, id);
  assert.ok(before <= pong.clientSentAt && pong.clientSentAt <= pong.serverReceivedAt &&
            pong.serverReceivedAt <= pong.serverSentAt && pong.serverSentAt <= Date.now());
}

// These lists use fixed request IDs and empty homes: there are no dynamic
// response fields. Verify the SDK result, observed messages and raw text RPC.
async function listEmpty(client, c, trace, wire) {
  const requestId = c.connection?.request_id ?? 'rp13b-' + c.scenario;
  const [[sent, received]] = c.exchanges;
  const request = {type: sent, requestId, ...c.options};
  const payload = {requestId, ...c.listing};
  const reply = {type: received, payload};
  let operation;
  switch (c.method) {
    case 'fetchAgents': operation = client.fetchAgents({requestId, ...c.options}); break;
    case 'fetchAgentHistory': operation = client.fetchAgentHistory({requestId, ...c.options}); break;
    case 'listProjects': operation = client.listProjects(requestId); break;
    case 'listTerminals': operation = client.listTerminals(undefined, requestId); break;
    case 'scheduleList': operation = client.scheduleList(requestId); break;
    default: throw new Error('unknown list operation');
  }
  if (c.negative) {
    assert.equal(received, 'rpc_error');
    await assert.rejects(operation, {name: 'DaemonRpcError', requestId, requestType: sent,
      code: payload.code, userMessage: payload.error,
      message: payload.error + ' requestType=' + sent + ' code=' + payload.code});
  } else {
    assert.deepEqual(await operation, payload);
  }
  assert.deepEqual(wire, [reply]);
  assert.deepEqual(trace, [{direction: 'in', message: request}, {direction: 'out', message: reply}]);
}

// Report only closed enums, including the two optional fields responsible for
// otherwise opaque digest differences on an empty agent page.
function listFields(messages) {
  return messages.map(m => {
    const p = m?.payload;
    return {
      subscription: p?.subscriptionId === undefined ? 'absent' : p.subscriptionId === null ? 'null' : 'other',
      total: p?.pageInfo?.totalCount === undefined ? 'absent' : p.pageInfo.totalCount === 0 ? 'zero' : 'other',
      error: m?.type !== 'rpc_error' ? 'none' : p?.code === 'invalid_cursor' ? 'invalid_cursor' : 'other',
    };
  });
}

async function exercise(client, scenario, repo, wire) {
  const id = 'rp13b-' + scenario;
  switch (scenario) {
    case 'default-flags': {
      const result = await client.getDaemonConfig(id);
      assert.equal(wire.length, 1);
      assert.equal(wire[0].type, 'get_daemon_config_response');
      for (const response of [wire[0].payload, result]) {
        assert.equal(response.requestId, id);
        assert.equal(response.config?.autoArchiveAfterMerge, false);
        assert.equal(response.config?.relay?.enabled, false);
        assert.equal(response.config?.mcp?.enabled, false);
      }
      break;
    }
    case 'current-client': {
      const {sessions} = await client.listConnectedClients({includeInternal: true});
      assert.equal(sessions.length, 1);
      const [s] = sessions;
      assert.ok(s.isCurrentSession && s.sessionId && s.principalId && s.socketCount === 1);
      assert.equal(s.clientType, 'cli');
      assert.ok(Number.isFinite(Date.parse(s.connectedAt)));
      break;
    }
    case 'round-trip': await ping(client, id); break;
    case 'inflight-pair': await concurrent([ping(client, id + '-1'), ping(client, id + '-2')]); break;
    case 'concurrent-unicode': {
      const before = repo.inspect();
      await concurrent([before.target, before.sentinel].map(async (disk, n) => {
        const file = await client.readFile(repo.cwd, disk.path, `${id}-${n}`, 4096, 6000);
        assert.equal(file.path, disk.path);
        assert.equal(file.kind, 'text');
        assert.equal(file.modifiedAt, disk.modifiedAt);
        assert.equal(file.size, disk.size);
        if (file.revision !== undefined) assert.equal(file.revision, revision(repo, disk.path));
        assert.ok(file.bytes instanceof Uint8Array && disk.bytes.equals(file.bytes));
      }));
      assert.deepEqual(repo.inspect(), before);
      break;
    }
    case 'deleted-file': {
      repo.remove();
      const before = repo.inspect();
      await assert.rejects(client.readFile(repo.cwd, repo.target, id, 4096, 6000),
        e => e.name === 'Error' && /^(ENOENT\b|no such file or directory\b|file not found\b)/i.test(e.message));
      assert.deepEqual(repo.inspect(), before);
      break;
    }
    case 'edit-release': {
      const stats = {subscriptions: 0, updates: 0, releases: 0, beforeAck: 0, afterRelease: null};
      const watcher = observe(client, repo, stats);
      await watcher.subscribe(repo.inspect().target);
      const previous = watcher.updates;
      repo.edit('updated 二\n');
      const disk = repo.inspect().target;
      await watcher.changed(previous, disk);
      watcher.check(disk);
      await watcher.release();
      assert.ok(stats.subscriptions === 1 && stats.updates > 0 && stats.releases === 1 && stats.afterRelease === 0);
      break;
    }
    case 'write-unicode':
    case 'stale-write': {
      const {cwd, target: path} = repo;
      const file = join(cwd, path);
      const before = repo.inspect();
      const stale = scenario === 'stale-write';
      const content = 'written 三\n';
      const result = await client.writeFile({cwd, path, content,
        expectedModifiedAt: stale ? '2000-01-01T00:00:00.000Z' : before.target.modifiedAt});
      if (stale) {
        assert.equal(result.status, 'conflict');
        assert.equal(result.version.modifiedAt, before.target.modifiedAt);
        if (result.version.revision !== undefined) assert.equal(result.version.revision, revision(repo, path));
        assert.equal(result.version.path, path);
        assert.deepEqual(repo.inspect(), before);
      } else {
        assert.equal(result.status, 'written');
        assert.equal(result.size, Buffer.byteLength(content));
        assert.equal(result.modifiedAt, diskTime(file));
        if (result.revision !== undefined) assert.equal(result.revision, revision(repo, path));
        assert.equal(readFileSync(file, 'utf8'), content);
        assert.deepEqual(readFileSync(join(cwd, before.sentinel.path)), before.sentinel.bytes);
      }
      break;
    }
    default: throw Error('unknown SDK operation');
  }
}

function defaultFlags(messages) {
  const flag = v => v === undefined ? 'missing' : typeof v === 'boolean' ? String(v) : 'invalid';
  return messages.filter(m => m?.type === 'get_daemon_config_response').map(m => {
    const config = m.payload?.config;
    return {autoArchiveAfterMerge: flag(config?.autoArchiveAfterMerge),
      relay: flag(config?.relay?.enabled), mcp: flag(config?.mcp?.enabled)};
  });
}

async function runCase(client, c, trace, wire, folders, watcher) {
  const folder = c.folder ? folders.step(c, trace, wire) : null;
  const title = c.workspace ? workspaceStep(c, trace, wire, hash, jsonHash, watcher?.(c, trace, wire)) : null;
  const files = ['readFile', 'writeFile', 'observeFile'].includes(c.method);
  const repo = files ? repository(root) : null;
  if (repo) {
    // Regression: 999.8ms used to round up and cause a false write mismatch.
    const target = join(repo.cwd, repo.target);
    utimesSync(target, 1700000000, 1700000000.9998);
    assert.equal(diskTime(target), '2023-11-14T22:13:20.999Z');
    utimesSync(target, 1700000000, 1700000000);
  }
  const revisions = new Set(repo ? [revision(repo, repo.target), revision(repo, 'control/note.txt')] : []);
  if (c.edit) editConfig(c);
  const before = c.initial ? stamp() : null;
  let outcome = 'ok';
  let timer;
  try {
    const operation = c.listing ? listEmpty(client, c, trace, wire) :
      title ? title.run(client) :
      folder ? folder.run(client) :
      c.initial ? configJourney(client, c, trace) : exercise(client, c.scenario, repo, wire);
    await Promise.race([operation, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException('operation', 'TimeoutError')), 10000);
    })]);
  } catch (error) {
    if (error.name === 'TimeoutError') throw error;
    if (c.method === 'reloadDaemonConfig' && trace.length === 0 && error.name === 'Error' &&
        error.message === 'Update the host to reload daemon configuration.') outcome = 'sdk-unsupported';
    else outcome = error.name === 'DaemonRpcError' ? 'rpc-error' : error.name === 'AssertionError' ? 'assertion' : 'error';
  } finally { clearTimeout(timer); }
  let correlated = true;
  try { correlate(c, trace); } catch { correlated = false; }
  const workspace = title?.evidence();
  if (workspace && !workspace.ok && outcome === 'ok') outcome = 'assertion';
  const directory = folder?.evidence();
  if (directory && (!directory.summary.unchanged || !directory.summary.aligned)) outcome = 'assertion';
  const config = c.initial ? configEvidence(c, trace, wire, before) : null;
  if (config && outcome === 'ok') {
    const expected = {...c.expect, wire: c.expect.responses, aligned: true,
      relay: c.expect.responses.map(() => 'false')};
    try { assert.deepEqual(config.summary, expected); } catch { outcome = 'assertion'; }
  }
  const disk = workspace?.disk ?? directory?.disk ?? config?.disk ?? (repo && ['src/note.txt', 'control/note.txt'].map(path => {
    try {
      const bytes = readFileSync(join(repo.cwd, path));
      revisions.add(revision(repo, path));
      return hash(bytes);
    }
    catch (e) { if (e.code === 'ENOENT') return null; throw e; }
  }));
  if (repo) rmSync(repo.cwd, {recursive: true});
  const sequence = trace.map(({direction, message}) => {
    const label = `${direction}:${message.type}`;
    return registered.has(label) ? label : direction + ':unknown';
  });
  if (config) {
    const expected = c.exchanges.flatMap(([a,b]) => [`in:${a}`, `out:${b}`]);
    if (c.scenario === 'config-change-release') expected.splice(3, 0, 'out:status');
    if (sequence.join() !== expected.join()) correlated = false;
  }
  if (sequence.some(x => x.endsWith(':unknown'))) correlated = false;
  if (!client.isConnected) outcome = 'error';
  const ok = outcome === 'ok' && correlated;
  return {case_id: c.case_id, observation: {outcome, correlated, sequence, assertion_ok: ok,
    ...(config ? {config: config.summary} : {}),
    ...(directory ? {folder: directory.summary} : {}),
    ...(workspace ? {workspace: workspace.summary, fingerprints: workspace.fingerprints} : {}),
    ...(workspace?.watch ? {watch: workspace.watch} : {}),
    ...(c.listing ? {listing: {wire: listFields(wire),
      sdk: listFields(trace.filter(t => t.direction === 'out').map(t => t.message))}} : {}),
    ...(c.scenario === 'default-flags' ? {defaults: {wire: defaultFlags(wire),
      sdk: defaultFlags(trace.filter(t => t.direction === 'out').map(t => t.message))}} : {}),
    success: ok && !c.negative,
    trace_sha256: workspace?.trace ?? evidence(wire ? {trace, wire} : trace, revisions, !!folder),
    disk_sha256: disk && jsonHash(disk),
    requests: trace.filter(t => t.direction === 'in').length,
    received: trace.filter(t => t.direction === 'out').length}};
}

async function main() {
  assert.match(root, /^\/tmp\/rp-8u-file-[a-f0-9]{6}$/);
  assert.equal(home, process.env.PASEO_HOME);
  const cases = JSON.parse(spec);
  const {createHostClient, createHostTransportFactory} = await load('client/dist/node/index.js');
  let server, client, active, wire;
  try {
    if (target === 'reference') {
      const {createTestPaseoDaemon} = await load('server/dist/server/server/test-utils/paseo-daemon.js');
      // createTestPaseoDaemon takes already-resolved settings. Use the real
      // server file loader for the one persisted field exercised here.
      let autoArchiveAfterMerge;
      if (cases[0].initial) {
        const {loadConfig} = await load('server/dist/server/server/config.js');
        autoArchiveAfterMerge = loadConfig(home, {env: {}, relayEnabledFallback: false}).autoArchiveAfterMerge;
      }
      server = await createTestPaseoDaemon({paseoHomeRoot: root, cleanup: false, listen: '127.0.0.1',
        autoArchiveAfterMerge, listenPort: 0, relayEnabled: false, hostnames: [], mcpEnabled: false, pluginsEnabled: false});
      assert.equal(server.paseoHome, home);
    }
    const listen = server ? `127.0.0.1:${server.port}` : target;
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    const credential = readFileSync(join(home, 'local-credential'), 'utf8').trim();
    assert.match(credential, /^[A-Za-z0-9_-]{43}$/);
    const record = (direction, message) => {
      if (!active) return;
      active.push({direction, message: structuredClone(message)});
    };
    // The SDK validates and defaults payloads before subscribeRawMessages.
    // The RPCs with wire checks here use text sessions (frame codecs disabled).
    const receiveSession = data => {
      if (!wire) return;
      try {
        const envelope = JSON.parse(typeof data === 'string' ? data : Buffer.from(data).toString('utf8'));
        if (envelope.type === 'session') wire.push(envelope.message);
      } catch { wire.push(null); }
    };
    const create = (clientId, onRecord, onMessage) => createHostClient(listen, {
      clientId, clientType: 'cli', localCredential: () => credential,
      connectTimeoutMs: 5000, reconnect: {enabled: false}, livenessHeartbeat: false,
      frameCodecs: [], transportFactory: instrument(createHostTransportFactory(listen), onRecord, onMessage),
      logger: {debug() {}, info() {}, warn() {}, error() {}},
    });
    if (cases[0].connection) return await connectionJourney(cases, create, runCase, jsonHash);
    client = create('rp13b-sdk', record, receiveSession);
    await client.connect();
    client.subscribeRawMessages(message => record('out', message));
    const results = [];
    const host = cases[0].host ? browserHost() : null;
    const folders = cases[0].folder ? folderJourney(root, version) : null;
    const watcher = cases[0].watch ? workspaceWatch() : null;
    for (const c of cases) {
      active = [];
      wire = c.host || c.schedule || c.signal || c.initial || c.workspace || c.folder || c.listing || c.scenario === 'default-flags' ? [] : null;
      results.push(c.host ? await host(client, c, active, wire, registered, jsonHash, server?.daemon.browserToolsBroker) :
        c.schedule ? await scheduleStep(client, c, active, wire, registered, hash, jsonHash) :
        c.signal ? await signalStep(client, c, active, wire, registered, jsonHash) :
        await runCase(client, c, active, wire, folders, watcher));
      active = wire = null;
    }
    folders?.done();
    return results;
  } finally {
    try { await client?.close(); } finally { await server?.close(); }
  }
}
main().then(rows => process.stdout.write(JSON.stringify(rows)), () => { process.exitCode = 2; });
