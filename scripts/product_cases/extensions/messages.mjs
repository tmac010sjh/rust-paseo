// Drive both isolated daemons with the same official SDK. Only export correlated receipts.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {existsSync, lstatSync, readFileSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {setTimeout as pause} from 'node:timers/promises';
import {pathToFileURL} from 'node:url';

const [base, address, version, runNumber] = process.argv.slice(2);
const boot = Number(runNumber);
const root = process.cwd(), home = join(root, '.paseo');
const tag = {'0.21.0':'v021', '0.18.2':'v0182'}[version];
const hash = s => createHash('sha256').update(s).digest('hex');
const commands = () => existsSync('commands') ?
  readFileSync('commands', 'utf8').split('\n').filter(Boolean).map(s => JSON.parse(s)) : [];

function receipt(value) {
  assert.ok(value && typeof value === 'object' && !Array.isArray(value));
  const result = {...value};
  if (Object.hasOwn(result, 'guidance')) {
    assert.equal(typeof result.guidance, 'string');
    result.guidance = hash(result.guidance);
  }
  if (Object.hasOwn(result, 'error') && result.error !== null) {
    assert.equal(typeof result.error, 'string');
    result.error = hash(result.error);
  }
  return result;
}

async function until(step, check) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await pause(25);
  }
  throw Error('wait-' + step);
}

async function run(client, trace) {
  const rows = [], requests = new Set();
  function add(step, result) {
    rows.push({case_id:'rp13l.extensions.sdk.messages.' + step + '.' + tag + '.r1', step, boot, result});
  }
  const greeting = trace.filter(t => t.side === 'raw' && t.data.payload?.status === 'server_info');
  assert.equal(greeting.length, 1);
  // Inspect each layer independently. The legacy SDK drops unknown wire flags.
  function bits(info) {
    const flags = {};
    for (const [name, enabled] of Object.entries(info.features)) {
      if (!/^(?:agentMessage|nonAgentMessage|agentActiveTurn)/.test(name)) continue;
      assert.equal(typeof enabled, 'boolean');
      flags[name] = enabled;
    }
    return flags;
  }
  const info = client.getLastServerInfoMessage(), wire = greeting[0].data.payload;
  assert.ok(info.serverId && info.serverId === wire.serverId);
  add(boot === 1 ? 'connect' : 'reconnect', {wire:bits(wire), sdk:bits(info)});
  client.subscribeRawMessages(data => trace.push({side:'sdk', data:structuredClone(data)}));

  function sameAsFirst(name, value) {
    assert.ok(typeof value === 'string' && value);
    if (boot === 1) {
      identity(name, value);
      return true;
    }
    return hash(value) === readFileSync(name + '.sha256', 'utf8');
  }

  function identity(name, id) {
    assert.ok(typeof id === 'string' && id);
    const file = name + '.sha256';
    if (boot === 1 && !existsSync(file)) writeFileSync(file, hash(id), {flag:'wx', mode:0o600});
    else assert.equal(hash(id), readFileSync(file, 'utf8'));
  }
  identity('server', info.serverId);
  let sender, recipient;
  if (boot === 1) {
    const cwd = join(root, 'project');
    const {project} = await client.addProject(cwd);
    const source = {kind:'directory', projectId:project.projectId, path:cwd};
    const {workspace} = await client.createWorkspace({source});
    assert.equal(workspace.workspaceDirectory, cwd);
    identity('workspace', workspace.id);
    const create = title => client.createAgent({provider:'pi', cwd, workspaceId:workspace.id, title});
    sender = (await create('rp13l-source')).id;
    recipient = (await create('rp13l-target')).id;
  } else {
    const {entries} = await client.fetchAgents({});
    assert.equal(entries.length, 2);
    const find = key => entries.find(e => hash(e.agent.id) === readFileSync(key+'.sha256','utf8')).agent.id;
    sender = find('sender');
    recipient = find('target');
  }
  assert.ok(sender && recipient && sender !== recipient);
  identity('sender', sender);
  identity('target', recipient);

  async function status(id) {
    const {agent} = await client.fetchAgent({agentId:id});
    assert.equal(agent.id, id);
    return agent.status;
  }

  function exchange(type, expected) {
    const frames = trace.splice(0);
    const request = type + '_request';
    const requestId = frames.find(t => t.side === 'in' && t.data.type === request)?.data.requestId;
    assert.ok(typeof requestId === 'string' && requestId && !requests.has(requestId));
    requests.add(requestId);
    const events = frames.filter(t => t.data.type.startsWith('send_agent_message_') ||
      t.data.type.startsWith('fetch_agent_timeline_') || requests.has(t.data.requestId) ||
      requests.has(t.data.payload?.requestId));
    assert.equal(events.length, 3);
    const [input, raw, sdk] = events.map(t => t.data);
    assert.deepEqual(input, {type:request, agentId:recipient, requestId, ...expected});
    assert.deepEqual(raw, {type:raw.type, payload:raw.payload});
    assert.equal(raw.payload.requestId, requestId);
    assert.deepEqual(sdk, {type:raw.type, payload:sdk.payload});
    assert.equal(sdk.payload.requestId, requestId);
    if (raw.type !== 'rpc_error') {
      assert.equal(raw.type, type + '_response');
      assert.equal(raw.payload.agentId, recipient);
    }
    return {sequence:events.map(t => t.side + ':' + t.data.type), raw, sdk};
  }

  async function send(step, behavior, key=step) {
    const hold = step === 'hold' || step === 'resume';
    const text = hold ? 'hold' : 'message-' + (step === 'retry' ? 'queue' : step);
    const opts = {messageId:'rp13l-' + key};
    if (!hold) opts.sourceAgentId = sender;
    if (behavior) opts.activeTurnBehavior = behavior;
    if (step === 'foreign') opts.sourceAgentServerId = 'offline-source';
    let output;
    try { output = await client.sendAgentMessage(recipient, text, opts); }
    catch (err) { output = {error:err.message, name:err.name, code:err.code}; }
    const {sequence, raw, sdk} = exchange('send_agent_message', {text, ...opts});
    assert.deepEqual(sdk, raw);
    const {requestId, ...reply} = raw.payload;
    if (raw.type !== 'rpc_error') reply.agentId = '$target';
    const request = {text, ...opts};
    if (opts.sourceAgentId) request.sourceAgentId = '$sender';
    const result = {sequence, request, reply:receipt(reply), output:receipt(output)};
    if (['queue','retry','conflict'].includes(step)) result.commands = commands();
    add(step, result);
    return reply;
  }

  async function history(step) {
    const opts = {direction:'tail', limit:100, projection:'projected'};
    // All four runs require a successful page. A rejected fetch must fail the audit.
    const page = await client.fetchAgentTimeline(recipient, opts);
    const {sequence, raw, sdk} = exchange('fetch_agent_timeline', opts);
    function project(payload) {
      const {requestId, agentId, agent, entries, ...meta} = structuredClone(payload);
      assert.equal(agentId, recipient);
      assert.equal(agent.id, recipient);
      assert.equal(agent.provider, 'pi');
      assert.equal(agent.title, 'rp13l-target');
      assert.equal(meta.error, null);
      if (meta.epoch) {
        const epoch = sameAsFirst('epoch', meta.epoch) ? '$epoch' : '$newEpoch';
        for (const cursor of [meta.startCursor, meta.endCursor]) {
          if (!cursor) continue;
          assert.equal(cursor.epoch, meta.epoch);
          cursor.epoch = epoch;
        }
        meta.epoch = epoch;
      }
      const turns = new Map();
      for (const e of entries) {
        assert.ok(Number.isFinite(Date.parse(e.timestamp)));
        const stamp = e.timestamp instanceof Date ? e.timestamp.toISOString() : e.timestamp;
        e.timestamp = sameAsFirst('time-' + e.seqStart, stamp) ? '$time' : '$newTime';
        if (e.turnId) {
          identity('turn-' + e.seqStart, e.turnId);
          if (!turns.has(e.turnId)) turns.set(e.turnId, '$turn' + (turns.size + 1));
          e.turnId = turns.get(e.turnId);
        }
        if (e.item.agentMessage) {
          const from = e.item.agentMessage.sender;
          assert.equal(from.id, sender);
          from.id = '$sender';
        }
        if (e.item.messageId && e.item.messageId !== 'rp13l-hold') {
          assert.match(e.item.messageId, /^[0-9a-f-]{36}$/);
          assert.equal(boot, 2);
          assert.equal(e.seqStart, 1);
          identity('native-first', e.item.messageId);
          e.item.messageId = '$piEntry';
        }
      }
      return {meta, entries, agentStatus:agent.status, agentFields:Object.keys(agent).sort()};
    }
    const result = project(raw.payload);
    assert.deepEqual(project(sdk.payload), result);
    assert.deepEqual(page, sdk.payload);
    // SDK defaults can turn absent wire flags into explicit false values.
    const agentCapabilities = {wire:raw.payload.agent.capabilities, sdk:page.agent.capabilities};
    for (const flags of Object.values(agentCapabilities)) {
      assert.ok(flags && typeof flags === 'object' && !Array.isArray(flags));
      for (const [name, enabled] of Object.entries(flags)) {
        assert.match(name, /^[a-zA-Z0-9_$.-]+$/);
        assert.equal(typeof enabled, 'boolean');
      }
    }
    // Preserve the actual selection and menu even when dynamic modes are advertised.
    const modes = ({currentModeId, availableModes}) => ({currentModeId, availableModes});
    const agentModes = {wire:modes(raw.payload.agent), sdk:modes(page.agent)};
    // Keep configured and runtime selections separate. JSON preserves null and omits absent keys.
    const selection = ({model, thinkingOptionId, effectiveThinkingOptionId}) =>
      ({model, thinkingOptionId, effectiveThinkingOptionId});
    function defaults(agent) {
      const values = selection(agent);
      if (Object.hasOwn(agent, 'runtimeInfo')) values.runtimeInfo = selection(agent.runtimeInfo);
      return values;
    }
    const agentDefaults = {wire:defaults(raw.payload.agent), sdk:defaults(page.agent)};
    add(step, {sequence, request:opts, ...result, agentCapabilities, agentModes, agentDefaults, commands:commands()});
  }

  const idle = async () => await status(recipient) === 'idle';
  const snapshot = async step => add(step, {destination:await status(recipient), commands:commands()});
  if (boot === 2) {
    await history('reopen');
    rows.at(-1).result.restoredStatus = await status(recipient);
    // Keep the default-behavior input independent of restored session availability.
    const {entries} = await client.fetchWorkspaces({});
    assert.equal(entries.length, 1);
    const workspaceId = entries[0].id;
    identity('workspace', workspaceId);
    const fresh = await client.createAgent({provider:'pi', cwd:join(root, 'project'), workspaceId, title:'rp13l-default'});
    assert.ok(fresh.id && fresh.id !== recipient && fresh.id !== sender);
    recipient = fresh.id;
  }
  assert.ok(await idle());
  const count = commands().length;
  await send(boot === 1 ? 'hold' : 'resume');
  await until('held', () => commands().length === count + 1);
  const [source, destination] = await Promise.all([status(sender), status(recipient)]);
  add(boot === 1 ? 'active' : 'resumed', {source, destination, commands:commands()});
  if (boot === 1) await send('queue', 'queue');
  const steer = boot === 1 ? await send('steer', 'steer') : await send('default');
  if (steer.activeTurnBehavior === 'steer')
    await until('steer', () => commands().slice(count).some(c => c.command === 'steer'));
  await snapshot(boot === 1 ? 'before-interrupt' : 'before-release');
  const interrupt = boot === 1 ? 'interrupt' : 'release';
  await send(interrupt, 'interrupt');
  await until('release', () => commands().some(c => c.message.includes('message-' + interrupt)));
  await until('idle', idle);
  await snapshot(boot === 1 ? 'after-interrupt' : 'after-release');
  if (boot === 1) {
    await send('retry', 'queue', 'queue');
    await send('conflict', 'queue', 'queue');
    const foreign = await send('foreign', 'queue');
    if (foreign.accepted) await until('foreign', () => commands().some(c => c.message.includes('message-foreign')));
    await until('settled', idle);
    await history('history');
  }
  assert.ok(!trace.some(t => t.data.type.startsWith('send_agent_message_') ||
    t.data.type.startsWith('fetch_agent_timeline_') || requests.has(t.data.requestId) ||
    requests.has(t.data.payload?.requestId)));
  return rows;
}

async function main() {
  assert.equal(process.env.PASEO_HOME, home);
  assert.equal(process.env.PATH, join(root, 'empty'));
  const port = Number(/^127[.]0[.]0[.]1:([1-9][0-9]{0,4})$/.exec(address)?.[1]);
  assert.ok(tag && [1, 2].includes(boot) && port > 0 && port <= 65535 && port !== 6767);
  for (const pkg of ['client','server','protocol'])
    assert.equal(JSON.parse(readFileSync(join(base, pkg, 'package.json'))).version, version);
  const {createHostClient, createHostTransportFactory} = await import(pathToFileURL(join(base, 'client/dist/node/index.js')));
  const key = join(home, 'local-credential'), stat = lstatSync(key);
  assert.ok(stat.isFile() && !(stat.mode & 0o077));
  const trace = [], factory = createHostTransportFactory(address);
  function record(side, bytes) {
    const frame = JSON.parse(Buffer.from(bytes).toString());
    if (frame.type === 'session') trace.push({side, data:frame.message});
  }
  const client = createHostClient(address, {clientId:'rp13l-messages', clientType:'cli',
    localCredential:() => readFileSync(key, 'utf8').trim(), connectTimeoutMs:5000,
    livenessHeartbeat:false, reconnect:{enabled:false}, frameCodecs:[],
    logger:{debug(){}, info(){}, warn(){}, error(){}},
    transportFactory(options) {
      const transport = factory(options), send = transport.send.bind(transport);
      transport.onMessage(data => record('raw', data));
      transport.send = data => { record('in', data); return send(data); };
      return transport;
    }});
  try {
    await client.connect();
    return await run(client, trace);
  } finally {
    await client.close();
  }
}

try { console.log(JSON.stringify(await main())); }
catch (error) {
  const line = /messages[.]mjs:([0-9]+)/.exec(error.stack)?.[1] ?? '0';
  console.error('message observation failed at ' + (/^wait-[a-z]+$/.test(error.message) ? error.message : line));
  process.exitCode = 2;
}
