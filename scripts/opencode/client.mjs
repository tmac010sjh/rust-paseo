// Use the official SDK to verify catalog and permission delivery via a private daemon.
import { existsSync, readFileSync, readdirSync, readlinkSync, realpathSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import assert from 'node:assert/strict';

const [modules, home, listen, cwd, daemonPid] = process.argv.slice(2);
const version = JSON.parse(readFileSync(join(modules, '@getpaseo/client/package.json'), 'utf8')).version;
assert.equal(version, '0.21.0');
const require = createRequire(join(modules, '@getpaseo/client/package.json'));
const { DaemonClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/internal/daemon-client')));
const { WebSocket } = require('ws');
const client = new DaemonClient({
  url: `ws://${listen}/ws`, clientId: randomUUID(), clientType: 'browser',
  localCredential: () => readFileSync(join(home, 'local-credential'), 'utf8').trim(),
  webSocketFactory: url => new WebSocket(url), reconnect: {enabled: false},
  logger: { debug() {}, info() {}, warn() {}, error() {} },
});

async function waitFor(agentId, check) {
  for (let i = 0; i < 300; ++i) {
    const { agent } = await client.fetchAgent({agentId, requestId: randomUUID(), timeout: 3000});
    if (check(agent)) return agent;
    if (agent.status === 'error') throw Error('agent failed');
    await sleep(150);
  }
  throw Error('agent state timeout');
}

// Only consider this temporary daemon's immediate children and guardian workers.
// A process name alone could match an unrelated OpenCode on the same host.
function children(pid) {
  const tasks = `/proc/${pid}/task`;
  const pids = [];
  let tids;
  try {
    tids = readdirSync(tasks);
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw err;
  }
  for (const tid of tids) {
    try {
      const list = readFileSync(join(tasks, tid, 'children'), 'utf8').trim();
      if (list) pids.push(...list.split(/\s+/).map(Number));
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
    }
  }
  return pids;
}

function activeOpenCode() {
  const binary = realpathSync(join(home, '..', 'opencode'));
  const direct = children(daemonPid);
  const workers = [...direct, ...direct.flatMap(children)].filter(pid => {
    try {
      return readlinkSync(`/proc/${pid}/exe`) === binary && readlinkSync(`/proc/${pid}/cwd`) === cwd;
    } catch (err) {
      if (err.code === 'ENOENT') return false;
      throw err;
    }
  });
  assert.equal(workers.length, 1);
  return workers[0];
}

async function verify() {
  await client.connect();
  const provider = 'opencode';
  const { providers } = await client.listAvailableProviders();
  assert(providers.some(p => p.provider === provider && p.available));
  const { models } = await client.listProviderModels(provider, {cwd});
  assert(models.some(m => m.id === 'local/probe'));
  const { modes } = await client.listProviderModes(provider, {cwd});
  assert.deepEqual(modes.map(m => m.id), ['build', 'plan']);
  console.log('Official SDK', version, 'provider, models and modes passed');
  const { project } = await client.addProject(cwd, randomUUID());
  const { workspace } = await client.createWorkspace({
    source: {kind:'directory', projectId:project.projectId, path:cwd}
  }, randomUUID());
  for (const behavior of ['allow','deny','cancel','crash']) {
    const { id } = await client.createAgent({provider, cwd, workspaceId:workspace.id, modeId:'build', model:'local/probe'});
    const events = [];
    const stream = client.subscribeAgentTimeline(id, message => events.push(message.payload.event));
    await stream.ready;
    await client.sendAgentMessage(id, behavior + ' read', {messageId:randomUUID()});
    const { pendingPermissions } = await waitFor(id, a => a.pendingPermissions?.length);
    const req = pendingPermissions[0];
    assert.equal(req.input.filePath, join(cwd,'sample.txt'));
    const pid = activeOpenCode();
    if (behavior === 'crash') process.kill(pid, 'SIGKILL');
    else if (behavior === 'cancel') await client.cancelAgent(id);
    else await client.respondToPermission(id, req.id, {behavior});
    const status = behavior === 'crash' ? 'error' : 'idle';
    const ended = await waitFor(id, a => a.status === status && !a.pendingPermissions?.length);
    await stream.release();
    assert(!existsSync(`/proc/${pid}`));
    const calls = events.filter(e => e.item?.type === 'tool_call').map(e => e.item);
    const tool = calls.map(item => item.status);
    const terminal = events.filter(e => ['turn_canceled','turn_failed','turn_completed'].includes(e.type));
    console.log('Official SDK', behavior, tool, terminal.map(e=>e.type), 'worker reaped');
    assert.equal(terminal.length, 1);
    assert.equal(tool[0], 'running');
    assert(calls[0].callId && calls.every(item => item.callId === calls[0].callId));
    assert.equal(JSON.stringify(events).includes('fixture-content'), behavior === 'allow');
    if (behavior === 'cancel') assert.equal(terminal[0].type, 'turn_canceled');
    else if (behavior === 'crash') {
      assert.equal(terminal[0].type, 'turn_failed');
      assert.equal(ended.persistence.provider, provider);
      const resumed = await client.resumeAgent(ended.persistence, {modeId:'plan', model:'local/default'});
      assert.equal(resumed.id, id);
      assert.equal(resumed.currentModeId, 'plan');
      assert.equal(resumed.model, 'local/default');
      const invalid = {name:'DaemonRpcError', code:'INVALID_REQUEST'};
      await assert.rejects(client.setAgentMode(id, 'bypassPermissions'), invalid);
      await assert.rejects(client.setAgentModel(id, 'unqualified'), invalid);
      await assert.rejects(client.setAgentThinkingOption(id, 'high'), invalid);
      await assert.rejects(client.resumeAgent(ended.persistence, {modeId:'build', model:'/bad'}), invalid);
      const {agent: unchanged} = await client.fetchAgent({agentId:id, requestId:randomUUID()});
      assert.equal(unchanged.persistence.sessionId, ended.persistence.sessionId);
      assert.equal(unchanged.currentModeId, 'plan');
      assert.equal(unchanged.model, 'local/default');
      assert.equal(unchanged.thinkingOptionId ?? null, null);
      console.log('Official SDK rejected invalid overrides without changing the session');
      await client.setAgentMode(id, 'build');
      await client.setAgentModel(id, 'local/probe');
      const deltas = [];
      const follow = client.subscribeAgentTimeline(id, ({payload:{event}}) => {
        if (event.item?.type === 'assistant_message') {
          deltas.push(event.item.text);
          if (event.item.text === 'stream-') writeFileSync(join(cwd, 'first-delta'), '');
        }
      });
      await follow.ready;
      await client.sendAgentMessage(id, 'stream reply', {messageId:randomUUID()});
      const recovered = await waitFor(id, a => a.status === 'idle' && deltas.length >= 2);
      await follow.release();
      assert.equal(recovered.persistence.sessionId, ended.persistence.sessionId);
      assert.equal(recovered.currentModeId, 'build');
      assert.equal(recovered.model, 'local/probe');
      assert.equal(deltas.join(''), 'stream-done');
      console.log('Official SDK crash recovery and live text deltas passed');
    } else {
      assert.equal(terminal[0].type, 'turn_completed');
      assert.equal(tool.at(-1), behavior === 'allow' ? 'completed' : 'failed');
    }
  }
}
try {
  await verify();
} catch (err) {
  console.error('OpenCode SDK test failed', err.name, err.code, err.stack?.split('\n').filter(line=>line.includes('client.mjs:')).slice(0,2));
  process.exitCode = 1;
} finally {
  await client.close();
}
