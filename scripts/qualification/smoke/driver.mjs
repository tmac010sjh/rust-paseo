#!/usr/bin/env node
// The SDK owns all WebSocket encoding, correlation and decoding. Only check IDs
// cross the process boundary; do not forward CLI output or SDK exceptions.
import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, readFileSync, readdirSync, readlinkSync, writeFileSync, mkdirSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual, promisify } from 'node:util';

const [root, modules, mode] = process.argv.slice(2);
const executable = join(root, 'install/rust-paseo');
const project = join(root, 'work/project');
const read = file => readFileSync(file, 'utf8').trim();
const readJSON = file => JSON.parse(read(file));
const signalFile = join(root, 'finish');
const traceFile = join(root, 'peer.events');
const cliExec = promisify(execFile);
const success = [];
const stream = [];
let home = join(root, 'paseo');
let daemon, client, subscription, DaemonClient, WebSocket;
let agentId, projectId, serverId, history, logItems, archivedAt;
const prompt = `rp13d ${process.pid}`;
const reply = `reply ${process.pid}`;
const first = randomUUID(), second = randomUUID();

class Failure extends Error {}
function check(value, code) { if (!value) throw new Failure(code); }
async function bounded(task, ms, code) {
  let timer;
  try {
    return await Promise.race([task, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Failure(code)), ms);
    })]);
  } finally { clearTimeout(timer); }
}
async function step(name, fn) {
  await bounded(fn(), 18000, 'step_timeout');
  success.push(name);
}
async function until(test, code, ms = 6000) {
  const end = performance.now() + ms;
  do {
    const result = await test();
    if (result) return result;
    await sleep(20);
  } while (performance.now() < end);
  throw new Failure(code);
}
function env() { return { ...process.env, PASEO_HOME: home }; }
async function cli(...args) {
  const { stdout, stderr } = await cliExec(executable, ['--home', home, '--json', ...args], {
    env: env(), timeout: 6000, killSignal: 'SIGKILL', maxBuffer: 1024 * 1024,
  });
  check(!stderr, 'cli_stderr');
  return JSON.parse(stdout);
}
async function rpc(request) {
  const requestId = randomUUID();
  const payload = await bounded(request(requestId), 5000, 'rpc_timeout');
  check(payload.requestId === requestId && !payload.error, 'rpc_correlation');
  return payload;
}

function ownedFDs() {
  const targets = [];
  for (const fd of readdirSync('/proc/self/fd')) {
    try {
      const target = readlinkSync(`/proc/self/fd/${fd}`);
      if (/^(socket|pipe):/.test(target) || target.startsWith(root)) targets.push(target);
    } catch (error) { if (error.code !== 'ENOENT') throw error; }
  }
  return targets.sort();
}
function children(pid) {
  const tasks = `/proc/${pid}/task`;
  const ids = [];
  for (const tid of readdirSync(tasks)) {
    try { ids.push(...read(`${tasks}/${tid}/children`).split(/\s+/).filter(Boolean).map(Number)); }
    catch (error) { if (error.code !== 'ENOENT') throw error; }
  }
  return ids;
}
function descendant(pid, parent) {
  for (let depth = 0; depth < 8 && pid > 1; depth++) {
    pid = Number(read(`/proc/${pid}/stat`).split(') ').at(-1).split(' ')[1]);
    if (pid === parent) return true;
  }
  return false;
}
function trace() {
  return existsSync(traceFile) ? read(traceFile).split('\n').map(line => line.split(' ')) : [];
}
function livePeer() {
  const pid = Number(trace().at(-1)?.[0]);
  check(pid > 1 && descendant(pid, daemon.pid), 'peer_ancestry');
  check(read(`/proc/${pid}/cmdline`).split('\0').includes(join(root, 'bin/pi')), 'peer_executable');
}

async function start() {
  const child = spawn(executable, ['--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'],
    { env: env(), stdio: 'ignore' });
  daemon = child;
  child.done = new Promise(resolve => {
    child.once('error', () => resolve({ error: true }));
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  const file = join(home, 'paseo.pid');
  const row = await until(() => {
    check(child.pid && child.exitCode === null && child.signalCode === null, 'startup_exited');
    if (!existsSync(file)) return;
    const row = readJSON(file);
    if (!row.serverId || !row.listen) return;
    check(row.pid === child.pid && row.uid === process.getuid(), 'ready_pid');
    check(/^127\.0\.0\.1:[1-9]\d{0,4}$/.test(row.listen), 'unsafe_listen');
    const port = Number(row.listen.split(':')[1]);
    check(port !== 6767 && port <= 65535, 'unsafe_port');
    check(readlinkSync(`/proc/${child.pid}/exe`) === executable, 'not_installed_binary');
    return row;
  }, 'ready_timeout', mode === 'stall' ? 700 : 10000);
  const status = await cli('daemon', 'status');
  check(status.localDaemon === 'running' && status.connectedDaemon === 'reachable' &&
    status.pid === child.pid && status.workerPid === child.pid, 'cli_status');
  child.ready = row;
}
async function connect() {
  const row = daemon.ready;
  const credential = read(join(home, 'local-credential'));
  check(credential.length > 0, 'credential_missing');
  client = new DaemonClient({
    url: `ws://${row.listen}/ws`, clientId: `rp13d-${randomUUID()}`, clientType: 'browser',
    localCredential: () => credential, webSocketFactory: url => new WebSocket(url),
    reconnect: { enabled: false }, connectTimeoutMs: 5000,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  await bounded(client.connect(), 6000, 'sdk_connect_timeout');
  const status = await rpc(requestId => client.getDaemonStatus({ requestId, includeProviders: false }));
  check(client.getLastServerInfoMessage()?.serverId === row.serverId && status.serverId === row.serverId &&
    status.pid === daemon.pid && status.listen === row.listen && status.nodePath === executable &&
    !status.relay?.enabled, 'sdk_status');
  return row.serverId;
}
async function shutdown() {
  if (subscription) await bounded(subscription.release(), 3000, 'subscription_release');
  subscription = undefined;
  if (client) await bounded(client.close(), 3000, 'sdk_close');
  client = undefined;
  check(daemon.exitCode === null && daemon.kill('SIGTERM'), 'daemon_already_exited');
  const exit = await bounded(daemon.done, 9000, 'shutdown_timeout');
  check(exit.code === 0 && !exit.signal, 'shutdown_exit');
  check(!existsSync(join(home, 'paseo.pid')) && !existsSync(`/proc/${daemon.pid}`), 'pid_residue');
  const ledger = join(home, 'daemon-processes');
  check(!existsSync(ledger) || !readdirSync(ledger).length, 'provider_residue');
  check(trace().every(([pid]) => !existsSync(`/proc/${pid}`)), 'peer_residue');
  check(!children(process.pid).length, 'child_residue');
  daemon = undefined;
}

async function verifyProject() {
  const { projects } = await rpc(id => client.listProjects(id));
  check(projects.filter(x => x.projectId === projectId && x.projectRootPath === project).length === 1,
    'project_identity');
}
async function active(status) {
  const snapshot = await client.fetchAgent({ agentId, requestId: randomUUID(), timeout: 3000 });
  const agent = snapshot?.agent;
  check(agent?.id === agentId && agent.provider === 'pi' && agent.cwd === project && !agent.archivedAt,
    'snapshot_identity');
  return agent.status === status;
}
const sendRequests = new Set();
async function send(text, messageId) {
  // The SDK filters by its generated requestId. The optional ACK messageId
  // is for queueing; immediate turns carry clientMessageId on the timeline.
  const replies = [];
  const unsubscribe = client.on('send_agent_message_response', m => replies.push(m.payload));
  try {
    await bounded(client.sendAgentMessage(agentId, text, { messageId }), 8000, 'send_timeout');
  } finally { unsubscribe(); }
  const [ack] = replies;
  check(replies.length === 1 && ack.agentId === agentId && ack.accepted && !ack.error &&
    !ack.deliveryStatus && ack.requestId && !sendRequests.has(ack.requestId) &&
    (ack.messageId === undefined || ack.messageId === messageId), 'send_correlation');
  sendRequests.add(ack.requestId);
  await until(() => active('running'), 'missing_running');
}
function events() {
  return stream.map(message => {
    check(message.type === 'agent_stream' && message.payload.agentId === agentId, 'stream_identity');
    return message.payload.event;
  });
}
function validateStream(canceled) {
  const rows = events().filter(e => e.type.startsWith('turn_') || ['assistant_message', 'user_message'].includes(e.item?.type));
  const names = rows.map(e => e.item?.type ?? e.type);
  const expected = ['user_message', 'turn_started', 'assistant_message', 'assistant_message', 'turn_completed'];
  if (canceled) expected.push('user_message', 'turn_started', 'turn_canceled');
  check(isDeepStrictEqual(names, expected), 'stream_order');
  const sequences = stream.filter(m => m.payload.event.type === 'timeline').map(m => m.payload.seq);
  check(isDeepStrictEqual(sequences, canceled ? [1, 2, 3, 4] : [1, 2, 3]), 'stream_sequence');
  check(rows.slice(2, 4).every(e => e.item.messageId === `offline-${process.pid}`), 'delta_identity');
  check(rows[0].item.text === prompt && rows[0].item.clientMessageId === first &&
    rows[2].item.text + rows[3].item.text === reply, 'stream_content');
  check(rows[0].turnId && rows.slice(0, 5).every(e => e.turnId === rows[0].turnId), 'turn_correlation');
  if (canceled) check(rows[5].item.clientMessageId === second && rows[5].item.text === 'hold' &&
    rows[5].turnId && rows[5].turnId !== rows[0].turnId && rows.slice(5).every(e => e.turnId === rows[5].turnId), 'cancel_correlation');
}
async function timeline(canceled) {
  const page = await rpc(requestId => client.fetchAgentTimeline(agentId, {
    direction: 'tail', limit: 100, projection: 'projected', requestId,
  }));
  const rows = page.entries;
  check(page.agentId === agentId && rows.length === (canceled ? 3 : 2), 'history_count');
  check(rows.every((e, i) => Number.isInteger(e.seqStart) && e.seqEnd >= e.seqStart &&
    (!i || rows[i - 1].seqEnd < e.seqStart)), 'history_sequence');
  const ranges = rows.map(row => [row.seqStart, row.seqEnd]);
  check(isDeepStrictEqual(ranges, canceled ? [[1, 1], [2, 3], [4, 4]] : [[1, 1], [2, 3]]), 'projected_ranges');
  check(rows[0].item.type === 'user_message' && rows[0].item.text === prompt &&
    rows[0].item.clientMessageId === first && rows[1].item.type === 'assistant_message' &&
    rows[1].item.text === reply, 'history_content');
  if (canceled) check(rows[2].item.type === 'user_message' && rows[2].item.text === 'hold' &&
    rows[2].item.clientMessageId === second, 'history_cancel');
  return rows;
}
async function inspectLogs(canceled) {
  const info = await cli('inspect', agentId);
  check(info.Id === agentId && info.Provider === 'pi' && info.Status === 'idle' && !info.Archived &&
    info.Cwd === project, 'inspect_mismatch');
  const logs = await cli('logs', agentId, '--tail', '100');
  const expected = [['user_message', prompt], ['assistant_message', reply]];
  if (canceled) expected.push(['user_message', 'hold']);
  check(logs.agentId === agentId && isDeepStrictEqual(logs.items.map(x => [x.type, x.text]), expected), 'logs_mismatch');
  return logs.items;
}
async function readLists() {
  const active = await rpc(requestId => client.fetchAgents({ requestId }));
  const all = await rpc(requestId => client.fetchAgents({ requestId, filter: { includeArchived: true } }));
  const listed = (await cli('ls')).map(x => x.id);
  const complete = (await cli('ls', '--all')).map(x => x.id);
  return { active, all, listed, complete };
}
function validateLists({ active, all, listed, complete }, archived) {
  check(isDeepStrictEqual(complete, [agentId]) && all.entries.length === 1 &&
    all.entries[0].agent.id === agentId, 'list_readback');
  check(isDeepStrictEqual(listed, archived ? [] : [agentId]) &&
    isDeepStrictEqual(active.entries.map(e => e.agent.id), listed), 'active_list');
  check((all.entries[0].agent.archivedAt ?? null) === (archivedAt ?? null), 'archive_readback');
}

async function lists(archived) {
  validateLists(await readLists(), archived);
}

async function journey() {
  await step('official_sdk', async () => {
    const pkg = join(modules, '@getpaseo/client/package.json');
    check(readJSON(pkg).version === '0.21.0', 'sdk_version');
    const require = createRequire(pkg);
    ({ DaemonClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/internal/daemon-client'))));
    ({ WebSocket } = require('ws'));
  });
  const initialFDs = ownedFDs();
  await step('first_ready_status', start);
  await step('official_connection', async () => { serverId = await connect(); });
  await step('project_add_list', async () => {
    mkdirSync(project);
    const added = await rpc(id => client.addProject(project, id));
    projectId = added.project?.projectId;
    check(projectId && added.project.projectRootPath === project, 'project_add');
    await verifyProject();
  });
  await step('offline_agent', async () => {
    const source = { kind: 'directory', projectId, path: project };
    const { workspace } = await rpc(id => client.createWorkspace({ source }, id));
    check(workspace?.id && workspace.projectId === projectId && workspace.workspaceDirectory === project, 'workspace');
    const agent = await client.createAgent({ provider: 'pi', cwd: project, workspaceId: workspace.id,
      title: 'Offline package smoke' });
    agentId = agent.id;
    check(agentId && agent.provider === 'pi' && await active('idle'), 'agent_create');
    await lists(false);
    subscription = client.subscribeAgentTimeline(agentId, message => stream.push(message));
    await subscription.ready;
  });
  await step('send_live_delta', async () => {
    await send(prompt, first);
    await until(() => events().some(e => e.item?.type === 'assistant_message' && e.item.text === 'reply '), 'live_delta');
    check(!events().some(e => /^turn_(completed|failed|canceled)$/.test(e.type)) && await active('running'), 'premature_terminal');
    livePeer();
  });
  await step('terminal_and_history', async () => {
    writeFileSync(signalFile, '', { flag: 'wx' });
    await until(() => events().some(e => e.type === 'turn_completed'), 'missing_terminal');
    await until(() => active('idle'), 'missing_idle');
    validateStream(false);
    await until(() => isDeepStrictEqual(trace().map(x => x[1]), ['message_start', 'message_update', 'message_update',
      'message_end', 'agent_end', 'agent_settled']), 'pi_sequence', 1000);
    await timeline(false);
  });
  await step('cli_inspect_logs', async () => { await inspectLogs(false); });
  await step('stop_running_turn', async () => {
    await send('hold', second);
    await until(() => trace().at(-1)?.[1] === 'hold', 'peer_not_active');
    livePeer();
    const result = await cli('stop', agentId);
    check(result.stoppedCount === 1 && isDeepStrictEqual(result.agentIds, [agentId]), 'stop_ack');
    await until(() => events().some(e => e.type === 'turn_canceled'), 'missing_canceled');
    await until(() => active('idle'), 'stop_not_idle');
    validateStream(true);
    await until(() => trace().every(([pid]) => !existsSync(`/proc/${pid}`)), 'stop_peer_residue');
    await until(() => !children(daemon.pid).length, 'stop_descendant_residue');
    history = await timeline(true);
    logItems = await inspectLogs(true);
  });
  await step('first_shutdown', shutdown);
  await step('same_home_restart', async () => {
    await start();
    check(await connect() === serverId, 'server_identity_changed');
  });
  await step('restored_lists_history', async () => {
    await verifyProject();
    await lists(false);
    check(await active('idle'), 'restart_agent_status');
    check(isDeepStrictEqual(history, await timeline(true)), 'restart_history');
    check(isDeepStrictEqual(logItems, await inspectLogs(true)), 'restart_logs');
  });
  await step('archive_and_lists', async () => {
    const ack = await cli('archive', agentId);
    archivedAt = ack.archivedAt;
    check(ack.agentId === agentId && ack.status === 'archived' && Number.isFinite(Date.parse(archivedAt)), 'archive_ack');
    await lists(true);
    const info = await cli('inspect', agentId);
    check(info.Archived && info.ArchivedAt === archivedAt, 'archive_inspect');
    await verifyProject();
  });
  await step('final_shutdown', shutdown);
  if (mode === 'verify') await step('reject_wrong_home', async () => {
    home = join(root, 'wrong-home');
    mkdirSync(home, { mode: 0o700 });
    await start();
    check(await connect() !== serverId, 'wrong_home_identity');
    const empty = await readLists();
    check(!empty.all.entries.length && !empty.active.entries.length &&
      !empty.listed.length && !empty.complete.length, 'wrong_home_not_empty');
    let rejected = false;
    try { validateLists(empty, true); }
    catch (error) {
      if (!(error instanceof Failure) || error.message !== 'list_readback') throw error;
      rejected = true;
    }
    check(rejected, 'wrong_home_accepted');
    await shutdown();
  });
  await step('driver_resources', async () => {
    await until(() => isDeepStrictEqual(ownedFDs(), initialFDs), 'fd_residue', 1500);
    check(!children(process.pid).length, 'child_residue');
  });
}

let failure;
try { await journey(); }
catch (error) {
  failure = error instanceof Failure ? error.message : 'operation_failed';
  if (client) try { await bounded(client.close(), 1000, 'close_timeout'); } catch {}
  if (daemon?.pid && daemon.exitCode === null && daemon.signalCode === null) {
    daemon.kill('SIGTERM');
    try { await bounded(daemon.done, 2000, 'cleanup_timeout'); }
    catch { daemon.kill('SIGKILL'); await daemon.done; }
  }
}
console.log(JSON.stringify({ success, failure }));
process.exitCode = failure ? 1 : 0;
