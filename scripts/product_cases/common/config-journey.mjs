// State lives in the daemon's private config.json, not in the test process.
import assert from 'node:assert/strict';
import {lstatSync, readFileSync, renameSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {isDeepStrictEqual} from 'node:util';

const path = join(process.env.PASEO_HOME, 'config.json');

function diskConfig() {
  const stat = lstatSync(path, {bigint: true, throwIfNoEntry: false});
  if (!stat) return {problem: 'missing'};
  if (!stat.isFile()) return {problem: 'invalid'};
  try {
    return {mode: Number(stat.mode & 0o777n), data: JSON.parse(readFileSync(path, 'utf8'))};
  } catch (error) {
    if (error instanceof SyntaxError) return {problem: 'invalid'};
    throw error;
  }
}

function checkDisk(initial, enabled) {
  const data = structuredClone(initial);
  data.daemon.autoArchiveAfterMerge = enabled;
  assert.deepEqual(diskConfig(), {mode: 0o600, data});
}

export function editConfig(c) {
  // One external editor, not an SDK write. Never repair missing fields or
  // silently reset drift in the running peer's config.
  assert.equal(c.journey, 'config-reload');
  checkDisk(c.initial, c.edit.from);
  const {data} = diskConfig();
  data.daemon.autoArchiveAfterMerge = c.edit.to;
  const tmp = path + '.editor';
  writeFileSync(tmp, JSON.stringify(data) + '\n', {mode: 0o600, flag: 'wx'});
  renameSync(tmp, path);
  checkDisk(c.initial, c.edit.to);
}

function expectedFlag(c) {
  return c.expect.disk === 'invalid' ? 'false' : c.expect.disk === 'true';
}

export function stamp() {
  const file = lstatSync(path, {bigint: true, throwIfNoEntry: false});
  return file && {ino: file.ino, mtimeNs: file.mtimeNs, size: file.size};
}

function flag(value) {
  if (value === undefined) return 'missing';
  return typeof value === 'boolean' ? String(value) : 'invalid';
}

const reloadType = 'daemon.config.reload.request';
const invalidMessage = `[Config] Invalid config in ${path}:\n  - daemon.autoArchiveAfterMerge: Invalid input: expected boolean, received string`;

const appliedPaths = {
  unchanged: [],
  applied: ['daemon.autoArchiveAfterMerge'],
  // 0.18.2 bootstrap and file reload have different injection defaults.
  'applied-with-mcp': ['daemon.autoArchiveAfterMerge', 'daemon.mcp.injectIntoAgents'],
};

function reloadPayload(requestId, kind) {
  assert.ok(Object.hasOwn(appliedPaths, kind));
  return {requestId, appliedPaths: appliedPaths[kind],
    restartRequiredPaths: [], overrideControlledPaths: []};
}

function reloadResult(wire, id) {
  if (wire.length === 0) return 'no-reply';
  if (wire.length !== 1) return 'other';
  const message = wire[0];
  if (message?.type === 'daemon.config.reload.response') {
    for (const kind of Object.keys(appliedPaths)) {
      if (isDeepStrictEqual(message.payload, reloadPayload(id, kind))) return kind;
    }
  }
  if (message?.type === 'rpc_error' && isDeepStrictEqual(message.payload, {requestId: id,
    requestType: reloadType, code: 'handler_error', error: invalidMessage})) return 'invalid-flag';
  return 'other';
}

export function configEvidence(c, trace, wire, before) {
  const disk = diskConfig();
  const sdk = trace.filter(t => t.direction === 'out').map(t => t.message);
  const configs = messages => messages.filter(m =>
    ['get_daemon_config_response', 'set_daemon_config_response'].includes(m?.type))
    .map(m => m.payload?.config);
  const values = messages => configs(messages).map(c => flag(c?.autoArchiveAfterMerge));
  const keys = messages => messages.map(m => [m?.type, m?.payload?.requestId]);
  const aligned = isDeepStrictEqual(keys(sdk), keys(wire)) && wire.every(m =>
    m?.type !== 'status' || (!Object.hasOwn(m, 'requestId') && m.payload &&
      !Object.hasOwn(m.payload, 'requestId') && m.payload.status === 'daemon_config_changed' &&
      isDeepStrictEqual(m.payload.config, configs(wire)[0])));
  const inject = messages => configs(messages).map(c => flag(c?.mcp?.injectIntoAgents));
  return {disk, summary: {responses: values(sdk), wire: values(wire), aligned,
    ...(c.expect.inject ? {inject: {sdk: inject(sdk), wire: inject(wire)}} : {}),
    ...(c.method === 'reloadDaemonConfig' ? {reload: reloadResult(wire, 'rp13b-' + c.scenario)} : {}),
    relay: configs(wire).map(c => flag(c?.relay?.enabled)),
    disk: disk.problem ?? flag(disk.data?.daemon?.autoArchiveAfterMerge),
    unchanged: isDeepStrictEqual(stamp(), before)}};
}

function checkResponse(result, requestId, enabled) {
  assert.equal(result.requestId, requestId);
  assert.equal(result.config.autoArchiveAfterMerge, enabled);
  assert.equal(result.config.relay?.enabled, false);
}

export async function configJourney(client, c, trace) {
  const id = 'rp13b-' + c.scenario;
  if (c.method === 'getDaemonConfig') {
    const read = await client.getDaemonConfig(id);
    checkResponse(read, id, c.expect.responses[0] === 'true');
    if (c.expect.inject) assert.equal(flag(read.config.mcp?.injectIntoAgents), c.expect.inject.sdk[0]);
    checkDisk(c.initial, expectedFlag(c));
    return;
  }
  if (c.method === 'reloadDaemonConfig') {
    let rejection;
    try {
      const result = await client.reloadDaemonConfig(id);
      assert.deepEqual(result, reloadPayload(id, c.expect.reload));
    } catch (err) {
      if (!c.negative || err.name !== 'DaemonRpcError') throw err;
      rejection = err;
    }
    if (c.negative) {
      assert.equal(rejection?.requestId, id);
      assert.equal(rejection.requestType, reloadType);
      assert.equal(rejection.code, 'handler_error');
      assert.equal(rejection.userMessage, invalidMessage);
    }
    checkDisk(c.initial, expectedFlag(c));
    return;
  }
  if (c.method === 'patchDaemonConfig') {
    const set = await client.patchDaemonConfig({autoArchiveAfterMerge: true}, id);
    checkResponse(set, id, true);
    checkDisk(c.initial, true);
    return;
  }
  assert.equal(c.scenario, 'config-change-release');
  const handle = client.observeEvents(['status.daemon_config_changed']);
  const ready = await handle.ready;
  assert.ok(handle.subscriptionId && handle.subscriptionId === ready.subscriptionId);
  const on = await client.patchDaemonConfig({autoArchiveAfterMerge: true}, id + '-on');
  checkResponse(on, id + '-on', true);
  checkDisk(c.initial, true);
  await handle.release();
  assert.equal(handle.subscriptionId, null);
  const off = await client.patchDaemonConfig({autoArchiveAfterMerge: false}, id + '-off');
  checkResponse(off, id + '-off', false);
  // Read barrier after release and a second real mutation, not a sleep.
  const read = await client.getDaemonConfig(id + '-verify');
  checkResponse(read, id + '-verify', false);
  checkDisk(c.initial, false);
  const updates = trace.filter(t => t.message.type === 'status');
  assert.equal(updates.length, 1);
  const event = updates[0].message;
  assert.equal(event.payload.status, 'daemon_config_changed');
  assert.ok(!('requestId' in event) && !('requestId' in event.payload));
  assert.deepEqual(event.payload.config, on.config);
  assert.equal(trace.indexOf(updates[0]), 3); // subscribe, ack, patch, event, ack
  assert.equal(trace[4].message.type, 'set_daemon_config_response');
  assert.equal(trace[5].message.subscriptionId, ready.subscriptionId);
  assert.equal(trace[6].message.payload.subscriptionId, ready.subscriptionId);
}
