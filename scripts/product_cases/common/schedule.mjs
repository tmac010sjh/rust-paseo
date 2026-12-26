// Only fixed completed records are loaded. No creation, dispatch or real provider.
import {lstatSync, readFileSync, readdirSync} from 'node:fs';
import {join} from 'node:path';
import {isDeepStrictEqual as equal} from 'node:util';

const dir = join(process.cwd(), '.paseo', 'schedules');
const task = 'z-done', control = 'a-keep', initial = '2025-01-08T00:00:00.000Z';

function capture(hash, jsonHash) {
  if (!lstatSync(dir).isDirectory()) throw Error('unsafe schedule directory');
  const files = {}, marks = {}, disk = {};
  let exact = true;
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    const s = lstatSync(path, {bigint: true});
    if (![task + '.json', control + '.json'].includes(name) || !s.isFile() || s.nlink !== 1n || s.size > 16384n)
      throw Error('unsafe schedule file');
    const id = name.slice(0, -5);
    const bytes = readFileSync(path);
    const {dev, ino, mode, mtimeNs, ctimeNs} = s;
    marks[id] = [dev, ino, mode, mtimeNs, ctimeNs, hash(bytes)].join(':');
    let data;
    try { data = JSON.parse(bytes); } catch { data = {invalid: hash(bytes)}; }
    exact &&= bytes.equals(Buffer.from(JSON.stringify(data, null, 2)));
    files[id] = {data, bytes};
    disk[id] = {mode: Number(mode & 0o7777n), bytes: hash(bytes)};
  }
  const updated = files[task]?.data?.updatedAt;
  const time = typeof updated === 'string' ? Date.parse(updated) : NaN;
  const iso = Number.isFinite(time) && new Date(time).toISOString() === updated;
  const normalize = value => JSON.parse(JSON.stringify(value, function(key, v) {
    if (v === '$edit') return {invalidSymbol: true};
    if (key === 'updatedAt' && this.id === task && iso && v === updated && updated !== initial) return '$edit';
    return v;
  }));
  if (iso && updated !== initial) {
    // First check every byte, including field order. Preserve unexpected raw bytes on failure.
    const {data, bytes} = files[task];
    if (bytes.equals(Buffer.from(JSON.stringify(data, null, 2)))) {
      disk[task].bytes = hash(JSON.stringify(normalize(data), null, 2));
    }
  }
  if (updated === '$edit') exact = false;
  return {marks, link: jsonHash(marks), disk: jsonHash(disk), exact, time, iso, updated, normalize};
}

function change(a, b) {
  if (a === b) return 'same';
  if (a && !b) return 'removed';
  if (a && b && a.split(':')[1] !== b.split(':')[1]) return 'replaced';
  return 'other';
}

function invoke(client, method, request) {
  const {requestId, scheduleId: id, type, ...patch} = request;
  switch (method) {
    case 'scheduleList': return client.scheduleList(requestId);
    case 'scheduleInspect': return client.scheduleInspect({id, requestId});
    case 'scheduleLogs': return client.scheduleLogs({id, requestId});
    case 'schedulePause': return client.schedulePause({id, requestId});
    case 'scheduleResume': return client.scheduleResume({id, requestId});
    case 'scheduleUpdate': return client.scheduleUpdate({id, requestId, ...patch});
    case 'scheduleDelete': return client.scheduleDelete({id, requestId});
    default: throw Error('unreviewed schedule action');
  }
}

export async function scheduleStep(client, c, trace, wire, registered, hash, jsonHash) {
  const {request, response, change: want} = c.schedule;
  const before = capture(hash, jsonHash);
  const start = Date.now();
  let returned, rejected = false, timer;
  try {
    returned = await Promise.race([invoke(client, c.method, request), new Promise((_, reject) => {
      timer = setTimeout(() => reject(Error('schedule deadline')), 5000);
    })]);
  } catch (e) {
    const p = response.payload;
    rejected = c.negative && e.name === 'DaemonRpcError' && e.code === p.code && e.requestId === p.requestId &&
      e.requestType === p.requestType && e.userMessage === p.error &&
      e.message === p.error + ' requestType=' + p.requestType + ' code=' + p.code;
  } finally { clearTimeout(timer); }
  const finish = Date.now();
  const after = capture(hash, jsonHash);
  const clean = after.normalize({trace, wire});
  const expected = [{direction: 'in', message: request}, {direction: 'out', message: response}];
  const summary = {
    change: change(before.marks[task], after.marks[task]), before_sha256: before.disk,
    exact_bytes: before.exact && after.exact,
    control_unchanged: !!after.marks[control] && after.marks[control] === before.marks[control],
    timestamp_ok: want === 'replaced' ? after.iso && start <= after.time && after.time <= finish :
      want === 'removed' ? !after.marks[task] : before.updated === after.updated,
    wire: equal(clean.wire, [response]), sdk: equal(clean.trace, expected),
    result: c.negative ? rejected : returned !== undefined && equal(after.normalize(returned), response.payload),
  };
  const correlated = summary.wire && summary.sdk;
  const ok = client.isConnected && correlated && summary.result && summary.exact_bytes && summary.control_unchanged &&
    summary.timestamp_ok && summary.change === want && before.disk === c.schedule.start && after.disk === c.schedule.end;
  const sequence = trace.map(({direction, message}) => {
    const key = direction + ':' + message.type;
    return registered.has(key) ? key : direction + ':unknown';
  });
  const requests = trace.filter(t => t.direction === 'in').length;
  return {case_id: c.case_id, observation: {outcome: ok ? 'ok' : 'assertion', correlated, sequence,
    assertion_ok: ok, success: ok && !c.negative, schedule: summary, fingerprints: [before.link, after.link],
    trace_sha256: jsonHash(clean), disk_sha256: after.disk, requests, received: trace.length - requests}};
}
