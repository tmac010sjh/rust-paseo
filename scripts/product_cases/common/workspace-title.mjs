// File observations and RPC checks for one step. Only the supervisor sees the
// two opaque continuity digests; it removes them before producing a report.
import {lstatSync, readFileSync} from 'node:fs';
import {join} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';

const home = join(process.cwd(), '.paseo');
const cwd = join(process.cwd(), 'work');
const initial = '2025-01-20T00:00:00.000Z';

function file(name, hash) {
  const path = join(home, 'projects', `${name}.json`);
  let stat;
  try { stat = lstatSync(path, {bigint: true}); }
  catch (error) {
    if (error.code === 'ENOENT') return {stamp: 'absent', mode: null, data: null};
    throw error;
  }
  if (!stat.isFile() || stat.nlink !== 1n || stat.size > 65536n) throw new Error('unsafe workspace registry');
  const bytes = readFileSync(path);
  const {dev, ino, mode, mtimeNs, ctimeNs} = stat;
  const stamp = [dev, ino, mode, mtimeNs, ctimeNs, hash(bytes)].join(':');
  let data;
  try { data = JSON.parse(bytes); } catch { data = {invalid: hash(bytes)}; }
  return {stamp, ino, mode: Number(mode & 0o7777n), data};
}

function state(hash) {
  const project = file('projects', hash);
  const space = file('workspaces', hash);
  const updated = space.data?.[0]?.updatedAt;
  const time = typeof updated === 'string' ? Date.parse(updated) : NaN;
  const valid = Number.isFinite(time) && new Date(time).toISOString() === updated;
  // Literal symbols supplied by a peer are not a match for real paths/times.
  function normalize(value) {
    return JSON.parse(JSON.stringify(value, (key, v) => {
      if (v === '$fixture/work' || v === '$saved') return {invalidSymbol: v};
      if (['cwd', 'workspaceDirectory', 'projectRootPath'].includes(key) && v === cwd) return '$fixture/work';
      if (key === 'updatedAt' && valid && v === updated && v !== initial) return '$saved';
      return v;
    }));
  }
  const disk = normalize({mode: space.mode, data: space.data});
  return {project, space, updated, time, valid, normalize, disk, link: hash(`${project.stamp}|${space.stamp}`)};
}

export function workspaceStep(c, trace, wire, hash, jsonHash, watch) {
  const {request, response, before, after} = c.workspace;
  const read = request.type === 'fetch_workspaces_request';
  const writes = c.method === 'setWorkspaceTitle' && !c.negative;
  const owned = c.watch && (c.watch.open || c.watch.release || response.type === 'rpc_error');
  const start = state(hash);
  let started, returned, rejected = false;
  return {
    async run(client) {
      if (c.scenario === 'watch-retry' && start.time === Date.now()) await delay(2);
      started = Date.now();
      if (owned) {
        returned = await watch.invoke(client);
        return;
      }
      try {
        returned = read ? await client.fetchWorkspaces({requestId: request.requestId}) :
          await client.setWorkspaceTitle(request.workspaceId, request.title, request.requestId);
        if (watch) await watch.delivered();
      } catch (error) {
        if (!c.negative || error.name !== 'Error' || error.message !== response.payload.error) throw error;
        rejected = true;
      }
    },
    evidence() {
      const finished = Date.now();
      const end = state(hash);
      const unchanged = start.space.stamp === end.space.stamp;
      const replaced = start.space.ino !== undefined && end.space.ino !== undefined &&
        start.space.ino !== end.space.ino;
      const replies = c.watch?.event ? [c.watch.event, response] : [response];
      const expectedTrace = [{direction: 'in', message: request},
        ...replies.map(message => ({direction: 'out', message}))];
      const normalize = value => watch ? watch.normalize(end.normalize(value)) : end.normalize(value);
      const observed = normalize({trace, wire});
      const result = c.watch?.release || response.type === 'rpc_error' ? returned === true :
        c.negative ? rejected : returned !== undefined &&
        jsonHash(normalize(returned)) === jsonHash(read ? response.payload : {title: response.payload.title});
      const subscription = watch?.evidence(end.normalize, jsonHash);
      const summary = {
        before_sha256: jsonHash(start.disk),
        change: unchanged ? 'same' : replaced ? 'replaced' : 'other',
        project_unchanged: start.project.stamp === end.project.stamp,
        timestamp_format: end.valid ? 'millis' :
          typeof end.updated === 'string' && Number.isFinite(end.time) && /\.\d{4,9}Z$/.test(end.updated) ? 'submillis' : 'other',
        timestamp_ok: start.valid && end.valid && (writes ?
          started <= end.time && end.time <= finished && start.time <= end.time &&
          (c.scenario !== 'watch-retry' || start.time < end.time) : start.updated === end.updated),
        wire: jsonHash(observed.wire) === jsonHash(replies),
        sdk: jsonHash(observed.trace) === jsonHash(expectedTrace),
        result,
      };
      const ok = (!subscription || subscription.ok) && summary.project_unchanged &&
        summary.timestamp_ok && summary.wire && summary.sdk && result &&
        summary.change === (writes ? 'replaced' : 'same') &&
        summary.before_sha256 === jsonHash({mode: 0o600, data: [before]}) &&
        jsonHash(end.disk) === jsonHash({mode: 0o600, data: [after]});
      return {summary, ok, watch: subscription?.summary, disk: end.disk, trace: jsonHash(observed),
        fingerprints: [start.link, end.link]};
    },
  };
}
