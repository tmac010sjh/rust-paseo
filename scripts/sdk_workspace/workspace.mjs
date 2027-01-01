// Only run as verify.mjs's isolated IPC child. Never log SDK objects or frames.
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { isAbsolute, join } from 'node:path';
import { pathToFileURL } from 'node:url';

const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
const root = process.cwd();
const slots = ['A', 'B'].map(slot => ({ slot, placements: [], path: join(root, slot, 'same') }));
const report = { sdk: '0.21.0', connections: [], openProject: { opened: 0, unsupported: 0 }, firstDeviation: null };
let serverId, client, session, operation = 'sdk', target;

// Compare unmodified data. Only fixture paths, enums and short fingerprints leave the child.
function summary(value) {
  if (value === undefined) return 'missing';
  if (value === null || typeof value === 'boolean' || typeof value === 'number') return value;
  const repo = slots.find(s => s.path === value);
  if (repo) return `${repo.slot}/same`;
  if (['git', 'non_git', 'directory', 'local_checkout', 'checkout', 'worktree', 'same',
    'fixture-A', 'fixture-B', 'connected', 'disconnected', 'disposed', 'UNSUPPORTED_REQUEST',
    'INVALID_REQUEST', 'INTERNAL_ERROR', 'NOT_FOUND', 'CONFLICT', 'invalid_response', 'ENOENT',
    'DaemonRpcError', 'DaemonConnectionError', 'TypeError', 'Error'].includes(value)) return value;
  return typeof value === 'string' ? '#' + createHash('sha256').update(value).digest('hex').slice(0, 12) : typeof value;
}

function deviation(field, expected, actual) {
  return { phase: session?.phase ?? 'setup', operation, target, request: session?.requests, field, expected, actual };
}
class Mismatch extends Error {
  constructor(detail) { super(); this.detail = detail; }
}
function requireValue(ok, field, expected, actual) {
  if (!ok) throw new Mismatch(deviation(field, expected, actual));
}
function fields(row, expected, prefix = '') {
  requireValue(row != null, 'row', 'present', 'missing');
  for (const [field, wanted] of Object.entries(expected)) {
    if (row[field] !== wanted) throw new Mismatch(deviation(prefix + field, summary(wanted), summary(row[field])));
  }
}
function identity(value, field, others) {
  requireValue(typeof value === 'string' && value.trim(), field, 'non-empty ID', summary(value));
  requireValue(!others.includes(value), field, 'distinct ID', summary(value));
  return value;
}

async function bounded(name, run) {
  operation = name;
  let timer;
  try {
    return await Promise.race([run(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Mismatch(deviation('deadline', 'reply within 6s', 'timeout'))), 6000);
    })]);
  } finally { clearTimeout(timer); }
}

async function rpc(name, run) {
  const id = `${session.clientId}-${++session.requests}`;
  const result = await bounded(name, () => run(id));
  // fetchWorkspace unwraps the envelope and checks the requestId inside the SDK.
  if (name !== 'fetchWorkspace') fields(result, { requestId: id });
  return result;
}

async function register(repo) {
  const { project, error } = await rpc('addProject', id => client.addProject(repo.path, id));
  fields({ error }, { error: null });
  if (!repo.project) {
    const projectId = identity(project?.projectId, 'projectId', slots.map(s => s.project?.projectId));
    repo.project = { projectId, projectRootPath: repo.path, projectKind: 'git', projectDisplayName: 'same' };
    if (project.projectKey !== undefined) {
      repo.key = identity(project.projectKey, 'projectKey', slots.map(s => s.key));
      if (isAbsolute(repo.key)) fields(project, { projectKey: repo.path });
    }
  }
  fields(project, { ...repo.project, projectKey: repo.key });
}

async function directory(repo) {
  const source = { kind: 'directory', path: repo.path };
  // The v0.21 CreationClient generates a fresh key on every unkeyed call.
  // Each create is independent. Only openProject selects the oldest active row.
  if (!repo.workspace) source.projectId = repo.project.projectId;
  const result = await rpc('createWorkspace', id => client.createWorkspace({ source }, id));
  fields(result, { error: null });
  requireValue(result.agent == null, 'agent', 'absent', 'present');
  const row = result.workspace;
  const id = identity(row?.id, 'id', slots.flatMap(s => s.placements.map(p => p.id)));
  requireValue(['local_checkout', 'checkout'].includes(row.workspaceKind), 'workspaceKind', 'checkout', summary(row.workspaceKind));
  const placement = { ...repo.project, id, workspaceDirectory: repo.path, workspaceKind: row.workspaceKind };
  fields(row, placement);
  fields(result.creation, { phase: 'completed', workspaceId: id });
  const key = identity(result.creation.idempotencyKey, 'key', slots.flatMap(s => s.keys ?? []));
  (repo.keys ??= []).push(key);
  repo.placements.push(placement);
  repo.workspace ??= placement;
}

// Cross a real connection boundary so the client's in-memory deduplication
// cannot stand in for a durable daemon receipt. Check the count afterwards.
async function replay(repo) {
  target = repo.slot;
  const source = { kind: 'directory', path: repo.path, projectId: repo.project.projectId };
  const idempotencyKey = repo.keys[0];
  const result = await rpc('replayWorkspace', id => client.createWorkspace({ source, idempotencyKey }, id));
  fields(result, { error: null });
  fields(result.creation, { phase: 'completed', workspaceId: repo.workspace.id, idempotencyKey });
  fields(result.workspace, repo.workspace);
  await snapshot(repo);
}

// openProject is a separate v0.21 API, not an alias for createWorkspace.
async function openProject(repo) {
  let requestId;
  try {
    const result = await rpc('openProject', id => {
      requestId = id;
      return client.openProject(repo.path, id);
    });
    fields(result, { error: null });
    fields(result.workspace, repo.workspace);
    report.openProject.opened++;
  } catch (error) {
    if (error.name !== 'DaemonRpcError' || error.code !== 'UNSUPPORTED_REQUEST' ||
        error.requestType !== 'open_project_request' || error.requestId !== requestId) throw error;
    report.firstDeviation ??= deviation('rpc', 'open_project_response', error.code);
    report.openProject.unsupported++;
  }
  requireValue(!report.openProject.opened || !report.openProject.unsupported,
    'support', 'consistent', 'changed between calls');
}

function rows(label, values, repos) {
  requireValue(values.length === repos.length, `${label}.length`, repos.length, values.length);
  for (const repo of repos) {
    const row = values.find(r => r.projectRootPath === repo.path);
    requireValue(row, `${label}.projectRootPath`, summary(repo.path), values.map(r => summary(r.projectRootPath)));
    fields(row, { ...repo.project, projectKey: repo.key }, `${label}.${repo.slot}.`);
  }
}
async function snapshot(selected) {
  const repos = selected ? [selected] : slots.filter(s => s.project);
  if (!selected) {
    const { projects } = await rpc('listProjects', id => client.listProjects(id));
    rows('projects', projects, repos);
  }
  const filter = selected ? { projectId: selected.project.projectId } : undefined;
  const page = await rpc('fetchWorkspaces', requestId => client.fetchWorkspaces({ filter, requestId }));
  fields(page.pageInfo, { hasMore: false, nextCursor: null, prevCursor: null });
  if (page.pageInfo.totalCount !== undefined) fields(page.pageInfo, { totalCount: page.entries.length });
  const placements = repos.flatMap(s => s.placements);
  requireValue(page.entries.length === placements.length, 'entries.length', placements.length, page.entries.length);
  for (const placement of placements) {
    fields(page.entries.find(row => row.id === placement.id), placement, 'entries.');
  }
  rows('emptyProjects', page.emptyProjects, repos.filter(s => !s.workspace));
  return { projects: repos.length, workspaces: page.entries.length };
}
async function inspect(repo) {
  target = repo.slot;
  await snapshot(repo);
  for (const placement of repo.placements) {
    const row = await rpc('fetchWorkspace', requestId => client.fetchWorkspace(placement.id, { requestId }));
    fields(row, placement);
  }
  const status = await rpc('getCheckoutStatus', requestId => client.getCheckoutStatus(repo.workspace.workspaceDirectory, { requestId }));
  fields(status, { cwd: repo.path, isGit: true, repoRoot: repo.path, currentBranch: `fixture-${repo.slot}` });
}

async function run() {
  requireValue(process.send && /^\/tmp\/rp-8j-[a-zA-Z0-9]{6}$/.test(root) &&
    process.env.PASEO_HOME === join(root, 'daemon'), 'sandbox', 'private', 'invalid');
  let [{ port }] = await once(process, 'message');
  fields(JSON.parse(await readFile(manifest, 'utf8')), { name: '@getpaseo/client', version: report.sdk });
  const entry = createRequire(manifest).resolve('@getpaseo/client/node');
  const { createHostClient } = await import(pathToFileURL(entry));
  const [a, b] = slots;
  for (const [phase, order] of [['initial', [a, b, a, a]], ['reconnect', [b, a]], ['restart', [a, b, b]]]) {
    target = undefined;
    operation = 'connect';
    const clientId = `rp8j-${phase}`;
    session = { phase, daemon: phase === 'restart' ? 2 : 1, port, clientId, states: [], requests: 0, selected: [] };
    report.connections.push(session);
    requireValue(Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767, 'port', 'private', 'invalid');
    const token = (await readFile(join(root, 'daemon/local-credential'), 'utf8')).trim();
    requireValue(/^[\w-]{43}$/.test(token), 'credential', 'temporary', 'invalid');
    client = createHostClient(`127.0.0.1:${port}`, {
      clientId, clientType: 'cli', localCredential: () => token, connectTimeoutMs: 4000,
      reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    const dropped = Promise.withResolvers();
    const detach = client.subscribeConnectionStatus(({ status }) => {
      session.states.push(status);
      if (status === 'disconnected') dropped.resolve();
    });
    await bounded('connect', () => client.connect());
    fields(client.getConnectionState(), { status: 'connected' });
    const info = client.getLastServerInfoMessage();
    serverId ??= identity(info?.serverId, 'serverId', []);
    fields(info, { serverId });

    // No add/create/open calls may repair the registry before these reads.
    session.beforeWrites = await snapshot();
    if (phase === 'initial') {
      for (const repo of slots) {
        target = repo.slot;
        await register(repo);
        await snapshot();
      }
    } else {
      for (const repo of slots) await inspect(repo);
      for (const repo of slots) await replay(repo);
    }
    for (const repo of order) {
      target = repo.slot;
      await register(repo);
      await directory(repo);
      await openProject(repo);
      await inspect(repo);
      await snapshot();
      session.selected.push(repo.slot);
    }
    target = undefined;
    fields(client.getConnectionState(), { status: 'connected' });
    if (phase === 'reconnect') {
      // Keep this connection alive until the supervisor terminates the first daemon.
      const next = once(process, 'message');
      process.send({ restart: true, firstDeviation: report.firstDeviation });
      [{ port }] = await next;
      await bounded('daemon-disconnect', () => dropped.promise);
      fields(client.getConnectionState(), { status: 'disconnected' });
    }
    await bounded('close', () => client.close());
    fields(client.getConnectionState(), { status: 'disposed' });
    detach();
    client = null;
  }
  report.openProject.compatible = report.openProject.unsupported === 0;
  report.persistent = { serverId: summary(serverId), projects: slots.map(repo => {
    const { id, ...placement } = repo.workspace;
    return { slot: repo.slot, projectKey: summary(repo.key), workspaceId: summary(id),
      ...Object.fromEntries(Object.entries(placement).map(([k, v]) => [k, summary(v)])) };
  }) };
  report.created = slots.flatMap(s => s.placements).length;
  requireValue(report.created === 9, 'uniqueCreations', 9, report.created);
  report.identityVerified = true;
}

try { await run(); }
catch (error) {
  report.identityVerified = false;
  report.failure = error instanceof Mismatch ? error.detail : deviation('result', 'success', summary(error.code ?? error.name));
  report.firstDeviation ??= report.failure;
  try { await bounded('close', () => client?.close()); } catch { /* preserve the original failure */ }
}
process.send(report, () => process.exit(report.identityVerified ? 0 : 1));
