import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { assertEndpoint, CompatFailure, normalize } from './harness.mjs';

export const corpus = JSON.parse(await readFile(new URL('../fixtures/node_compat/v0.18.2.json', import.meta.url), 'utf8'));
const clone = (value) => structuredClone(value);
const pageInfo = { nextCursor: null, prevCursor: null, hasMore: false };

// This is deliberately a finite, in-memory protocol fixture, not a Node daemon.
// There is no Provider, filesystem repository operation or agent subprocess here.
export async function startOracle(reference, sandbox, options = {}) {
  const materialize = (value) => normalize(clone(value), [['<sandbox>', sandbox.root]]);
  const state = {
    project: materialize(corpus.project), workspace: materialize(corpus.workspace),
    agent: null, timeline: [], projects: [], workspaces: [], creation: null,
    seen: [], errors: [], sent: [],
  };
  state.projects.push(state.project);
  state.workspaces.push(state.workspace);
  const placement = {
    projectKey: state.project.projectKey, projectName: state.project.projectDisplayName,
    workspaceName: state.workspace.name,
    checkout: {
      cwd: path.join(sandbox.root, 'project'), isGit: false, currentBranch: null,
      remoteUrl: null, isPaseoOwnedWorktree: false, mainRepoRoot: null,
    },
  };
  const append = (type, text) => {
    const seq = state.timeline.length + 1;
    state.timeline.push({
      provider: 'pi', item: { type, text }, timestamp: corpus.timestamp,
      seqStart: seq, seqEnd: seq, sourceSeqRanges: [{ startSeq: seq, endSeq: seq }], collapsed: [],
    });
  };
  const seedAgent = (config = {}) => {
    state.agent = { ...materialize(corpus.agent), cwd: config.cwd ?? path.join(sandbox.root, 'project') };
    state.timeline = [];
    append('user_message', corpus.prompt);
    append('assistant_message', corpus.reply);
    return clone(state.agent);
  };
  if (options.seedAgent) seedAgent();

  const server = new reference.ws.WebSocketServer({ host: '127.0.0.1', port: 0, path: '/ws', maxPayload: 1024 * 1024 });
  await once(server, 'listening');
  let endpoint;
  try {
    endpoint = assertEndpoint(`127.0.0.1:${server.address().port}`);
  } catch (error) {
    await new Promise((resolve) => server.close(resolve));
    throw error;
  }
  const timers = new Set();
  function send(socket, frame, { validate = true } = {}) {
    if (validate) reference.protocol.WSOutboundMessageSchema.parse(frame);
    state.sent.push(frame.type === 'session' ? frame.message.type : frame.type);
    if (socket.readyState === reference.ws.WebSocket.OPEN) socket.send(JSON.stringify(frame));
  }
  function session(socket, type, payload) {
    const frame = { type: 'session', message: { type, payload } };
    // Validate before scheduling so the fixture itself cannot silently emit malformed data.
    reference.protocol.WSOutboundMessageSchema.parse(frame);
    const delay = options.delayFor?.(type, payload) ?? 0;
    if (delay > 0) {
      const timer = setTimeout(() => { timers.delete(timer); send(socket, frame); }, delay);
      timers.add(timer);
    } else send(socket, frame);
  }
  function rpcError(socket, message, code = 'FIXTURE_ERROR') {
    session(socket, 'rpc_error', {
      requestId: message.requestId, requestType: message.type, error: 'Oracle rejected the request', code,
    });
  }
  server.on('connection', (socket) => {
    let greeted = false;
    socket.on('error', () => { state.errors.push('SOCKET_ERROR'); });
    socket.on('message', (data) => {
      try {
        const frame = JSON.parse(data.toString());
        reference.protocol.WSInboundMessageSchema.parse(frame);
        if (frame.type === 'ping') { send(socket, { type: 'pong' }); return; }
        if (frame.type === 'hello') {
          state.seen.push({ type: 'hello', protocolVersion: frame.protocolVersion, clientType: frame.clientType });
          if (options.rejectHello) {
            send(socket, { type: 'hello.rejected', reason: options.rejectHello, accepts: ['password'] });
            return;
          }
          greeted = true;
          session(socket, 'status', {
            status: 'server_info', serverId: 'compat-oracle', version: corpus.baselineVersion,
            protocolVersion: 1, hostname: 'compat-oracle',
            features: { daemonStatusRpc: true, creationLifecycle: options.creationLifecycle === true, workspaceMultiplicity: true },
          });
          return;
        }
        assert(greeted, 'session requires hello');
        assert.equal(frame.type, 'session');
        const message = frame.message;
        state.seen.push(clone(message));
        if (options.failType === message.type) { rpcError(socket, message); return; }
        if (options.dropType === message.type) return;
        if (options.disconnectType === message.type) { socket.terminate(); return; }
        if (options.malformedType === message.type) {
          send(socket, {
            type: 'session', message: { type: 'fetch_agent_response', payload: { requestId: message.requestId } },
          }, { validate: false });
          return;
        }
        if (options.wrongIdType === message.type) {
          // Emit a valid-looking unrelated response before the real one.
          session(socket, 'project.list.response', { requestId: 'unrelated-request', projects: [] });
        }
        const respond = (type, payload) => session(socket, type, { requestId: message.requestId, ...payload });
        const agentId = message.agentId;
        const found = state.agent && state.agent.id === agentId;
        switch (message.type) {
          case 'ping':
            respond('pong', { clientSentAt: message.clientSentAt, serverReceivedAt: 1, serverSentAt: 1 });
            break;
          case 'daemon.get_status.request':
            respond('daemon.get_status.response', {
              serverId: 'compat-oracle', version: corpus.baselineVersion, pid: 12345,
              nodePath: '<oracle-runtime>', startedAt: corpus.timestamp, listen: endpoint, providers: [], relay: null,
            });
            break;
          case 'project.list.request':
            respond('project.list.response', { projects: clone(state.projects) });
            break;
          case 'project.add.request': {
            const project = { ...state.project, projectId: 'project-added', projectKey: 'project-added', projectRootPath: message.cwd };
            state.projects.push(project);
            respond('project.add.response', { project, error: null });
            break;
          }
          case 'project.remove.request': {
            state.projects = state.projects.filter((project) => project.projectId !== message.projectId);
            const removedWorkspaceIds = state.workspaces.filter((workspace) => workspace.projectId === message.projectId).map((workspace) => workspace.id);
            state.workspaces = state.workspaces.filter((workspace) => workspace.projectId !== message.projectId);
            respond('project.remove.response', { projectId: message.projectId, accepted: true, removedWorkspaceIds, error: null });
            break;
          }
          case 'workspace.create.request': {
            // Fixed agent-less fixture for delayed/lost workspace response tests.
            // This does not provision a directory or stand in for the live daemon.
            assert.equal(message.source.kind, 'directory');
            assert.equal(message.agent, undefined);
            const workspace = clone(state.workspace);
            const creation = options.creationLifecycle ? {
              kind: 'workspace', idempotencyKey: message.idempotencyKey, revision: 1,
              phase: 'completed', workspaceId: workspace.id, agentId: null, workspace, error: null,
            } : undefined;
            respond('workspace.create.response', { workspace, setupTerminalId: null, error: null, ...(creation ? { creation } : {}) });
            break;
          }
          case 'fetch_workspaces_request':
            respond('fetch_workspaces_response', { entries: clone(state.workspaces), emptyProjects: [], pageInfo });
            break;
          case 'archive_workspace_request':
            state.workspaces = state.workspaces.filter((workspace) => workspace.id !== message.workspaceId);
            respond('archive_workspace_response', { workspaceId: message.workspaceId, archivedAt: corpus.timestamp, error: null });
            break;
          case 'agent.create.request': {
            assert.equal(options.creationLifecycle, true, 'modern creation requires advertised feature');
            assert.equal(message.subscribe, true);
            assert.equal(typeof message.idempotencyKey, 'string');
            const failed = options.creationFailure === true;
            const agent = failed ? null : seedAgent(message.config);
            const phases = failed ? ['accepted', 'failed'] : ['accepted', 'agent_ready', 'prompt_started', 'completed'];
            const snapshots = phases.map((phase, index) => ({
              kind: 'agent', idempotencyKey: message.idempotencyKey, revision: index + 1, phase,
              workspaceId: state.workspace.id, agentId: agent?.id ?? null,
              ...(agent && index > 0 ? { agent: clone(agent) } : {}),
              error: phase === 'failed' ? 'Oracle creation failed' : null,
              ...(phase === 'failed' ? { errorCode: 'FIXTURE_CREATION_FAILED', failedStage: 'agent' } : {}),
            }));
            if (options.creationNoise) {
              // Valid wire messages that must not advance this operation's observer.
              session(socket, 'agent.create.update', { ...snapshots[0], idempotencyKey: 'unrelated-creation' });
            }
            for (const snapshot of snapshots) {
              state.creation = snapshot;
              session(socket, 'agent.create.update', snapshot);
              if (options.creationNoise && snapshot.revision === 2) {
                session(socket, 'agent.create.update', snapshots[0]);
                session(socket, 'agent.create.update', snapshot);
              }
            }
            respond('agent.create.response', { agent, error: state.creation.error, creation: clone(state.creation) });
            break;
          }
          case 'create_agent_request': {
            assert.notEqual(options.creationLifecycle, true, 'modern SDK must not fall back to legacy creation');
            const agent = seedAgent(message.config);
            respond('status', { status: 'agent_created', agentId: agent.id, agent });
            break;
          }
          case 'fetch_agent_request':
            respond('fetch_agent_response', { agent: found ? clone(state.agent) : null, project: found ? placement : null, error: null });
            break;
          case 'fetch_agents_request': {
            const include = state.agent && (!state.agent.archivedAt || message.filter?.includeArchived);
            respond('fetch_agents_response', { entries: include ? [{ agent: clone(state.agent), project: placement }] : [], pageInfo });
            break;
          }
          case 'fetch_agent_timeline_request':
            respond('fetch_agent_timeline_response', {
              agentId, agent: found ? clone(state.agent) : null, direction: message.direction ?? 'tail',
              projection: message.projection ?? 'projected', epoch: 'oracle-epoch', reset: false, staleCursor: false, gap: false,
              window: { minSeq: 1, maxSeq: state.timeline.length, nextSeq: state.timeline.length + 1 },
              startCursor: null, endCursor: null, hasOlder: false, hasNewer: false,
              entries: found ? clone(state.timeline.slice(-(message.limit ?? 100))) : [], error: found ? null : 'Agent not found',
            });
            break;
          case 'send_agent_message_request':
            if (found) { append('user_message', message.text); state.agent.status = 'running'; }
            respond('send_agent_message_response', { agentId, accepted: Boolean(found), error: found ? null : 'Agent not found' });
            break;
          case 'cancel_agent_request':
            if (found) state.agent.status = 'idle';
            respond('cancel_agent_response', { agentId, agent: found ? clone(state.agent) : null, error: found ? null : 'Agent not found' });
            break;
          case 'archive_agent_request':
            if (!found) { rpcError(socket, message, 'AGENT_NOT_FOUND'); break; }
            state.agent.archivedAt = corpus.timestamp;
            respond('agent_archived', { agentId, archivedAt: corpus.timestamp });
            break;
          default:
            rpcError(socket, message, 'UNSUPPORTED_FIXTURE_REQUEST');
        }
      } catch {
        state.errors.push('FIXTURE_PROTOCOL_ERROR');
        socket.close(1002, 'Fixture protocol failure');
      }
    });
  });
  return {
    endpoint, state, seedAgent,
    async close() {
      for (const timer of timers) clearTimeout(timer);
      timers.clear();
      for (const socket of server.clients) socket.terminate();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

export async function connectClient(reference, endpoint, overrides = {}) {
  assertEndpoint(endpoint);
  const client = reference.client.createHostClient(endpoint, {
    clientId: 'node-compat-oracle', clientType: 'cli', connectTimeoutMs: 1500,
    reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
    ...overrides,
  });
  try {
    await client.connect();
    return client;
  } catch (error) {
    await client.close();
    throw error;
  }
}

export function assertOracleHealthy(oracle) {
  if (oracle.state.errors.length) {
    throw new CompatFailure('FIXTURE_PROTOCOL_ERROR', 'Oracle saw invalid wire data');
  }
}
