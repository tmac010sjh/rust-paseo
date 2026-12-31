#!/usr/bin/env node
// Short-lived v0.21 upstream oracle. The Python parent owns the temp root and
// terminates this worker; this process never loads production configuration.
import assert from 'node:assert/strict';
import { appendFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

const [upstreamRaw, homeRaw, readyRaw, failureRaw, mode] = process.argv.slice(2);
const rootRaw = process.env.PASEO_PARITY_ROOT;
const safeLabel = (value) => typeof value === 'string' && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(value) ? value : null;
let instance;
try {
  assert(upstreamRaw && homeRaw && readyRaw && failureRaw && rootRaw);
  const root = path.resolve(rootRaw);
  const home = path.resolve(homeRaw);
  const ready = path.resolve(readyRaw);
  const failure = path.resolve(failureRaw);
  const isUnderRoot = (candidate) => candidate.startsWith(`${root}${path.sep}`);
  assert(isUnderRoot(home) && isUnderRoot(ready) && isUnderRoot(failure));
  assert(home !== path.resolve(os.homedir(), '.paseo'));
  const upstream = path.resolve(upstreamRaw);
  const serverPackagePath = path.join(upstream, 'server', 'package.json');
  const serverPackage = JSON.parse(await readFile(serverPackagePath, 'utf8'));
  assert.equal(serverPackage.version, '0.21.0');

  const load = (relativePath) => import(pathToFileURL(path.join(upstream, 'server', 'dist', 'server', 'server', relativePath)).href);
  const [{ createTestPaseoDaemon }, { createTestAgentClients }] = await Promise.all([
    load('test-utils/paseo-daemon.js'),
    load('test-utils/fake-agent-client.js'),
  ]);
  const staticDir = path.join(home, 'static');
  await mkdir(staticDir, { recursive: true, mode: 0o700 });
  const auditArchive = mode === '--publish-archive';
  const auditTerminals = mode === '--publish-terminals';
  const auditScripts = mode === '--publish-scripts';
  const auditUsage = mode === '--publish-usage' || mode === '--empty-usage';
  const audit = new Map([
    ['--publish-archive', ['archive-methods', ['fetch_agents_request', 'fetch_agent_request', 'archive_agent_request']]],
    ['--publish-hosts', ['host-methods', ['hosts.list.request']]],
    ['--publish-terminals', ['terminal-methods', ['list_terminals_request']]],
    ['--publish-scripts', ['script-methods', ['fetch_workspaces_request', 'workspace.script.list.request']]],
    ['--publish-usage', ['usage-methods', ['usage.list_reports.request']]],
    ['--empty-usage', ['usage-methods', ['usage.list_reports.request', 'provider.usage.list.request']]],
  ]).get(mode);
  let logger;
  if (audit) {
    // The test daemon accepts a Pino instance. Intercept calls *before* Pino
    // renders anything, including for child loggers. Never forward raw args.
    const pino = createRequire(serverPackagePath)('pino');
    const journal = path.join(root, audit[0]);
    const allowed = new Set(audit[1]);
    await writeFile(journal, '', { mode: 0o600, flag: 'wx' });
    if (auditScripts || auditUsage) {
      // Validate before recording: never persist a raw envelope, opaque cursor or requestId.
      const Controller = auditScripts ? (await load('session.js')).Session :
        (await load('session/usage/usage-session.js')).UsageSession;
      // Only the CLI needs a witness for individual replies: the direct probe
      // already sees the frames. Keep the correlation ID in this worker only.
      const pending = mode === '--publish-usage' ? new WeakMap() : null;
      if (pending) {
        const { Session } = await load('session.js');
        const emit = Session.prototype.emit;
        assert.equal(typeof emit, 'function');
        Session.prototype.emit = function (msg) {
          if (msg.type.startsWith('usage.')) {
            const requestId = pending.get(this.usageSession);
            try {
              const { type, payload: { error } } = msg;
              assert(requestId && type === 'usage.list_reports.response');
              assert([null, 'Unknown agent: ', 'Unknown agent: rp5l-absent', 'Unknown agent: rp5l-other'].includes(error));
              assert.deepEqual(msg, { type, payload: { requestId, error } });
              pending.delete(this.usageSession);
              appendFileSync(journal, `${JSON.stringify({ type, error })}\n`);
            } catch {
              appendFileSync(journal, 'unexpected\n');
              throw new Error('Unreviewed usage reply');
            }
          }
          return emit.call(this, msg);
        };
      }
      const watch = (handler, method, project) => {
        const original = Controller.prototype[handler];
        assert.equal(typeof original, 'function');
        Controller.prototype[handler] = function (msg, ...rest) {
          const { type, requestId, ...fields } = msg;
          let safe;
          try {
            assert(type === method && typeof requestId === 'string' && requestId.length > 0);
            assert(allowed.has(method));
            if (auditUsage) {
              // The upstream test loader has no builtins. Never allow a real source,
              // agent cache or account report to enter discovery or a refresh.
              const registry = this.options.runtime.usageSources;
              for (const name of ['sources', 'known', 'byAgent', 'byTarget', 'cache', 'pending']) {
                assert.equal(registry[name].size, 0);
              }
            }
            safe = project(fields);
            assert.deepEqual(fields, safe);
            if (pending) {
              assert(!pending.has(this));
              pending.set(this, requestId);
            }
          } catch {
            appendFileSync(journal, 'unexpected\n');
            throw new Error('Unreviewed list query');
          }
          appendFileSync(journal, `${JSON.stringify(safe)}\n`);
          return original.call(this, msg, ...rest);
        };
      };
      if (auditUsage) {
        watch('handleLegacyList', 'provider.usage.list.request', () => ({}));
        watch('handleListReports', 'usage.list_reports.request', (fields) => {
          const { forceRefresh, agentId, reportIds, ...extra } = fields;
          assert(!Object.keys(extra).length && [undefined, false].includes(forceRefresh));
          assert([undefined, '', 'rp5l-absent', 'rp5l-other'].includes(agentId));
          if (reportIds !== undefined) {
            assert(Array.isArray(reportIds) && reportIds.length <= 2);
            assert(reportIds.every(id => ['', 'rp5l-report', 'rp5l-other'].includes(id)));
          }
          return fields;
        });
      } else {
        watch('handleFetchWorkspacesRequest', 'fetch_workspaces_request', () => ({
          sort: [{ key: 'project_id', direction: 'asc' }], page: { limit: 200 },
        }));
        watch('handleWorkspaceScriptListRequest', 'workspace.script.list.request', ({ workspaceId }) => {
          assert(['A1', 'A2', 'B1', 'BG', 'AR', 'rp5l-absent'].includes(workspaceId));
          return { workspaceId };
        });
      }
    }
    if (auditTerminals) {
      // Only this disposable process. Pino reports the method but not its filters.
      // Observe the real handler's arguments, never the credential or request ID.
      const { TerminalSessionController } = await load('../terminal/terminal-session-controller.js');
      const original = TerminalSessionController.prototype.handleListTerminalsRequest;
      assert.equal(typeof original, 'function');
      TerminalSessionController.prototype.handleListTerminalsRequest = function (msg, ...rest) {
        const { type, cwd, workspaceId, requestId, ...extra } = msg;
        const project = path.join(root, 'project');
        if (!allowed.has(type) || typeof requestId !== 'string' || !requestId || Object.keys(extra).length ||
            ![undefined, project, '.', '', 'rp5l-absent'].includes(cwd) ||
            ![undefined, '', 'rp5l-workspace'].includes(workspaceId)) {
          appendFileSync(journal, 'unexpected\n');
          throw new Error('Unreviewed terminal list query');
        }
        const filters = { cwd: cwd === project ? '<project>' : cwd, workspaceId };
        appendFileSync(journal, `${JSON.stringify(filters)}\n`);
        return original.call(this, msg, ...rest);
      };
    }
    logger = pino({ level: 'trace', hooks: {
      logMethod([fields, message]) {
        if (message !== 'agent.session.inbound') return;
        const method = fields?.messageType;
        appendFileSync(journal, allowed.has(method) ? `${method}\n` : 'unexpected\n');
        // v0.21 session.js logs inbound before dispatch. The empty directory
        // suites allow no other RPC even if a future CLI skips its lookup.
        if (!auditArchive && !allowed.has(method)) throw new Error('Non-list audit request');
      },
    }});
  }
  instance = await createTestPaseoDaemon({
    logger,
    paseoHomeRoot: home,
    staticDir,
    cleanup: false,
    listen: '127.0.0.1',
    listenPort: 0,
    relayEnabled: false,
    hostnames: [],
    mcpEnabled: false,
    pluginsEnabled: false,
    agentClients: createTestAgentClients({}),
    providerCatalogRefreshTimeoutMs: 1000,
  });
  assert(Number.isInteger(instance.port) && instance.port > 0 && instance.port !== 6767);
  const address = `127.0.0.1:${instance.port}`;
  if (mode === '--seed-timeline') {
    // Only the parent's fixed closed record. No createAgent, resume or turn.
    const { parseStoredAgentRecord } = await load('agent/agent-storage.js');
    const { agent, entries } = JSON.parse(await readFile(path.join(root, 'timeline-seed.json'), 'utf8'));
    assert.equal(agent.id, '00000000-0000-4000-8000-000000005027');
    assert.equal(agent.cwd, path.join(root, 'project'));
    assert.equal(agent.lastStatus, 'closed');
    assert.equal(agent.resumeOnStartup, false);
    assert.equal(entries.length, 8);
    const { agentManager, agentStorage } = instance.daemon;
    await agentStorage.upsert(parseStoredAgentRecord(agent));
    const scope = { agentId: agent.id };
    await agentManager.timeline.create(scope);
    await agentManager.timeline.append(scope, entries);
    assert(await agentManager.hasStoredHistory(agent.id));
    assert(!agentManager.getAgent(agent.id));
  }
  const listIds = ['1', '2', '3'].map(n => `${n}0000000-0000-4000-8000-000000005032`);
  if (mode === '--seed-lists') {
    // Store inert histories only. A fresh process will discover them on restart.
    const { parseStoredAgentRecord } = await load('agent/agent-storage.js');
    const { agentManager, agentStorage } = instance.daemon;
    const seeds = JSON.parse(await readFile(path.join(root, 'list-seed.json'), 'utf8'));
    assert.deepEqual(seeds.map(row => row.agent.id), listIds);
    for (const { agent, entries } of seeds) {
      assert.equal(agent.cwd, path.join(root, 'project'));
      assert.equal(agent.lastStatus, 'closed');
      assert.equal(agent.resumeOnStartup, false);
      assert.equal(entries.length, 8);
      await agentStorage.upsert(parseStoredAgentRecord(agent));
      const scope = { agentId: agent.id };
      await agentManager.timeline.create(scope);
      await agentManager.timeline.append(scope, entries);
      assert(await agentManager.hasStoredHistory(agent.id));
    }
  }
  let release;
  if (mode === '--publish-cli' || mode === '--publish-lists' || (audit && mode !== '--empty-usage')) {
    // The upstream test helper has no supervisor. Publish this process's real
    // ephemeral listener via the official PID API for --home discovery.
    assert.equal(instance.paseoHome, path.join(home, '.paseo'));
    const lock = await load('pid-lock.js');
    await lock.acquirePidLock(instance.paseoHome, address);
    const stopHeartbeat = lock.startPidLockHeartbeat(instance.paseoHome);
    release = async () => {
      stopHeartbeat();
      await lock.releasePidLock(instance.paseoHome);
    };
  }
  await writeFile(ready, JSON.stringify({ event: 'listening', address, pid: process.pid }), { mode: 0o600, flag: 'wx' });
  await new Promise((resolve) => {
    process.once('SIGTERM', resolve);
    process.once('SIGINT', resolve);
    process.stdin.once('end', resolve);
    process.stdin.resume();
  });
  process.stdin.destroy();
  if (mode === '--seed-timeline') assert(!instance.daemon.agentManager.getAgent('00000000-0000-4000-8000-000000005027'));
  if (mode === '--seed-lists' || mode === '--publish-lists' || auditArchive) {
    for (const id of listIds) assert(!instance.daemon.agentManager.getAgent(id));
  }
  await release?.();
  await instance.close();
} catch (error) {
  await instance?.close().catch(() => undefined);
  if (failureRaw && rootRaw) {
    const root = path.resolve(rootRaw);
    const failure = path.resolve(failureRaw);
    if (failure.startsWith(`${root}${path.sep}`)) {
      await writeFile(failure, JSON.stringify({ kind: safeLabel(error?.name) ?? 'Error', code: safeLabel(error?.code) }), { mode: 0o600 }).catch(() => undefined);
    }
  }
  process.exitCode = 1;
}
