import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { constants } from 'node:fs';
import { access, mkdir, readFile, stat, writeFile } from 'node:fs/promises';
import path from 'node:path';
import {
  CompatFailure, assertEndpoint, check, makeSandbox, runCli, runProcess, withinDeadline,
} from './harness.mjs';
import { connectClient } from './oracle.mjs';
import { fetchWorkspaceRecords } from './wire.mjs';

// Reusable foreground lifecycle adapter. Child diagnostics are counted but never published.
export async function startManagedDaemon(command, args, {
  sandbox, readyTimeoutMs = 10000, shutdownTimeoutMs = 2000, maxBytes = 1024 * 1024,
} = {}) {
  assert(sandbox?.root && sandbox?.env, 'Daemon adapter requires an isolated sandbox');
  const child = spawn(command, args, {
    cwd: path.join(sandbox.root, 'project'), env: sandbox.env, shell: false,
    detached: process.platform !== 'win32', stdio: ['ignore', 'pipe', 'pipe'],
  });
  let failure;
  let exited = false;
  let ready = false;
  let buffered = Buffer.alloc(0);
  let byteCount = 0;
  let stopPromise;
  let resolveReady;
  let rejectReady;
  let resolveClosed;
  const listening = new Promise((resolve, reject) => { resolveReady = resolve; rejectReady = reject; });
  const closed = new Promise((resolve) => { resolveClosed = resolve; });
  function signal(name) {
    if (exited || !child.pid) return;
    try {
      if (process.platform === 'win32') child.kill(name);
      else process.kill(-child.pid, name);
    } catch (error) {
      if (error.code !== 'ESRCH') failure ??= new CompatFailure('CLEANUP_FAILED', 'Could not terminate test daemon');
    }
  }
  function fail(code, message) {
    failure ??= new CompatFailure(code, message);
    rejectReady(failure);
    // Also bound cleanup for failures after readiness, before the caller checks health.
    void stop();
  }
  const readyTimer = setTimeout(() => fail('DAEMON_READY_TIMEOUT', 'Test daemon did not become ready'), readyTimeoutMs);
  const consume = (isStdout) => (chunk) => {
    byteCount += chunk.length;
    if (byteCount > maxBytes) {
      fail('OUTPUT_LIMIT', 'Test daemon exceeded its output limit');
      return;
    }
    if (!isStdout || ready || failure) return;
    buffered = Buffer.concat([buffered, chunk]);
    const newline = buffered.indexOf(10);
    if (newline < 0) return;
    try {
      const frame = JSON.parse(buffered.subarray(0, newline).toString('utf8'));
      if (frame?.event !== 'listening' || Object.keys(frame).sort().join(',') !== 'address,event') {
        throw new CompatFailure('DAEMON_INVALID_READY', 'Test daemon emitted an invalid readiness record');
      }
      const endpoint = assertEndpoint(frame.address);
      buffered = Buffer.alloc(0);
      ready = true;
      clearTimeout(readyTimer);
      resolveReady(endpoint);
    } catch (error) {
      fail(error instanceof CompatFailure ? error.code : 'DAEMON_INVALID_READY', 'Test daemon emitted an invalid readiness record');
    }
  };
  child.stdout.on('data', consume(true));
  child.stderr.on('data', consume(false));
  child.once('error', () => fail('SPAWN_FAILED', 'Could not start test daemon'));
  child.once('close', (code, exitSignal) => {
    exited = true;
    clearTimeout(readyTimer);
    if (!ready) fail('DAEMON_EARLY_EXIT', 'Test daemon exited before readiness');
    resolveClosed({ code, signal: exitSignal });
  });
  function stop() {
    stopPromise ??= (async () => {
      clearTimeout(readyTimer);
      signal('SIGTERM');
      const timer = setTimeout(() => signal('SIGKILL'), shutdownTimeoutMs);
      try { return await closed; }
      finally { clearTimeout(timer); }
    })();
    return stopPromise;
  }
  try {
    const endpoint = await listening;
    return {
      endpoint, pid: child.pid,
      assertHealthy() {
        if (failure) throw failure;
        if (exited) throw new CompatFailure('DAEMON_EXITED', 'Test daemon exited unexpectedly');
      },
      async close() {
        const result = await stop();
        if (failure) throw failure;
        if (result.code !== 0 || result.signal !== null) {
          throw new CompatFailure('DAEMON_SHUTDOWN_FAILED', 'Test daemon did not shut down cleanly');
        }
      },
    };
  } catch (error) {
    await stop();
    throw error;
  }
}

export async function startRustDaemon(binary, sandbox, extraArgs = []) {
  if (!path.isAbsolute(binary)) throw new CompatFailure('INVALID_DAEMON', 'Rust Daemon requires an absolute executable path');
  await access(binary, constants.X_OK);
  const daemon = await startManagedDaemon(binary, [
    '--home', sandbox.env.PASEO_HOME, '--listen', '127.0.0.1:0', '--worker-threads', '2', ...extraArgs,
  ], { sandbox });
  try {
    const credentialPath = path.join(sandbox.env.PASEO_HOME, 'local-credential');
    const credential = (await readFile(credentialPath, 'utf8')).trim();
    if (!/^[A-Za-z0-9_-]{43}$/.test(credential) || ((await stat(credentialPath)).mode & 0o077)) {
      throw new CompatFailure('DAEMON_CREDENTIAL_INVALID', 'Test daemon credential must be valid and private');
    }
    return { ...daemon, clientOptions: { localCredential: () => credential } };
  } catch {
    try { await daemon.close(); } catch { /* Preserve the sanitized credential failure. */ }
    throw new CompatFailure('DAEMON_CREDENTIAL_INVALID', 'Could not load private test daemon credential');
  }
}

export async function exerciseDaemonSmoke(reference, report, binary) {
  report.scope = 'daemon-smoke';
  report.adapters = [];
  report.compatibilityGaps = [];
  const sandbox = await makeSandbox();
  let daemon;
  let client;
  let workspaceMultiplicity = false;
  try {
    await check(report, 'rust-daemon.isolated-project', async () => {
      // A nested empty directory would inherit the enclosing worktree's Git root.
      const result = await runProcess('git', ['init', '--initial-branch=compat'], { sandbox });
      assert.equal(result.code, 0);
    });
    daemon = await check(report, 'rust-daemon.start', () => startRustDaemon(binary, sandbox));
    await check(report, 'rust-daemon.auth-required', async () => {
      await assert.rejects(connectClient(reference, daemon.endpoint), (error) => error.reason === 'password_required');
    });
    await check(report, 'rust-daemon.auth-incorrect', async () => {
      const credential = daemon.clientOptions.localCredential();
      const wrong = `${credential[0] === 'A' ? 'B' : 'A'}${credential.slice(1)}`;
      await assert.rejects(connectClient(reference, daemon.endpoint, { localCredential: () => wrong }),
        (error) => error.reason === 'incorrect_password');
    });
    await check(report, 'node-client-to-rust.hello', async () => {
      client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
      const info = client.getLastServerInfoMessage();
      workspaceMultiplicity = info.features?.workspaceMultiplicity === true;
      assert.equal(info.protocolVersion, 1);
      assert.equal(typeof info.serverId, 'string');
      assert(info.serverId.length > 0);
      report.daemonVersion = info.version;
      for (const feature of ['daemonStatusRpc', 'workspaceMultiplicity', 'creationLifecycle']) {
        if (info.features?.[feature] !== true) report.compatibilityGaps.push({ code: 'FEATURE_UNAVAILABLE', feature });
      }
      return client;
    });
    await check(report, 'node-client-to-rust.status', async () => {
      const requestId = 'compat-real-status-before-restart';
      const status = await withinDeadline(client.getDaemonStatus({ requestId, includeProviders: false, timeout: 1500 }));
      const info = client.getLastServerInfoMessage();
      assert.equal(status.requestId, requestId);
      assert.equal(status.serverId, info.serverId);
      assert.equal(status.version, info.version);
      assert.equal(status.pid, daemon.pid);
      assert(path.isAbsolute(status.nodePath));
      assert(Number.isFinite(Date.parse(status.startedAt)));
      assert.deepEqual(status.providers, []);
      assert.equal(status.relay, null);
      assert.deepEqual(status.terminalCleanupUnconfirmed, []);
      if (status.listen === null) report.compatibilityGaps.push({ code: 'NATIVE_STATUS_LISTEN_UNAVAILABLE' });
      else assert.equal(status.listen, daemon.endpoint);
    });
    await check(report, 'node-client-to-rust.ping', async () => {
      const pong = await withinDeadline(client.ping({ requestId: 'compat-real-ping' }));
      assert.equal(pong.requestId, 'compat-real-ping');
      assert.equal(typeof pong.serverReceivedAt, 'number');
    });
    await check(report, 'node-client-to-rust.empty-projects', async () => {
      assert.deepEqual((await withinDeadline(client.listProjects())).projects, []);
    });
    const project = await check(report, 'node-client-to-rust.project-create', async () => {
      const added = await withinDeadline(client.addProject(path.join(sandbox.root, 'project')));
      assert.equal(added.error, null);
      assert.equal(added.project.projectRootPath, path.join(sandbox.root, 'project'));
      const projects = (await withinDeadline(client.listProjects())).projects;
      assert.equal(projects.length, 1);
      assert.deepEqual(projects[0], added.project);
      return added.project;
    });
    const workspace = await check(report, 'node-client-to-rust.workspace-create', async () => {
      const workspaceDirectory = path.join(sandbox.root, 'project', 'compat-workspace');
      await mkdir(workspaceDirectory);
      const created = await withinDeadline(client.createWorkspace({
        source: { kind: 'directory', path: workspaceDirectory, projectId: project.projectId },
        title: 'compatibility smoke workspace',
      }));
      assert.equal(created.error, null);
      assert.equal(created.workspace.projectId, project.projectId);
      assert.equal(created.workspace.workspaceDirectory, workspaceDirectory);
      assert.equal(typeof created.workspace.id, 'string');
      assert(created.workspace.id.length > 0);
      assert.equal(created.agent, undefined);
      return created.workspace;
    });
    const workspaceDescriptor = await check(report, 'wire-to-rust.workspace-created', async () => {
      report.adapters.push('read-only schema-validated workspace WS probe (bypasses SDK legacy Agent fallback)');
      const result = await fetchWorkspaceRecords(reference, daemon.endpoint, daemon.clientOptions);
      assert.equal(result.entries.length, 1);
      const descriptor = result.entries[0];
      assert.equal(descriptor.id, workspace.id);
      assert.equal(descriptor.projectId, project.projectId);
      assert.equal(descriptor.workspaceDirectory, workspace.workspaceDirectory);
      assert.equal(descriptor.name, 'compatibility smoke workspace');
      assert.deepEqual(result.emptyProjects, []);
      return descriptor;
    });
    await check(report, 'node-client-to-rust.inspect-missing', async () => {
      assert.equal(await withinDeadline(client.fetchAgent('missing-compat-agent')), null);
    });
    await check(report, 'node-client-to-rust.restart-persistence', async () => {
      const originalServerId = client.getLastServerInfoMessage().serverId;
      const originalPid = daemon.pid;
      await client.close();
      client = null;
      await daemon.close();
      daemon = null;
      daemon = await startRustDaemon(binary, sandbox);
      assert.notEqual(daemon.pid, originalPid);
      client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
      const info = client.getLastServerInfoMessage();
      assert.equal(info.serverId, originalServerId);
      const projects = (await withinDeadline(client.listProjects())).projects;
      assert.deepEqual(projects, [project]);
      const workspaces = await withinDeadline(client.fetchWorkspaces());
      if (workspaceMultiplicity) {
        assert.equal(workspaces.entries.length, 1);
        assert.equal(workspaces.entries[0].id, workspace.id);
      } else {
        // Strict SDK fallback is agent-backed and cannot reconstruct an empty workspace.
        assert.deepEqual(workspaces.entries, []);
      }
      daemon.assertHealthy();
    });
    await check(report, 'wire-to-rust.workspace-restart-persistence', async () => {
      const result = await fetchWorkspaceRecords(reference, daemon.endpoint, daemon.clientOptions);
      assert.deepEqual(result.entries, [workspaceDescriptor]);
      assert.deepEqual(result.emptyProjects, []);
    });
    await check(report, 'rust-daemon.cli-discovery-adapter', async () => {
      const discoveryPath = path.join(sandbox.env.PASEO_HOME, 'paseo.pid');
      try {
        await access(discoveryPath);
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
        report.compatibilityGaps.push({ code: 'NATIVE_CLI_DISCOVERY_UNAVAILABLE' });
        await writeFile(discoveryPath, `${JSON.stringify({ pid: daemon.pid, listen: daemon.endpoint })}\n`, { mode: 0o600, flag: 'wx' });
        report.adapters.push('test-owned local CLI discovery record (paseo.pid)');
      }
    });
    const restartedStatus = await check(report, 'node-client-to-rust.status-after-restart', async () => {
      const requestId = 'compat-real-status-after-restart';
      const status = await withinDeadline(client.getDaemonStatus({ requestId, timeout: 1500 }));
      const info = client.getLastServerInfoMessage();
      assert.equal(status.requestId, requestId);
      assert.equal(status.serverId, info.serverId);
      assert.equal(status.version, info.version);
      assert.equal(status.pid, daemon.pid);
      assert.equal(status.listen, daemon.endpoint);
      assert(path.isAbsolute(status.nodePath));
      assert(Number.isFinite(Date.parse(status.startedAt)));
      assert.equal(status.relay, null);
      assert.deepEqual(status.terminalCleanupUnconfirmed, []);
      assert.deepEqual(status.providers.map((entry) => entry.provider).sort(), ['antigravity', 'claude', 'codex', 'pi']);
      for (const entry of status.providers) {
        assert.equal(typeof entry.available, 'boolean');
        if (entry.available) assert.equal(entry.error, null);
        else assert.equal(typeof entry.error, 'string');
      }
      return status;
    });
    await check(report, 'node-cli-to-rust.status', async () => {
      const result = await runCli(reference, daemon.endpoint, ['status'], sandbox);
      assert.equal(result.code, 0);
      assert.equal(result.channel, 'stdout');
      assert.deepEqual(result.data, {
        host: daemon.endpoint,
        serverId: restartedStatus.serverId,
        daemonVersion: restartedStatus.version,
        workerPid: daemon.pid,
        daemonNode: restartedStatus.nodePath,
        providers: restartedStatus.providers,
        relay: restartedStatus.relay,
        connectedDaemon: 'reachable',
      });
    });
    await check(report, 'node-cli-to-rust.project-list', async () => {
      const result = await runCli(reference, daemon.endpoint, ['project', 'ls'], sandbox);
      assert.equal(result.code, 0);
      assert.equal(result.data.length, 1);
      assert.equal(result.data[0].projectId, project.projectId);
      assert.equal(result.data[0].path, path.join(sandbox.root, 'project'));
    });
    await check(report, 'node-cli-to-rust.agent-list', async () => {
      const result = await runCli(reference, daemon.endpoint, ['ls'], sandbox);
      assert.equal(result.code, 0);
      assert.deepEqual(result.data, []);
    });
    await check(report, 'node-cli-to-rust.workspace-list', async () => {
      const result = await runCli(reference, daemon.endpoint, ['workspace', 'ls'], sandbox);
      assert.equal(result.code, 0);
      if (workspaceMultiplicity) {
        assert.equal(result.data.length, 1);
        assert.equal(result.data[0].workspaceId, workspace.id);
        assert.equal(result.data[0].cwd, workspace.workspaceDirectory);
      } else {
        // The official client falls back to agents when this capability is absent;
        // a workspace created without an Agent is consequently invisible to this CLI view.
        assert.deepEqual(result.data, []);
        report.compatibilityGaps.push({ code: 'WORKSPACE_MULTIPLICITY_HIDES_EMPTY_WORKSPACE' });
      }
    });
    await check(report, 'node-cli-to-rust.workspace-archive', async () => {
      const result = await runCli(reference, daemon.endpoint, ['workspace', 'archive', workspace.id], sandbox);
      assert.equal(result.code, 0);
      assert.equal(result.data.workspaceId, workspace.id);
      assert.equal(result.data.status, 'archived');
      const listed = await runCli(reference, daemon.endpoint, ['workspace', 'ls'], sandbox);
      assert.equal(listed.code, 0);
      assert.deepEqual(listed.data, []);
    });
    await check(report, 'wire-to-rust.workspace-archive-effect', async () => {
      const result = await fetchWorkspaceRecords(reference, daemon.endpoint, daemon.clientOptions);
      assert.deepEqual(result.entries, []);
      assert.deepEqual(result.emptyProjects, [project]);
    });
    await check(report, 'node-cli-to-rust.inspect-missing', async () => {
      const result = await runCli(reference, daemon.endpoint, ['inspect', 'missing-compat-agent'], sandbox);
      assert.equal(result.code, 1);
      assert.equal(result.channel, 'stderr');
      assert.equal(result.data.error.code, 'AGENT_NOT_FOUND');
    });
    await check(report, 'node-cli-to-rust.project-delete', async () => {
      const result = await runCli(reference, daemon.endpoint, ['project', 'delete', project.projectId], sandbox);
      assert.equal(result.code, 0);
      assert.equal(result.data.projectId, project.projectId);
      assert.deepEqual((await withinDeadline(client.listProjects())).projects, []);
    });
    await check(report, 'rust-daemon.healthy', () => daemon.assertHealthy());
  } finally {
    try { await client?.close(); }
    finally {
      try {
        if (daemon) await check(report, 'rust-daemon.shutdown', () => daemon.close());
      } finally {
        await check(report, 'rust-daemon.sandbox-cleanup', async () => {
          await sandbox.cleanup();
          await assert.rejects(access(sandbox.root), { code: 'ENOENT' });
        });
      }
    }
  }
}
