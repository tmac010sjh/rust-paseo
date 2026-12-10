#!/usr/bin/env node
import assert from 'node:assert/strict';
import { access, readFile } from 'node:fs/promises';
import { constants } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  BASELINE, ROOT, CompatFailure, check, compareJson, loadReference, makeSandbox,
  newReport, normalize, normalizeCli, runCli, withinDeadline, writeReport,
} from './node_compat/harness.mjs';
import { assertOracleHealthy, connectClient, corpus, startOracle } from './node_compat/oracle.mjs';
import { exerciseDaemonSmoke } from './node_compat/daemon.mjs';
import { exerciseLiveSdk, exerciseLiveCli, resolveBinaries } from './node_compat/integration.mjs';
import { exerciseProtectedRelay } from './node_compat/relay.mjs';

const GOLDEN_PATH = 'tests/fixtures/node_compat/cli-golden.json';

export async function exerciseClient(reference, report) {
  const sandbox = await makeSandbox();
  let oracle;
  let client;
  try {
    oracle = await startOracle(reference, sandbox);
    client = await check(report, 'node-client.hello', async () => {
      const connected = await connectClient(reference, oracle.endpoint);
      assert.equal(connected.getLastServerInfoMessage().serverId, 'compat-oracle');
      return connected;
    });
    await check(report, 'node-client.status', async () => {
      const status = await client.getDaemonStatus({ timeout: 1500 });
      assert.equal(status.version, BASELINE);
      assert.equal(status.listen, oracle.endpoint);
    });
    await check(report, 'node-client.project', async () => {
      const added = await client.addProject(path.join(sandbox.root, 'project'));
      assert.equal(added.project.projectId, 'project-added');
      assert.equal((await client.listProjects()).projects.length, 2);
      await client.removeProject(added.project.projectId);
      assert.equal((await client.listProjects()).projects.length, 1);
    });
    await check(report, 'node-client.workspace', async () => {
      assert.equal((await client.fetchWorkspaces()).entries[0].id, corpus.workspace.id);
    });
    const agent = await check(report, 'node-client.create', async () => {
      const created = await withinDeadline(client.createAgent({
        provider: 'pi', cwd: path.join(sandbox.root, 'project'), initialPrompt: corpus.prompt,
      }));
      assert.equal(created.id, corpus.agentId);
      assert(oracle.state.seen.some((message) => message.type === 'create_agent_request' && message.initialPrompt === corpus.prompt));
      return created;
    });
    await check(report, 'node-client.inspect', async () => {
      assert.equal((await client.fetchAgent(agent.id)).agent.id, agent.id);
    });
    await check(report, 'node-client.logs', async () => {
      const timeline = await client.fetchAgentTimeline(agent.id, { limit: 10, timeout: 1500 });
      assert.deepEqual(timeline.entries.map((entry) => entry.item.text), [corpus.prompt, corpus.reply]);
    });
    await check(report, 'node-client.send', async () => {
      await client.sendMessage(agent.id, corpus.prompt);
      const timeline = await client.fetchAgentTimeline(agent.id, { timeout: 1500 });
      assert.equal(timeline.entries.length, 3);
      assert.equal(timeline.entries.at(-1).item.text, corpus.prompt);
    });
    await check(report, 'node-client.stop', async () => {
      await client.cancelAgent(agent.id);
      assert.equal((await client.fetchAgent(agent.id)).agent.status, 'idle');
    });
    await check(report, 'node-client.archive', async () => {
      assert.equal((await client.archiveAgent(agent.id)).archivedAt, corpus.timestamp);
      assert.equal((await client.fetchAgent(agent.id)).agent.archivedAt, corpus.timestamp);
      assert.equal((await client.fetchAgents()).entries.length, 0);
      assert.equal((await client.fetchAgents({ filter: { includeArchived: true } })).entries.length, 1);
    });
    await check(report, 'node-client.missing-agent', async () => {
      assert.equal(await client.fetchAgent('missing-agent'), null);
    });
    await check(report, 'node-client.workspace-archive', async () => {
      const archived = await client.archiveWorkspace(corpus.workspace.id);
      assert.equal(archived.archivedAt, corpus.timestamp);
      assert.equal((await client.fetchWorkspaces()).entries.length, 0);
    });
    assertOracleHealthy(oracle);
  } finally {
    await client?.close();
    await oracle?.close();
    await sandbox.cleanup();
  }
}

export async function exerciseModernCreation(reference, report) {
  const sandbox = await makeSandbox();
  let oracle;
  let client;
  try {
    oracle = await startOracle(reference, sandbox, { creationLifecycle: true });
    client = await check(report, 'node-client.modern-hello', async () => {
      const connected = await connectClient(reference, oracle.endpoint);
      assert.equal(connected.getLastServerInfoMessage().features.creationLifecycle, true);
      return connected;
    });
    const events = [];
    const key = 'modern-oracle-create';
    const agent = await check(report, 'node-client.modern-create', async () => {
      const created = await withinDeadline(client.createAgent({
        provider: 'pi', cwd: path.join(sandbox.root, 'project'), initialPrompt: corpus.prompt,
        idempotencyKey: key, onEvent: (snapshot) => events.push(snapshot),
      }));
      assert.equal(created.id, corpus.agentId);
      const requests = oracle.state.seen.filter((message) => message.type === 'agent.create.request');
      assert.equal(requests.length, 1);
      assert.equal(requests[0].idempotencyKey, key);
      assert.equal(requests[0].initialPrompt, corpus.prompt);
      assert.equal(requests[0].subscribe, true);
      assert.equal(oracle.state.seen.some((message) => message.type === 'create_agent_request'), false);
      return created;
    });
    await check(report, 'node-client.modern-events', async () => {
      assert.deepEqual(events.map((event) => event.phase), ['accepted', 'agent_ready', 'prompt_started', 'completed']);
      assert.deepEqual(events.map((event) => event.revision), [1, 2, 3, 4]);
      assert(events.every((event) => event.kind === 'agent' && event.idempotencyKey === key));
      assert.equal(events.at(-1).agent.id, agent.id);
      assert.equal(events.at(-1).error, null);
    });
    await check(report, 'node-client.modern-inspect', async () => {
      assert.equal((await client.fetchAgent(agent.id)).agent.id, agent.id);
    });
    assertOracleHealthy(oracle);
  } finally {
    await client?.close();
    await oracle?.close();
    await sandbox.cleanup();
  }
}

export function cliVectors(sandbox) {
  const id = corpus.agentId;
  return [
    ['status', ['status']],
    ['project-list', ['project', 'ls']],
    ['project-create', ['project', 'create', path.join(sandbox.root, 'project')]],
    ['project-list-after-create', ['project', 'ls']],
    ['project-delete', ['project', 'delete', 'project-added']],
    ['project-list-after-delete', ['project', 'ls']],
    ['workspace-list', ['workspace', 'ls']],
    ['list', ['ls']],
    ['inspect', ['inspect', id]],
    ['logs', ['logs', id, '--tail', '10']],
    ['send', ['send', id, corpus.prompt, '--no-wait']],
    ['logs-after-send', ['logs', id, '--tail', '10']],
    ['stop', ['stop', id]],
    ['inspect-after-stop', ['inspect', id]],
    ['archive', ['archive', id]],
    ['inspect-after-archive', ['inspect', id]],
    ['list-after-archive', ['ls']],
    ['inspect-missing', ['inspect', 'missing-agent']],
    ['workspace-archive', ['workspace', 'archive', corpus.workspace.id]],
    ['workspace-list-after-archive', ['workspace', 'ls']],
  ];
}

export async function exerciseCli(reference, report, { rustCli, expected } = {}) {
  const sandbox = await makeSandbox();
  let oracle;
  let client;
  const transcript = [];
  const prefix = rustCli ? 'rust-cli' : 'node-cli';
  try {
    oracle = await startOracle(reference, sandbox);
    client = await connectClient(reference, oracle.endpoint);
    // Only the in-memory fixture handles this create. No `paseo run` / `paseo agent` process.
    await withinDeadline(client.createAgent({ provider: 'pi', cwd: path.join(sandbox.root, 'project'), initialPrompt: corpus.prompt }));
    await client.close();
    client = null;
    const vectors = cliVectors(sandbox);
    if (expected) assert.equal(expected.length, vectors.length, 'Golden vectors must match the current corpus');
    const replacements = [[sandbox.root, '<sandbox>'], [oracle.endpoint, '<endpoint>']];
    for (const [index, [id, args]] of vectors.entries()) {
      await check(report, `${prefix}.${id}`, async () => {
        const result = await runCli(reference, oracle.endpoint, args, sandbox, rustCli);
        assert.equal(result.code, id === 'inspect-missing' ? 1 : 0);
        // Explicit side effects supplement exact JSON comparison. A fixed response is insufficient.
        if (id === 'send') assert.equal(oracle.state.timeline.at(-1).item.text, corpus.prompt);
        if (id === 'stop') assert.equal(oracle.state.agent.status, 'idle');
        if (id === 'archive') assert.equal(oracle.state.agent.archivedAt, corpus.timestamp);
        if (id === 'project-create') assert.equal(oracle.state.projects.length, 2);
        if (id === 'project-delete') assert.equal(oracle.state.projects.length, 1);
        if (id === 'workspace-archive') assert.equal(oracle.state.workspaces.length, 0);
        const observation = { id, args: normalize(args, replacements), result: normalizeCli(result, replacements) };
        if (expected) compareJson(observation, expected[index]);
        transcript.push(observation);
        assertOracleHealthy(oracle);
      });
    }
    return transcript;
  } finally {
    await client?.close();
    await oracle?.close();
    await sandbox.cleanup();
  }
}

export function parseOptions(argv) {
  const options = { oracle: false, recordGolden: false };
  const seen = new Set();
  for (let index = 0; index < argv.length; index++) {
    const arg = argv[index];
    if (seen.has(arg)) throw new CompatFailure('INVALID_OPTIONS', 'Duplicate option');
    seen.add(arg);
    if (arg === '--oracle') options.oracle = true;
    else if (arg === '--record-golden') options.recordGolden = true;
    else if (arg === '--report' || arg === '--rust-cli' || arg === '--daemon-smoke') {
      const value = argv[++index];
      if (!value || value.startsWith('--')) throw new CompatFailure('INVALID_OPTIONS', 'Option requires a value');
      const key = { '--report': 'reportPath', '--rust-cli': 'rustCli', '--daemon-smoke': 'daemonSmoke' }[arg];
      options[key] = value;
    } else throw new CompatFailure('INVALID_OPTIONS', 'Unknown compatibility runner option');
  }
  if ((options.rustCli || options.recordGolden) && !options.oracle) {
    throw new CompatFailure('INVALID_OPTIONS', 'Differential and record modes require explicit --oracle');
  }
  if (options.rustCli && (!path.isAbsolute(options.rustCli) || options.recordGolden)) {
    throw new CompatFailure('INVALID_OPTIONS', 'Rust CLI must be an absolute executable path and cannot record the Node baseline');
  }
  if (options.daemonSmoke && (!path.isAbsolute(options.daemonSmoke) || options.oracle || options.rustCli || options.recordGolden)) {
    throw new CompatFailure('INVALID_OPTIONS', 'Daemon smoke requires an absolute executable path and cannot use Oracle options');
  }
  return options;
}

export function finishIntegration(report) {
  const directions = ['node-client-to-rust-daemon', 'node-cli-to-rust-daemon', 'rust-cli-to-node-daemon', 'node-client-protected-relay'];
  if (report.mode !== 'integration' || report.status !== 'passed' || report.summary.failed !== 0
    || report.summary.passed === 0 || report.pending.length !== 0
    || directions.some(direction => report.directions?.[direction] !== 'passed')) {
    throw new CompatFailure('INCOMPLETE_INTEGRATION', 'Every real direction and relay lifecycle must pass');
  }
  report.fullInterop = true;
}

export async function main(argv = process.argv.slice(2)) {
  let report = newReport('integration');
  let options;
  try {
    options = parseOptions(argv);
    report = newReport(options.oracle ? (options.rustCli ? 'differential' : 'oracle') : 'integration');
    if (options.daemonSmoke) {
      const reference = await check(report, 'reference.packages', loadReference);
      report.referenceVersions = reference.versions;
      await exerciseDaemonSmoke(reference, report, options.daemonSmoke);
    } else if (!options.oracle) {
      report.scope = 'offline-provider-full-lifecycle';
      report.pending.push('node-client-protected-relay');
      report.directions = {};
      report.adapters = [
        'real installed 0.18.2 SDK, CLI and test Node daemon; packages remain read-only',
        'offline Pi/Claude RPC executables explicitly injected into isolated Rust daemon',
        'upstream in-memory deterministic providers in isolated Node daemon',
        'native Rust lifecycle PID discovery; test fallback only when the upstream fixture omits it',
        'ephemeral loopback ciphertext router with real Node protected Noise transport',
      ];
      report.excluded = ['real models', 'official app UI', 'production relay', 'production home', 'full-product performance SLO'];
      const reference = await check(report, 'reference.packages', loadReference);
      report.referenceVersions = reference.versions;
      const binaries = await check(report, 'rust-binaries.available', resolveBinaries);
      // Independent fixed corpus first: never update the original Node golden here.
      await exerciseClient(reference, report);
      await exerciseModernCreation(reference, report);
      const golden = JSON.parse(await readFile(path.join(ROOT, GOLDEN_PATH), 'utf8'));
      assert.equal(golden.baselineVersion, BASELINE);
      const transcript = await exerciseCli(reference, report, { expected: golden.vectors });
      await exerciseCli(reference, report, { rustCli: binaries.cli, expected: transcript });
      const direction = async (id, operation) => {
        await operation();
        report.directions[id] = 'passed';
        report.pending = report.pending.filter(value => value !== id);
      };
      await direction('node-client-to-rust-daemon', () => exerciseLiveSdk(reference, report, binaries.daemon));
      await direction('node-cli-to-rust-daemon', () => exerciseLiveCli(reference, report, binaries, 'rust'));
      await direction('rust-cli-to-node-daemon', () => exerciseLiveCli(reference, report, binaries, 'node'));
      await direction('node-client-protected-relay', () => exerciseProtectedRelay(reference, report, binaries.daemon));
      finishIntegration(report);
    } else {
      const reference = await check(report, 'reference.packages', loadReference);
      report.referenceVersions = reference.versions;
      if (options.rustCli) await access(options.rustCli, constants.X_OK);
      await exerciseClient(reference, report);
      await exerciseModernCreation(reference, report);
      let expected;
      if (!options.recordGolden) {
        const golden = JSON.parse(await readFile(path.join(ROOT, GOLDEN_PATH), 'utf8'));
        assert.equal(golden.baselineVersion, BASELINE);
        expected = golden.vectors;
      }
      const transcript = await exerciseCli(reference, report, { expected });
      if (options.recordGolden) {
        await writeReport(GOLDEN_PATH, { schemaVersion: 1, baselineVersion: BASELINE, source: 'real-node-cli-to-memory-oracle', vectors: transcript });
      }
      if (options.rustCli) await exerciseCli(reference, report, { rustCli: options.rustCli, expected: transcript });
    }
  } catch (error) {
    report.status = 'failed';
    report.error = { code: error instanceof CompatFailure ? error.code : 'RUNNER_FAILED' };
    process.exitCode = 1;
  }
  if (options?.reportPath) {
    try { await writeReport(options.reportPath, report); }
    catch (error) {
      report.status = 'failed';
      report.error = { code: error instanceof CompatFailure ? error.code : 'REPORT_WRITE_FAILED' };
      process.exitCode = 1;
    }
  }
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  return report;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await main();
}
