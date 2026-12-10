import assert from 'node:assert/strict';
import { readFile, stat, symlink, writeFile } from 'node:fs/promises';
import path from 'node:path';
import test from 'node:test';
import {
  BASELINE, ROOT, assertCliArgs, assertEndpoint, check, compareJson, isolatedEnv, loadReference,
  makeSandbox, newReport, normalize, normalizeCli, runProcess, withinDeadline, writeReport,
} from './harness.mjs';
import { assertOracleHealthy, connectClient, corpus, startOracle } from './oracle.mjs';
import { cliVectors, exerciseClient, exerciseModernCreation, finishIntegration, parseOptions } from '../e2e_node_compat.mjs';
import { publishDiscovery, RESOURCE_REQUEST_TIMEOUT_MS } from './integration.mjs';

const reference = await loadReference();
const boundedTest = (name, operation) => test(name, { timeout: 10000 }, operation);

async function withOracle(options, operation) {
  const sandbox = await makeSandbox();
  let oracle;
  let client;
  try {
    oracle = await startOracle(reference, sandbox, options);
    client = await connectClient(reference, oracle.endpoint);
    await operation({ oracle, client, sandbox });
    assertOracleHealthy(oracle);
  } finally {
    await client?.close();
    await oracle?.close();
    await sandbox.cleanup();
  }
}

boundedTest('real installed client, CLI and protocol are exactly the frozen version', () => {
  assert.deepEqual(reference.versions, { client: BASELINE, cli: BASELINE, protocol: BASELINE });
  assert.equal(typeof reference.client.createHostClient, 'function');
});

boundedTest('positive inbound and outbound corpus passes the original schemas', () => {
  for (const frame of corpus.validInbound) reference.protocol.WSInboundMessageSchema.parse(frame);
  for (const frame of corpus.validOutbound) reference.protocol.WSOutboundMessageSchema.parse(frame);
  reference.protocol.AgentSnapshotPayloadSchema.parse(corpus.agent);
  reference.protocol.WorkspaceDescriptorPayloadSchema.parse(corpus.workspace);
});

boundedTest('original schemas reject wrong envelopes, ID types and missing mandatory fields', () => {
  for (const frame of corpus.invalidInbound) assert.equal(reference.protocol.WSInboundMessageSchema.safeParse(frame).success, false);
  for (const frame of corpus.invalidOutbound) assert.equal(reference.protocol.WSOutboundMessageSchema.safeParse(frame).success, false);
});

boundedTest('endpoint guard rejects production, remote, implicit and credential-bearing hosts', () => {
  assert.equal(assertEndpoint('127.0.0.1:40001'), '127.0.0.1:40001');
  for (const endpoint of [undefined, '', '127.0.0.1:6767', '127.0.0.1:0', '127.0.0.1:65536', 'localhost:4444',
    '0.0.0.0:4444', '192.0.2.1:4444', 'ws://127.0.0.1:4444/ws', 'user:password@127.0.0.1:4444',
    '127.0.0.1:4444?token=secret', '127.0.0.1:06767']) {
    assert.throws(() => assertEndpoint(endpoint), { code: 'UNSAFE_ENDPOINT' });
  }
});

boundedTest('CLI guard prevents run/agent sessions and caller-supplied target overrides', () => {
  for (const args of [['run', 'prompt'], ['agent', 'run'], ['daemon', 'stop'], ['status', '--host', '127.0.0.1:6767'],
    ['ls', '--home', '/production'], ['status', '--host=127.0.0.1:6767'], ['ls', '--home=/production'], ['ls', '--']]) {
    assert.throws(() => assertCliArgs(args), { code: 'UNSAFE_COMMAND' });
  }
  for (const [, args] of cliVectors({ root: '/isolated' })) assertCliArgs(args);
});

boundedTest('sandbox environment does not inherit auth, proxy, provider or Node injection variables', () => {
  const env = isolatedEnv('/isolated', {
    PATH: '/usr/bin', HOME: '/production', PASEO_HOME: '/production/.paseo', PASEO_HOST: '127.0.0.1:6767',
    PASEO_PASSWORD: 'test-secret', PASEO_AGENT_ID: 'parent-agent', OPENAI_API_KEY: 'test-key',
    HTTPS_PROXY: 'http://proxy', NODE_OPTIONS: '--require injection.cjs',
  });
  assert.equal(env.HOME, '/isolated/home');
  assert.equal(env.PASEO_HOME, '/isolated/paseo');
  assert.equal(env.PATH, '/usr/bin');
  for (const key of ['PASEO_HOST', 'PASEO_PASSWORD', 'PASEO_AGENT_ID', 'OPENAI_API_KEY', 'HTTPS_PROXY', 'NODE_OPTIONS']) {
    assert.equal(Object.hasOwn(env, key), false);
  }
});

boundedTest('CLI discovery preserves native lifecycle identity and refuses to replace other metadata', async () => {
  const sandbox = await makeSandbox();
  const file = path.join(sandbox.env.PASEO_HOME, 'paseo.pid');
  const daemon = { pid: process.pid, endpoint: '127.0.0.1:40001' };
  const instance = {
    pid: daemon.pid, listen: daemon.endpoint, startedAt: '2026-01-01T00:00:00Z',
    hostname: 'isolated', uid: process.getuid(), bootId: 'isolated-boot',
    processStartTicks: '123456', serverId: 'isolated-server',
  };
  try {
    await publishDiscovery(daemon, sandbox);
    assert.equal((await stat(file)).mode & 0o777, 0o600);
    assert.equal(JSON.parse(await readFile(file, 'utf8')).listen, daemon.endpoint);
    const native = `${JSON.stringify(instance, null, 2)}\n`;
    await writeFile(file, native, { mode: 0o600 });
    await publishDiscovery(daemon, sandbox);
    assert.equal(await readFile(file, 'utf8'), native);
    for (const original of [JSON.stringify({ ...instance, pid: daemon.pid + 1 }),
      JSON.stringify({ ...instance, listen: '127.0.0.1:40002' }), 'invalid-do-not-publish']) {
      await writeFile(file, original);
      await assert.rejects(publishDiscovery(daemon, sandbox), error => {
        assert.equal(error.code, 'DAEMON_DISCOVERY_INVALID');
        assert.equal(error.message.includes(original), false);
        return true;
      });
      assert.equal(await readFile(file, 'utf8'), original);
    }
  } finally {
    await sandbox.cleanup();
  }
});

boundedTest('real strict SDK completes the entire lifecycle without a Provider process', async () => {
  const report = newReport('oracle');
  await exerciseClient(reference, report);
  assert.equal(report.summary.passed, 12);
  assert.equal(report.summary.failed, 0);
  assert.equal(report.fullInterop, false);
});

boundedTest('real strict SDK negotiates modern creation and observes every phase before inspection', async () => {
  const report = newReport('oracle');
  await exerciseModernCreation(reference, report);
  assert.equal(report.summary.passed, 4);
  assert.equal(report.summary.failed, 0);
  assert.equal(report.fullInterop, false);
});

boundedTest('modern observers ignore stale, duplicate and unrelated creation updates', async () => {
  await withOracle({ creationLifecycle: true, creationNoise: true }, async ({ client, oracle, sandbox }) => {
    const events = [];
    await withinDeadline(client.createAgent({
      provider: 'pi', cwd: path.join(sandbox.root, 'project'), initialPrompt: corpus.prompt,
      idempotencyKey: 'noisy-create', onEvent: (event) => events.push(event),
    }));
    assert.deepEqual(events.map((event) => event.revision), [1, 2, 3, 4]);
    assert(events.every((event) => event.idempotencyKey === 'noisy-create'));
    // Seven updates were sent; only four distinct revisions belong to this operation.
    assert.equal(oracle.state.sent.filter((type) => type === 'agent.create.update').length, 7);
  });
});

boundedTest('modern SDK shares matching in-flight keys, fans out events and rejects conflicting intent', async () => {
  await withOracle({ creationLifecycle: true, delayFor: (type) => type === 'agent.create.response' ? 80 : 0 }, async ({ client, oracle, sandbox }) => {
    const firstEvents = [];
    const secondEvents = [];
    const input = {
      provider: 'pi', cwd: path.join(sandbox.root, 'project'), initialPrompt: corpus.prompt,
      idempotencyKey: 'shared-create',
    };
    const first = client.createAgent({ ...input, requestId: 'first-request', onEvent: (event) => firstEvents.push(event) });
    const second = client.createAgent({ ...input, requestId: 'second-request', onEvent: (event) => secondEvents.push(event) });
    await assert.rejects(client.createAgent({ ...input, initialPrompt: 'different intent' }), /agent_request_key_conflict/);
    const [one, two] = await withinDeadline(Promise.all([first, second]));
    assert.equal(one.id, corpus.agentId);
    assert.equal(two.id, one.id);
    assert.deepEqual(firstEvents.map((event) => event.revision), [1, 2, 3, 4]);
    assert.deepEqual(secondEvents, firstEvents);
    const requests = oracle.state.seen.filter((message) => message.type === 'agent.create.request');
    assert.equal(requests.length, 1);
    assert.equal(requests[0].requestId, 'first-request');
  });
});

boundedTest('failed modern creation rejects the SDK and preserves the terminal error event without an agent', async () => {
  await withOracle({ creationLifecycle: true, creationFailure: true }, async ({ client, oracle, sandbox }) => {
    const events = [];
    await assert.rejects(withinDeadline(client.createAgent({
      provider: 'pi', cwd: path.join(sandbox.root, 'project'), initialPrompt: corpus.prompt,
      idempotencyKey: 'failed-create', onEvent: (event) => events.push(event),
    })), /Oracle creation failed/);
    assert.deepEqual(events.map((event) => event.phase), ['accepted', 'failed']);
    assert.equal(events.at(-1).errorCode, 'FIXTURE_CREATION_FAILED');
    assert.equal(events.at(-1).failedStage, 'agent');
    assert.equal(oracle.state.agent, null);
    assert.equal((await client.fetchAgents()).entries.length, 0);
    assert.equal(oracle.state.seen.some((message) => message.type === 'create_agent_request'), false);
  });
});

boundedTest('suite deadline bounds modern creation even though the SDK disables its RPC timeout', async () => {
  await withOracle({ creationLifecycle: true, dropType: 'agent.create.request' }, async ({ client, oracle, sandbox }) => {
    await assert.rejects(withinDeadline(client.createAgent({
      provider: 'pi', cwd: path.join(sandbox.root, 'project'), idempotencyKey: 'dropped-create',
    }), 80), { code: 'OPERATION_TIMEOUT' });
    assert.equal(oracle.state.agent, null);
    assert.equal(oracle.state.seen.filter((message) => message.type === 'agent.create.request').length, 1);
  });
});

test('real SDK accepts a workspace reply beyond the old 2s budget without repeating creation', { timeout: 25000 }, async () => {
  await withOracle({ creationLifecycle: true, delayFor: type =>
    ['workspace.create.response', 'fetch_workspaces_response'].includes(type) ? 2200 : 0,
  }, async ({ client, oracle, sandbox }) => {
    const report = newReport('integration');
    const started = performance.now();
    await check(report, 'node-sdk-to-rust.workspace', async () => {
      const result = await withinDeadline(client.createWorkspace({
        source: { kind: 'directory', path: path.join(sandbox.root, 'project') },
        idempotencyKey: 'slow-workspace', title: 'slow workspace',
      }), RESOURCE_REQUEST_TIMEOUT_MS, 'workspace.create');
      assert.equal(result.error, null);
      assert.equal(result.workspace.id, corpus.workspace.id);
      assert.equal(result.creation.phase, 'completed');
      const listed = await withinDeadline(client.fetchWorkspaces(), RESOURCE_REQUEST_TIMEOUT_MS, 'workspace.list');
      assert(listed.entries.some(ws => ws.id === result.workspace.id));
    });
    assert(performance.now() - started >= 4400);
    const creates = oracle.state.seen.filter(message => message.type === 'workspace.create.request');
    assert.equal(creates.length, 1);
    assert.equal(creates[0].idempotencyKey, 'slow-workspace');
    assert.equal(oracle.state.seen.filter(message => message.type === 'fetch_workspaces_request').length, 1);
    assert.deepEqual(report.summary, { passed: 1, failed: 0 });
    assert.equal(report.fullInterop, false);
  });
});

boundedTest('lost workspace replies remain bounded, identify the request and fail the report without retries', async () => {
  for (const [type, operationId] of [['workspace.create.request', 'workspace.create'], ['fetch_workspaces_request', 'workspace.list']]) {
    await withOracle({ creationLifecycle: true, dropType: type }, async ({ client, oracle, sandbox }) => {
      const report = newReport('integration');
      const request = operationId === 'workspace.create'
        ? client.createWorkspace({ source: { kind: 'directory', path: path.join(sandbox.root, 'project') }, idempotencyKey: 'lost-workspace' })
        : client.fetchWorkspaces();
      await assert.rejects(check(report, 'node-sdk-to-rust.workspace', () => withinDeadline(request, 80, operationId)), error => {
        assert.equal(error.code, 'OPERATION_TIMEOUT');
        assert.deepEqual(error.deadline, { timeoutMs: 80, operation: operationId });
        return true;
      });
      assert.equal(report.status, 'failed');
      assert.deepEqual(report.summary, { passed: 0, failed: 1 });
      assert.equal(report.checks[0].code, 'OPERATION_TIMEOUT');
      assert.deepEqual(report.checks[0].deadline, { timeoutMs: 80, operation: operationId });
      assert.equal(report.fullInterop, false);
      assert(report.pending.includes('node-client-to-rust-daemon'));
      assert.equal(oracle.state.seen.filter(message => message.type === type).length, 1);
    });
  }
});

boundedTest('multiplexed requests remain correlated when replies arrive out of order', async () => {
  await withOracle({ delayFor: (_type, payload) => payload.requestId === 'slow-request' ? 100 : 0 }, async ({ client, oracle }) => {
    const completion = [];
    const [slow, fast] = await Promise.all([
      client.listProjects('slow-request').then((result) => { completion.push(result.requestId); return result; }),
      client.listProjects('fast-request').then((result) => { completion.push(result.requestId); return result; }),
    ]);
    assert.deepEqual(completion, ['fast-request', 'slow-request']);
    assert.equal(slow.requestId, 'slow-request');
    assert.equal(fast.requestId, 'fast-request');
    assert.equal(oracle.state.seen.filter((message) => message.type === 'project.list.request').length, 2);
  });
});

boundedTest('an unrelated response ID cannot satisfy a pending request', async () => {
  await withOracle({ wrongIdType: 'project.list.request' }, async ({ client }) => {
    const result = await client.listProjects('expected-request');
    assert.equal(result.requestId, 'expected-request');
    assert.equal(result.projects.length, 1);
  });
});

boundedTest('correlated RPC errors reject the real SDK with the original machine code', async () => {
  await withOracle({ failType: 'project.list.request' }, async ({ client }) => {
    await assert.rejects(client.listProjects('rpc-failure'), (error) =>
      error.code === 'FIXTURE_ERROR' && error.requestId === 'rpc-failure' && error.requestType === 'project.list.request');
  });
});

boundedTest('strict SDK rejects a malformed correlated response instead of treating it as success', async () => {
  await withOracle({ malformedType: 'fetch_agent_request' }, async ({ client }) => {
    await assert.rejects(client.fetchAgent({ agentId: corpus.agentId, requestId: 'bad-response', timeout: 500 }),
      (error) => error.code === 'invalid_response' && error.requestId === 'bad-response');
  });
});

boundedTest('dropped replies hit the request deadline', async () => {
  await withOracle({ dropType: 'daemon.get_status.request' }, async ({ client }) => {
    await assert.rejects(client.getDaemonStatus({ timeout: 80 }), (error) => error.code === 'DAEMON_REQUEST_TIMEOUT');
  });
});

boundedTest('disconnect rejects in-flight requests with reconnect disabled', async () => {
  await withOracle({ disconnectType: 'daemon.get_status.request' }, async ({ client }) => {
    await assert.rejects(client.getDaemonStatus({ timeout: 500 }), (error) => error.code === 'DAEMON_CONNECTION_LOST');
    assert.equal(client.isConnected, false);
  });
});

boundedTest('hello auth rejection fails promptly without retry or credential persistence', async () => {
  const sandbox = await makeSandbox();
  let oracle;
  try {
    oracle = await startOracle(reference, sandbox, { rejectHello: 'password_required' });
    await assert.rejects(connectClient(reference, oracle.endpoint), (error) => error.reason === 'password_required');
    assert.equal(oracle.state.seen.filter((message) => message.type === 'hello').length, 1);
    assertOracleHealthy(oracle);
  } finally {
    await oracle?.close();
    await sandbox.cleanup();
  }
});

boundedTest('top-level and session-level pings use their distinct protocol envelopes', async () => {
  await withOracle({}, async ({ client, oracle }) => {
    const pong = await client.ping({ requestId: 'session-ping' });
    assert.equal(pong.requestId, 'session-ping');
    const socket = new reference.ws.WebSocket(`ws://${oracle.endpoint}/ws`);
    try {
      const result = new Promise((resolve, reject) => {
        socket.once('error', reject);
        socket.once('message', (data) => resolve(JSON.parse(data.toString())));
      });
      socket.once('open', () => socket.send(JSON.stringify({ type: 'ping' })));
      assert.deepEqual(await result, { type: 'pong' });
    } finally { socket.terminate(); }
  });
});

boundedTest('JSON comparison preserves keys, array order, null and scalar types', () => {
  compareJson({ a: 1, b: [2, 3] }, { b: [2, 3], a: 1 });
  for (const [left, right] of [[{ a: null }, {}], [[1, 2], [2, 1]], [{ a: '1' }, { a: 1 }], [{ extra: true }, {}]]) {
    assert.throws(() => compareJson(left, right), { code: 'CLI_CONTRACT_MISMATCH' });
  }
});

boundedTest('normalization preserves unknown fields, removes secrets and only masks valid relative age', () => {
  assert.deepEqual(normalize({ path: '/temp/project', unknown: null, auth: { token: 'dummy' }, nested: [{ password: 'dummy' }] }, [['/temp', '<sandbox>']]), {
    path: '<sandbox>/project', unknown: null, auth: '<redacted>', nested: [{ password: '<redacted>' }],
  });
  assert.equal(normalizeCli({ data: [{ created: '12 hours ago', id: 'x' }] }).data[0].created, '<relative-age>');
  for (const created of [null, 123, 'unexpected-value']) {
    assert.throws(() => normalizeCli({ data: [{ created }] }), { code: 'INVALID_RELATIVE_AGE' });
  }
});

boundedTest('CLI baseline covers error channel, nonempty logs and state changes without local paths', async () => {
  const text = await readFile(new URL('../fixtures/node_compat/cli-golden.json', import.meta.url), 'utf8');
  const baseline = JSON.parse(text);
  assert.equal(text.includes(ROOT), false);
  assert.equal(baseline.vectors.length, 20);
  const output = (id) => baseline.vectors.find((vector) => vector.id === id).result;
  assert.equal(output('inspect-missing').channel, 'stderr');
  assert.equal(output('inspect-missing').data.error.code, 'AGENT_NOT_FOUND');
  assert.equal(output('logs').data.items.length, 2);
  assert.equal(output('logs-after-send').data.items.length, 3);
  assert.equal(output('inspect-after-stop').data.Status, 'idle');
  assert.equal(output('inspect-after-archive').data.Archived, true);
  assert.deepEqual(output('list-after-archive').data, []);
});

boundedTest('process timeout escalates for a child that ignores SIGTERM', async () => {
  const sandbox = await makeSandbox();
  try {
    await assert.rejects(runProcess(process.execPath, ['-e', 'process.on("SIGTERM",()=>{}); setInterval(()=>{},1000)'],
      { sandbox, timeoutMs: 350 }), { code: 'PROCESS_TIMEOUT' });
  } finally { await sandbox.cleanup(); }
});

boundedTest('process output limit terminates a runaway command', async () => {
  const sandbox = await makeSandbox();
  try {
    await assert.rejects(runProcess(process.execPath, ['-e', 'process.stdout.write("x".repeat(100000)); setInterval(()=>{},1000)'],
      { sandbox, maxBytes: 1024 }), { code: 'OUTPUT_LIMIT' });
  } finally { await sandbox.cleanup(); }
});

boundedTest('split UTF-8 output retains exact Unicode bytes across process chunks', async () => {
  const sandbox = await makeSandbox();
  try {
    const script = 'const b=Buffer.from("中文😀"); process.stdout.write(b.subarray(0,2)); setTimeout(()=>process.stdout.write(b.subarray(2)),30)';
    const result = await runProcess(process.execPath, ['-e', script], { sandbox });
    assert.equal(result.code, 0);
    assert.equal(result.stdout, '中文😀');
  } finally { await sandbox.cleanup(); }
});

boundedTest('missing executable produces a bounded, redacted failure', async () => {
  const sandbox = await makeSandbox();
  try {
    await assert.rejects(runProcess(path.join(sandbox.root, 'not-installed'), [], { sandbox }), { code: 'SPAWN_FAILED' });
  } finally { await sandbox.cleanup(); }
});

boundedTest('report writer rejects traversal, symlink escape and overwriting existing evidence', async () => {
  const sandbox = await makeSandbox();
  try {
    const reportPath = path.join(sandbox.root, 'report.json');
    const report = newReport('oracle');
    await writeReport(reportPath, report);
    assert.deepEqual(JSON.parse(await readFile(reportPath, 'utf8')), report);
    await assert.rejects(writeReport(reportPath, report), { code: 'EEXIST' });
    await assert.rejects(writeReport('../outside.json', report), { code: 'UNSAFE_REPORT_PATH' });
    await symlink('/tmp', path.join(sandbox.root, 'outside'));
    await assert.rejects(writeReport(path.join(sandbox.root, 'outside/report.json'), report), { code: 'UNSAFE_REPORT_PATH' });
  } finally { await sandbox.cleanup(); }
});

boundedTest('option parsing cannot silently downgrade integration or record a Rust output baseline', () => {
  assert.deepEqual(parseOptions([]), { oracle: false, recordGolden: false });
  for (const argv of [['--unknown'], ['--report'], ['--oracle', '--oracle'], ['--rust-cli', '/bin/true'],
    ['--oracle', '--rust-cli', 'relative'], ['--oracle', '--rust-cli', '/bin/true', '--record-golden'],
    ['--daemon-smoke'], ['--daemon-smoke', 'relative'], ['--oracle', '--daemon-smoke', '/bin/true'],
    ['--daemon-smoke', '/bin/true', '--record-golden'], ['--daemon-smoke', '/bin/true', '--rust-cli', '/bin/true']]) {
    assert.throws(() => parseOptions(argv), { code: 'INVALID_OPTIONS' });
  }
  assert.deepEqual(parseOptions(['--daemon-smoke', '/isolated/paseo-daemon']), {
    oracle: false, recordGolden: false, daemonSmoke: '/isolated/paseo-daemon',
  });
});

boundedTest('full interoperability requires every real direction, relay, no pending and no failures', () => {
  const report = newReport('integration');
  assert.throws(() => finishIntegration(report), { code: 'INCOMPLETE_INTEGRATION' });
  report.summary.passed = 90;
  report.pending = [];
  report.directions = Object.fromEntries(['node-client-to-rust-daemon', 'node-cli-to-rust-daemon',
    'rust-cli-to-node-daemon', 'node-client-protected-relay'].map(id => [id, 'passed']));
  report.summary.failed = 1;
  assert.throws(() => finishIntegration(report), { code: 'INCOMPLETE_INTEGRATION' });
  report.summary.failed = 0;
  report.mode = 'oracle';
  assert.throws(() => finishIntegration(report), { code: 'INCOMPLETE_INTEGRATION' });
  report.mode = 'integration';
  finishIntegration(report);
  assert.equal(report.fullInterop, true);
});
