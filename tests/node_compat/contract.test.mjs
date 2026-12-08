import assert from 'node:assert/strict';
import { readFile, symlink } from 'node:fs/promises';
import path from 'node:path';
import test from 'node:test';
import {
  BASELINE, ROOT, assertCliArgs, assertEndpoint, compareJson, isolatedEnv, loadReference,
  makeSandbox, newReport, normalize, normalizeCli, runProcess, writeReport,
} from './harness.mjs';
import { assertOracleHealthy, connectClient, corpus, startOracle } from './oracle.mjs';
import { cliVectors, exerciseClient, parseOptions } from '../e2e_node_compat.mjs';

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

boundedTest('real strict SDK completes the entire lifecycle without a Provider process', async () => {
  const report = newReport('oracle');
  await exerciseClient(reference, report);
  assert.equal(report.summary.passed, 12);
  assert.equal(report.summary.failed, 0);
  assert.equal(report.fullInterop, false);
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
    ['--oracle', '--rust-cli', 'relative'], ['--oracle', '--rust-cli', '/bin/true', '--record-golden']]) {
    assert.throws(() => parseOptions(argv), { code: 'INVALID_OPTIONS' });
  }
});

boundedTest('default integration entry exits blocked, never claiming Oracle as full interoperability', async () => {
  const sandbox = await makeSandbox();
  try {
    const result = await runProcess(process.execPath, [path.join(ROOT, 'tests/e2e_node_compat.mjs')], { sandbox });
    const report = JSON.parse(result.stdout);
    assert.equal(result.code, 2);
    assert.equal(report.mode, 'integration');
    assert.equal(report.status, 'blocked');
    assert.equal(report.fullInterop, false);
    assert.equal(report.dependencies.length, 3);
    assert.equal(report.pending.length, 3);
  } finally { await sandbox.cleanup(); }
});
