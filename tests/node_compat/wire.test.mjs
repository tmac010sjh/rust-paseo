import assert from 'node:assert/strict';
import test from 'node:test';
import { assertEndpoint, loadReference, makeSandbox } from './harness.mjs';
import { startOracle, connectClient } from './oracle.mjs';
import { fetchWorkspaceRecords } from './wire.mjs';

const reference = await loadReference();
const boundedTest = (name, operation) => test(name, { timeout: 10000 }, operation);

boundedTest('read-only wire probe uses the original schema and returns workspace descriptors', async () => {
  const sandbox = await makeSandbox();
  let oracle;
  let client;
  try {
    oracle = await startOracle(reference, sandbox);
    client = await connectClient(reference, oracle.endpoint);
    const result = await fetchWorkspaceRecords(reference, oracle.endpoint);
    assert.equal(result.entries.length, 1);
    assert.equal(result.entries[0].id, 'workspace-oracle');
    assert.equal(result.emptyProjects.length, 0);
    assert.equal(oracle.state.seen.at(-1).type, 'fetch_workspaces_request');
  } finally {
    await client?.close();
    await oracle?.close();
    await sandbox.cleanup();
  }
});

boundedTest('read-only wire probe safely classifies protocol failures, ignores unrelated IDs and closes sockets', async () => {
  for (const [options, expected] of [
    [{ rejectHello: 'password_required' }, 'WIRE_AUTH_REJECTED'],
    [{ failType: 'fetch_workspaces_request' }, 'WIRE_RPC_FAILED'],
    [{ wrongIdType: 'fetch_workspaces_request' }, null],
    [{ dropType: 'fetch_workspaces_request' }, 'WIRE_TIMEOUT'],
    [{ disconnectType: 'fetch_workspaces_request' }, 'WIRE_DISCONNECTED'],
    [{ malformedType: 'fetch_workspaces_request' }, 'WIRE_INVALID_MESSAGE'],
  ]) {
    const sandbox = await makeSandbox();
    let oracle;
    try {
      oracle = await startOracle(reference, sandbox, options);
      if (expected) {
        await assert.rejects(fetchWorkspaceRecords(reference, oracle.endpoint,
          { localCredential: () => 'isolated-test-credential' }, { timeoutMs: 100 }), { code: expected });
      } else {
        const result = await fetchWorkspaceRecords(reference, oracle.endpoint, undefined, { timeoutMs: 500 });
        assert.equal(result.entries.length, 1);
        assert.equal(oracle.state.seen.at(-1).type, 'fetch_workspaces_request');
      }
    } finally {
      await oracle?.close();
      await sandbox.cleanup();
    }
  }
});

boundedTest('read-only wire probe rejects unsafe endpoints before opening a socket', async () => {
  for (const endpoint of ['127.0.0.1:6767', 'localhost:40001', '192.0.2.1:40001', '127.0.0.1:40001?token=secret']) {
    assert.throws(() => assertEndpoint(endpoint), { code: 'UNSAFE_ENDPOINT' });
  }
});
