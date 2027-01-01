// Read-only counterexample for RP-5L's ws:schedule/list exclusion, SDK view only.
import assert from 'node:assert/strict';
import { mkdir, readFile, readdir, realpath, stat, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { ROOT, makeSandbox, withinDeadline } from '../../../tests/node_compat/harness.mjs';
import { startManagedDaemon, startRustDaemon } from '../../../tests/node_compat/daemon.mjs';
import { connectClient } from '../../../tests/node_compat/oracle.mjs';

const caseId = 'extensions.sdk.schedule.list.paused';
const date = '2026-01-01T00:00:00.000Z';
const summary = {
  id: 'rp13l-paused', name: 'offline', prompt: 'never run',
  cadence: { type: 'every', everyMs: 3600000 },
  target: { type: 'new-agent', config: { provider: 'claude', cwd: '.' } },
  status: 'paused', createdAt: date, updatedAt: date, pausedAt: date,
  lastRunAt: null, nextRunAt: null, expiresAt: null, maxRuns: null,
};
const seed = JSON.stringify({ ...summary, runs: [] });
const file = summary.id + '.json';
const requestId = 'rp13l-list';

async function observe(reference, binary) {
  const sandbox = await makeSandbox();
  try {
    sandbox.env.PATH = path.join(sandbox.root, 'empty-bin');
    await mkdir(sandbox.env.PATH);
    if (!binary) sandbox.env.PASEO_HOME = path.join(sandbox.root, 'node/.paseo');
    const dir = path.join(sandbox.env.PASEO_HOME, 'schedules');
    await mkdir(dir, { recursive: true, mode: 0o700 });
    await writeFile(path.join(dir, file), seed, { flag: 'wx', mode: 0o600 });
    const daemon = binary ? await startRustDaemon(binary, sandbox) : await startManagedDaemon(
      process.execPath, [path.join(ROOT, 'scripts/rp-3h-node-worker.mjs'), reference.root, sandbox.root],
      { sandbox, readyTimeoutMs: 30000, shutdownTimeoutMs: 8000 },
    );
    let result;
    try {
      const local = path.join(sandbox.env.PASEO_HOME, 'local-credential');
      assert.equal((await stat(local)).mode & 0o077, 0);
      const client = await connectClient(reference, daemon.endpoint, {
        localCredential: async () => (await readFile(local, 'utf8')).trim(), connectTimeoutMs: 10000,
      });
      try {
        result = await withinDeadline(client.scheduleList(requestId), 10000);
        daemon.assertHealthy();
      } finally {
        await client.close();
      }
    } finally {
      await daemon.close();
    }
    assert.deepEqual(await readdir(dir), [file]);
    assert.equal(await readFile(path.join(dir, file), 'utf8'), seed);
    return result;
  } finally {
    await sandbox.cleanup();
  }
}

async function probe(version, packages, binary) {
  const root = await realpath(packages);
  for (const name of ['server', 'client', 'protocol']) {
    const pkg = JSON.parse(await readFile(path.join(root, name, 'package.json'), 'utf8'));
    assert.equal(pkg.name, '@getpaseo/' + name);
    assert.equal(pkg.version, version);
  }
  const resolve = createRequire(path.join(root, 'server/package.json')).resolve;
  const entry = resolve('@getpaseo/client/node');
  assert.equal(path.resolve(path.dirname(entry), '../..'), path.join(root, 'client'));
  const reference = { root, client: await import(pathToFileURL(entry).href) };
  const node = await observe(reference).catch(() => { throw new ProbeError(version, 'Node capture'); });
  if (!isDeepStrictEqual(node, { requestId, error: null, schedules: [summary] })) {
    throw new ProbeError(version, 'Node result');
  }
  const rust = await observe(reference, binary).catch(() => { throw new ProbeError(version, 'Rust capture'); });
  const changed = !isDeepStrictEqual(node, rust);
  return { case_id: caseId, node_version: version, node_count: node.schedules.length,
    rust_count: Array.isArray(rust?.schedules) ? rust.schedules.length : null, changed };
}

class ProbeError extends Error {
  constructor(version, stage) {
    super(version + ' ' + stage);
  }
}

try {
  assert.equal(process.argv.length, 5);
  const [binary, current, legacy] = process.argv.slice(2);
  assert(path.isAbsolute(binary));
  const results = [await probe('0.21.0', current, binary), await probe('0.18.2', legacy, binary)];
  console.log(JSON.stringify(results));
  process.exitCode = Number(results.some(result => result.changed));
} catch (error) {
  // Never print raw assertion data, credentials or SDK errors.
  const stage = error instanceof ProbeError ? error.message : 'inputs or SDK setup';
  console.error(caseId + ' incomplete evidence (' + stage + ')');
  process.exitCode = 2;
}
