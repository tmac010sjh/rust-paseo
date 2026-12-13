#!/usr/bin/env node
// Independent, offline upstream 0.18.2 structured-response and workspace-source Oracle.
// No daemon, provider, network request or production home is used.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { resolve, join, dirname } from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const upstream = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';
assert.equal(JSON.parse(await readFile(join(upstream, 'package.json'), 'utf8')).version, '0.18.2');
const structuredPath = join(upstream, 'node_modules/@getpaseo/server/dist/server/server/agent/agent-response-loop.js');
const workspacePath = join(upstream, 'dist/chunks/chunk-HELCKLNQ.js');
const { getStructuredAgentResponse, StructuredAgentResponseError } = await import(pathToFileURL(structuredPath));
const { e: workspaceSource } = await import(pathToFileURL(workspacePath));
const structured = JSON.parse(await readFile(join(root, 'crates/paseo-cli/tests/fixtures/structured_vectors.json'), 'utf8'));
const worktrees = JSON.parse(await readFile(join(root, 'crates/paseo-cli/tests/fixtures/worktree_vectors.json'), 'utf8'));
const expectedStructured = [];
for (const test of structured) {
  let attempts = 0;
  try {
    const value = await getStructuredAgentResponse({
      schema: test.schema, prompt: '  fixture prompt  ', schemaName: 'RunOutput', maxRetries: 2,
      caller: async prompt => {
        assert.ok(prompt.startsWith('fixture prompt\n\nYou must respond with JSON only that matches this JSON Schema:\n'));
        if (attempts > 0) assert.ok(prompt.includes('Previous response was invalid with validation errors:'));
        return test.responses[attempts++];
      },
    });
    assert.ok(!test.failed, test.name);
    assert.deepEqual(value, test.value, test.name);
    expectedStructured.push({ name: test.name, value, attempts });
  } catch (error) {
    assert.ok(error instanceof StructuredAgentResponseError && test.failed, test.name);
    expectedStructured.push({ name: test.name, failed: true, attempts });
  }
  assert.equal(attempts, test.attempts, test.name);
}
const expectedWorktrees = worktrees.map(test => {
  const options = {};
  for (let i = 0; i < test.args.length; i += 2) {
    const key = test.args[i].slice(2).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
    options[key] = test.args[i + 1];
  }
  const input = { isolation: options.newWorkspace ?? (options.worktree ? 'worktree' : 'local'), path: '/fixture/repo',
    mode: options.worktreeMode, worktreeSlug: options.worktreeSlug ?? options.worktree,
    newBranch: options.newBranch, base: options.base, branch: options.branch, prNumber: options.prNumber, forge: options.forge,
    daemonTarget: { kind: 'instance', home: '/fixture/isolated-home' } };
  try {
    const source = workspaceSource(input);
    assert.deepEqual(source, test.source, test.name);
    return { name: test.name, source };
  } catch (error) {
    assert.ok(test.code === 'INVALID_OPTIONS' && error instanceof Error, test.name);
    return { name: test.name, code: 'INVALID_OPTIONS' };
  }
});
const driver = spawnSync(resolve(process.argv[2]), [], {
  input: JSON.stringify({ structured, worktrees }), encoding: 'utf8', timeout: 15000, maxBuffer: 4 * 1024 * 1024,
  env: { PATH: '/usr/bin:/bin' },
});
assert.equal(driver.status, 0, driver.stderr);
assert.deepEqual(JSON.parse(driver.stdout), { structured: expectedStructured, worktrees: expectedWorktrees });
const report = { baseline: '@getpaseo/cli@0.18.2', result: 'pass', transport: 'offline pure functions and deterministic response caller',
  structured_cases: structured.length, workspace_cases: worktrees.length,
  source_sha256: Object.fromEntries(await Promise.all([structuredPath, workspacePath].map(async path => [path.split('/').pop(), createHash('sha256').update(await readFile(path)).digest('hex')]))),
  limits: 'Draft-07 schemas; inline/local schema document and internal refs. External schema URL/file retrieval is intentionally disabled. Validation error wording is implementation-specific.',
};
if (process.argv[3]) await writeFile(resolve(process.argv[3]), JSON.stringify(report, null, 2) + '\n');
console.log(JSON.stringify(report, null, 2));
