#!/usr/bin/env node
// Offline semantic vectors from real v0.21 pure helpers. All data and dependency
// calls are in memory. Does not claim the Rust daemon implements these features.
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
const repo = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const mode = process.argv[2];
assert(process.argv.length === 3 && ['--write', '--check'].includes(mode), 'usage: rp-3h-behavior-oracle.mjs --write|--check');
const root = process.env.PASEO_UPSTREAM_NEW ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
assert.equal(JSON.parse(await readFile(join(root, 'server/package.json'), 'utf8')).version, '0.21.0');
const load = name => import(pathToFileURL(join(root, 'server/dist/server/server', name)).href);
const { listArchivedWorkspaces } = await load('workspace-archive-list.js');
const policy = await load('agent/tool-policy.js');
const rewind = await load('session/legacy-rewind-epoch/index.js');
const results = [];
const workspace = (id, archivedAt, extra = {}) => ({ workspaceId: id, projectId: 'p', displayName: id, title: null, branch: null, archivedAt, background: false, ...extra });
const workspaces = [
  workspace('orphan', '2026-01-06', { projectId: 'removed' }),
  workspace('background', '2026-01-05', { background: true }),
  workspace('z', '2026-01-04', { title: 'Zeta' }),
  workspace('b', '2026-01-03', { title: 'Beta' }),
  workspace('a', '2026-01-03', { title: 'Alpha' }),
  workspace('old', '2026-01-01', { branch: 'ancient-branch' }),
  workspace('active', null),
];
const agent = (id, workspaceId, title, lastUserMessageAt, extra = {}) => ({ id, workspaceId, title, lastUserMessageAt, createdAt: '2025-01-01', updatedAt: '2099-01-01', provider: 'pi', ...extra });
const agents = [
  agent('b-latest', 'b', 'latest conversation', '2026-01-20'),
  ...[1, 2, 3, 4, 5, 6].map(n => agent(`b-${n}`, 'b', 'needle', `2026-01-1${n}`)),
  agent('internal', 'b', 'needle', '2026-02-01', { internal: true }),
  agent('hidden-agent', 'b', 'needle', '2026-03-01', { background: true }),
  agent('bg-agent', 'background', 'background conversation', '2026-01-20', { background: true }),
];
async function archiveCase(name, request, ids, hasMore, expectedAgents) {
  const reads = [];
  const actual = await listArchivedWorkspaces({
    request,
    dependencies: {
      listProjects: async () => [{ projectId: 'p', displayName: 'Project Fixture', customName: null }],
      listWorkspaces: async () => workspaces,
      agentStorage: { listByWorkspaces: async (ids, options) => {
        assert.deepEqual(options, { includeArchived: true });
        assert.equal(ids.length, 1);
        reads.push(ids[0]);
        return agents.filter(item => item.workspaceId === ids[0]);
      } },
    },
  });
  assert.deepEqual(actual.workspaces.map(row => row.workspaceId), ids, name);
  assert.equal(actual.hasMore, hasMore, name);
  if (expectedAgents) assert.deepEqual(actual.workspaces[0].agents.map(item => item.id), expectedAgents, name);
  results.push({ name, kind: 'archived_workspaces', request, output: actual, workspace_agent_reads: reads });
  return reads;
}
assert.deepEqual(await archiveCase('limit before agent reads; ties by workspace id', { limit: 2 }, ['z', 'a'], true), ['z', 'a']);
await archiveCase('all visible archives; active and missing projects excluded', { limit: 200 }, ['z', 'a', 'b', 'old'], false);
await archiveCase('background workspace opt-in', { limit: 1, includeBackground: true }, ['background'], true, ['bg-agent']);
await archiveCase('exact old workspace survives recency cutoff', { limit: 1, workspaceId: 'old' }, ['old'], false);
await archiveCase('agent query includes latest plus at most four matches', { limit: 1, query: 'needle' }, ['b'], false, ['b-latest', 'b-6', 'b-5', 'b-4', 'b-3']);
await archiveCase('workspace query includes only latest agent', { limit: 1, query: 'Beta' }, ['b'], false, ['b-latest']);
await archiveCase('branch query', { limit: 1, query: 'ancient-branch' }, ['old'], false);
await archiveCase('query matching happens before hasMore', { limit: 1, query: 'not-present-unique-value' }, [], false);
await archiveCase('removed project cannot be restored', { limit: 1, workspaceId: 'orphan' }, [], false);

const native = { kind: 'tool', name: 'read' };
const mcp = { kind: 'mcp', server: 's1', tool: 'read' };
const cases = [
  ['no policy asks a person', undefined, { name: 'read' }, null],
  ['native exact identity', { preapproved: [native] }, { name: 'read' }, { behavior: 'allow' }],
  ['native name never matches MCP', { preapproved: [native] }, { name: 'read', mcp: { server: 's1', tool: 'read' } }, null],
  ['MCP exact identity', { preapproved: [mcp] }, { name: 'display name', mcp: { server: 's1', tool: 'read' } }, { behavior: 'allow' }],
  ['same MCP tool on another server requires approval', { preapproved: [mcp] }, { name: 'read', mcp: { server: 's2', tool: 'read' } }, null],
  ['allow wins over unmatched deny', { preapproved: [native], unmatched: 'deny' }, { name: 'read' }, { behavior: 'allow' }],
  ['unmatched deny trims the message', { preapproved: [], unmatched: 'deny', denyMessage: '  fixture refusal  ' }, { name: 'write' }, { behavior: 'deny', message: 'fixture refusal' }],
];
for (const [name, config, request, expected] of cases) {
  const answer = policy.answerFromToolPolicy(config, request);
  assert.deepEqual(answer, expected, name);
  results.push({ name, kind: 'tool_policy', config: config ?? null, request, output: answer });
}
const denied = policy.answerFromToolPolicy({ preapproved: [], unmatched: 'deny', denyMessage: ' ' }, { name: 'write' });
assert.equal(denied.behavior, 'deny');
assert(denied.message.trim().length > 0);
results.push({ name: 'deny always carries nonempty provider-safe message', kind: 'tool_policy', output: denied });
const inherited = policy.inheritToolPolicy({ preapproved: [native], unmatched: 'ask' }, { preapproved: [mcp], unmatched: 'deny', denyMessage: 'parent refusal' });
assert.deepEqual(inherited, { preapproved: [native], unmatched: 'deny', denyMessage: 'parent refusal' });
assert.deepEqual(policy.preapprovedMcpTools(inherited), []);
results.push({ name: 'child inherits refusal but never parent approvals', kind: 'tool_policy_inheritance', output: inherited });

for (const [epoch, count, expected] of [['fixture-e', 0, 'fixture-e'], ['fixture-e', 1, 'fixture-e.r1'], ['fixture-e.r2', 3, 'fixture-e.r2.r3']]) {
  assert.equal(rewind.legacyWireEpoch(epoch, count), expected);
  results.push({ name: 'legacy epoch emission', kind: 'legacy_rewind', epoch, count, output: expected });
}
for (const [epoch, expectedEpoch, count] of [['fixture-e', 'fixture-e', 0], ['fixture-e.r12', 'fixture-e', 12], ['fixture-e.r0', 'fixture-e.r0', 0], ['fixture-e.r01', 'fixture-e.r01', 0], ['fixture-e.r2.r3', 'fixture-e.r2', 3]]) {
  const actual = rewind.readLegacyWireCursor({ epoch, seq: 17 });
  assert.deepEqual(actual, { epoch: expectedEpoch, seq: 17, retirementCount: count });
  results.push({ name: 'legacy cursor retirement count', kind: 'legacy_rewind', input: { epoch, seq: 17 }, output: actual });
}
const output = JSON.stringify({ reference: '@getpaseo/server@0.21.0', scope: 'real pure-helper outputs only; Rust RPC implementation remains pending', cases: results }, null, 2) + '\n';
const file = join(repo, 'tests/fixtures/rp-3h-v021/behavior-results.json');
if (mode === '--check') assert.equal(await readFile(file, 'utf8'), output, 'behavior contract drifted');
else await writeFile(file, output);
console.log(JSON.stringify({ ok: true, mode, cases: results.length, archive_cases: 9, tool_policy_cases: 9, legacy_epoch_cases: 8, production_access: false, network: false }));
