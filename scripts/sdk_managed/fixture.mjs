// Real Git registrations are the independent check on both upstream list implementations.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';

export const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const server = join(upstream, 'server/dist/server');
const subdir = 'src/deep';
const roles = ['main', 'plain', 'rootOnly', 'metadata', 'both'];
const queries = [
  ...['main', 'plain', 'both'].map(role => ['checkout', `${role}-subdir`]),
  ...['main', ...roles.map(role => `${role}-subdir`), 'repoRoot', 'repoRoot-over-cwd']
    .map(query => ['managed', query]),
];
// Interleave same-named branches across repositories, including conflicting inputs.
export const matrix = queries.flatMap(([api, query]) => ['A', 'B'].map(repo => ({ api, query, repo })));

function git(cwd, ...args) {
  return execFileSync('/usr/bin/git', ['-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false',
    '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', ...args], {
    cwd, encoding: 'utf8', timeout: 3000, killSignal: 'SIGKILL', stdio: ['ignore', 'pipe', 'ignore'],
  }).trimEnd();
}

async function repository(root, home, repo, worktree, metadata) {
  const base = join(root, repo);
  const main = join(base, 'project');
  mkdirSync(base);
  git(base, 'init', '-q', '--template=', '-b', 'main', main);
  const managedRoot = await worktree.getPaseoWorktreesRoot(main, home);
  assert.equal(dirname(managedRoot), join(home, 'worktrees'));
  assert.match(managedRoot, /\/[a-z0-9]{8}$/);
  const trees = [];
  for (const role of roles) {
    const label = `${repo}.${role}`;
    const inside = role === 'rootOnly' || role === 'both';
    const marked = role === 'metadata' || role === 'both';
    const path = role === 'main' ? main : join(inside ? managedRoot : base, role);
    if (role !== 'main') git(main, 'worktree', 'add', '-qb', role, path, 'main');
    const cwd = join(path, subdir);
    mkdirSync(cwd, { recursive: true });
    writeFileSync(join(cwd, 'owner'), label);
    git(cwd, 'add', 'owner');
    git(cwd, 'commit', '-qm', label);
    if (marked) await metadata.writePaseoWorktreeMetadata(path, { baseRefName: 'main' });
    const head = git(cwd, 'rev-parse', 'HEAD');
    trees.push({ repo, label, path, cwd, marked, managed: inside || marked, branchName: role, head });
  }
  return { main, trees, byRole: Object.fromEntries(trees.map(t => [t.branchName, t])) };
}

function inputFor({ query, repo }, repos) {
  const { main, byRole } = repos[repo];
  if (query === 'repoRoot') return { repoRoot: main };
  if (query === 'repoRoot-over-cwd') {
    return { repoRoot: main, cwd: repos[repo === 'A' ? 'B' : 'A'].byRole.both.cwd };
  }
  return { cwd: query === 'main' ? main : byRole[query.split('-')[0]].cwd };
}

// Use the unmodified session handler, including repoRoot precedence and wire projection.
async function managedRows(handle, workspaceGitService, input, requestId) {
  const messages = [];
  await handle({ workspaceGitService, emit: msg => messages.push(msg) },
    { type: 'paseo_worktree_list_request', ...input, requestId });
  assert.equal(messages.length, 1);
  const [{ type, payload }] = messages;
  assert.equal(type, 'paseo_worktree_list_response');
  assert.equal(payload.requestId, requestId);
  assert.equal(payload.error, null);
  return payload.worktrees;
}

export async function fixture() {
  const root = process.cwd(), home = join(root, 'daemon');
  assert.match(root, /^\/tmp\/rp-10d-managed-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, home);
  for (const pkg of ['client', 'server', 'protocol']) {
    const manifest = JSON.parse(readFileSync(join(upstream, pkg, 'package.json'), 'utf8'));
    assert.equal(manifest.name, `@getpaseo/${pkg}`);
    assert.equal(manifest.version, '0.21.0');
  }
  const worktree = await import(`${server}/utils/worktree.js`);
  const metadata = await import(`${server}/utils/worktree-metadata.js`);
  const { handlePaseoWorktreeListRequest } = await import(`${server}/server/worktree-session.js`);
  const { WorkspaceGitServiceImpl } = await import(`${server}/server/workspace-git-service.js`);
  const repos = {};
  for (const repo of ['A', 'B']) repos[repo] = await repository(root, home, repo, worktree, metadata);
  const trees = [...repos.A.trees, ...repos.B.trees];
  assert.equal(new Set(trees.map(t => t.head)).size, trees.length);

  async function verifyGit() {
    for (const { main, trees } of Object.values(repos)) {
      assert.equal(git(main, 'remote'), '');
      const registered = git(main, 'worktree', 'list', '--porcelain').split('\n\n');
      const expected = trees.map(t => `worktree ${t.path}\nHEAD ${t.head}\nbranch refs/heads/${t.branchName}`);
      assert.deepEqual(registered.sort(), expected.sort());
      for (const t of trees) {
        assert.equal(git(t.cwd, 'rev-parse', '--path-format=absolute', '--git-common-dir'), join(main, '.git'));
        assert.equal(git(t.cwd, 'status', '--porcelain', '--untracked-files=all'), '');
        assert.equal(readFileSync(join(t.cwd, 'owner'), 'utf8'), t.label);
        assert.equal(await metadata.hasPaseoWorktreeMetadata(t.path), t.marked);
      }
    }
  }
  await verifyGit();
  const require = createRequire(join(upstream, 'server/package.json'));
  const service = new WorkspaceGitServiceImpl({ paseoHome: home, logger: require('pino')({ level: 'silent' }) });
  const checks = [];
  try {
    for (const spec of matrix) {
      const input = inputFor(spec, repos);
      const managed = spec.api === 'managed';
      const rows = managed
        ? await managedRows(handlePaseoWorktreeListRequest, service, input, `oracle-${checks.length}`)
        : await worktree.listGitWorktrees(input);
      const expected = repos[spec.repo].trees.filter(t => !managed || t.managed);
      assert.equal(rows.length, managed ? 3 : 5);
      for (const t of expected) {
        const row = rows.find(r => (managed ? r.worktreePath : r.path) === t.path);
        assert.equal(row.branchName, t.branchName);
        assert.equal(row.head, t.head);
        assert.ok(Date.parse(row.createdAt) > 0);
        if (!managed) assert.equal(row.containsCwd, t.cwd === input.cwd);
      }
      checks.push({ ...spec, input, rows });
    }
  } finally { await service.dispose(); }
  return { trees, checks, verifyGit };
}
