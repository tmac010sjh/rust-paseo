// Compare stable placement and identity on raw values. Timestamps for activity,
// connection-local subscription IDs and the order of active rows are not identity.
export function directory(trees, { equal, fields, request, unsupported }) {
  const [a] = trees;
  const registered = () => trees.filter(t => t.identity);
  const active = () => registered().filter(t => !t.archivedAt);
  function activeRow(tree, row, source = 'receipt') {
    const tag = `${source}.${tree.slot}`;
    fields(tag, tree.identity, row);
    if (row.branch !== undefined) equal(`${tag}.branch`, tree.branch, row.branch);
    if (row.gitRuntime) fields(`${tag}.git`, { currentBranch: tree.branch, isDirty: false }, row.gitRuntime);
  }
  function activeRows(expected, entries, source) {
    equal(`${source}.count`, expected.length, entries.length);
    for (const tree of expected) {
      const row = entries.find(r => r.id === tree.identity.id);
      activeRow(tree, row, source);
      equal(`${source}.${tree.slot}.archivingAt`, null, row.archivingAt);
    }
  }
  function page(result, tag, filtered) {
    fields(`${tag}.page`, { hasMore: false, nextCursor: null, prevCursor: null }, result.pageInfo);
    if (result.pageInfo.totalCount !== undefined) equal(`${tag}.totalCount`, result.entries.length, result.pageInfo.totalCount);
    activeRows(filtered ?? active(), result.entries, tag);
    if (!filtered) {
      // A and B are separate directory projects. Archiving A removes its only
      // workspace, not the project; an empty parent is not an active entry.
      equal(`${tag}.emptyProjects`, a.archivedAt ? 1 : 0, result.emptyProjects.length);
      if (a.archivedAt) fields(`${tag}.emptyProject`, {
        projectId: a.identity.projectId, projectRootPath: a.cwd, projectDisplayName: a.project,
      }, result.emptyProjects[0]);
    }
  }

  async function reconcile(peer) {
    const client = peer.client;
    let archiveReads = 0;
    async function list(key, filter, expected) {
      const result = await request(peer, 'fetchWorkspaces', requestId => client.fetchWorkspaces({ filter, requestId }), key);
      equal(`${key}.unsubscribed`, true, result.subscriptionId == null);
      page(result, key, expected);
    }
    async function archived(key, filter, expected) {
      const result = await request(peer, 'listArchivedWorkspaces', id =>
        client.listArchivedWorkspaces({ limit: 1, ...filter }, id), key);
      if (result === unsupported) return;
      equal(`${key}.hasMore`, false, result.hasMore);
      equal(`${key}.count`, expected ? 1 : 0, result.workspaces.length);
      if (expected) {
        const row = result.workspaces[0];
        fields(key, { workspaceId: a.identity.id, projectId: a.identity.projectId,
          projectName: a.project, name: a.title, branch: a.branch, archivedAt: a.archivedAt }, row);
        equal(`${key}.agents`, 0, row.agents.length);
      }
      archiveReads++;
    }
    await list('all');
    await archived('all', {}, a.archivedAt);
    for (const tree of registered()) {
      const { slot, cwd, title, identity: { id, projectId } } = tree;
      const expected = tree.archivedAt ? [] : [tree];
      await list(`${slot}.project`, { projectId }, expected);
      await list(`${slot}.cwd`, { cwd }, expected);
      await list(`${slot}.query`, { query: title }, expected);
      const detail = await request(peer, 'fetchWorkspace', requestId => client.fetchWorkspace(id, { requestId }), slot);
      if (tree.archivedAt) equal(`${slot}.inactive`, null, detail);
      else activeRow(tree, detail, 'detail');
      await archived(`${slot}.id`, { workspaceId: id }, tree.archivedAt);
      await archived(`${slot}.query`, { query: title }, tree.archivedAt);
      const checkout = await request(peer, 'getCheckoutStatus', requestId => client.getCheckoutStatus(cwd, { requestId }), slot);
      fields(`${slot}.checkout`, { cwd, isGit: true, repoRoot: cwd, currentBranch: tree.branch,
        isPaseoOwnedWorktree: false, isDirty: false, hasRemote: false, error: null }, checkout);
    }
    if (a.identity) {
      await archived('A.branch', { query: a.branch }, a.archivedAt);
      await archived('A.project', { query: a.project }, a.archivedAt);
      await archived('A.exclude', { workspaceId: a.identity.id, query: 'zzzzzzzzzzzzz' }, false);
    }
    return archiveReads;
  }
  return { active, activeRow, activeRows, page, reconcile };
}
