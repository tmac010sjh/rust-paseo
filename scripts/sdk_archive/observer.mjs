// One private, event-only replica per connection. RPC responses are *never*
// used to fill a gap, including when the event beats the mutation response.
export async function observe(peer, trees, checks) {
  const { equal, activeRow, activeRows, page, bounded } = checks;
  const view = new Map();
  const events = [];
  const tag = `${peer.name}.subscription`;
  let initial, pending, fault;
  const handle = peer.client.observeWorkspaces();

  // SDK callbacks may swallow exceptions. Latch the first fault and wake a
  // waiter even if it has not started waiting for its mutation receipt yet.
  function fail(error) {
    fault ??= error;
    pending?.signal.resolve();
  }
  function healthy() { if (fault) throw fault; }
  function apply({ type, payload }) {
    equal(`${tag}.type`, 'workspace_update', type);
    equal(`${tag}.owner`, initial.subscriptionId, payload.subscriptionId);
    const { kind, workspace } = payload;
    const id = kind === 'upsert' ? workspace.id : payload.id;
    const tree = trees.find(t => t.identity?.id === id) ??
      trees.find(t => !t.identity && t.cwd === workspace?.workspaceDirectory);
    equal(`${tag}.knownWorkspace`, true, Boolean(tree));
    const expected = pending?.tree === tree && pending.kind === kind;
    if (kind === 'remove') {
      equal(`${tag}.${tree.slot}.expectedRemove`, true, expected);
      equal(`${tag}.removedProject`, undefined, payload.removedProjectId);
      equal(`${tag}.emptyProject`, tree.identity.projectId, payload.emptyProject?.projectId);
      equal(`${tag}.${tree.slot}.previouslyActive`, true, view.delete(id));
    } else {
      equal(`${tag}.kind`, 'upsert', kind);
      equal(`${tag}.${tree.slot}.expectedUpsert`, true, expected || view.has(id));
      if (workspace.archivingAt != null) {
        equal(`${tag}.${tree.slot}.archiving`, true, pending?.tree === tree && pending.kind === 'remove');
      }
      // A newly created workspace may arrive before its ID is known to the
      // writer. Compare the ID and its full placement at the receipt barrier.
      if (tree.identity) activeRow(tree, workspace, tag);
      view.set(id, workspace);
    }
    events.push({ kind, tree: tree.slot });
    if (expected) {
      pending.id = id;
      pending.signal.resolve();
    }
  }
  const detach = handle.subscribe({
    snapshot(snapshot) {
      try {
        equal(`${tag}.resnapshot`, false, Boolean(initial));
        initial = snapshot;
        page(snapshot, tag);
        for (const row of snapshot.entries) view.set(row.id, row);
      } catch (error) { fail(error); }
    },
    update(event) { try { apply(event); } catch (error) { fail(error); } },
    error: fail,
  });
  const ready = await bounded(`${tag}.ready`, () => handle.ready);
  healthy();
  equal(`${tag}.idAssigned`, true, Boolean(ready.subscriptionId));
  equal(`${tag}.snapshotId`, ready.subscriptionId, initial?.subscriptionId);
  equal(`${tag}.handleId`, ready.subscriptionId, handle.subscriptionId);

  return {
    events,
    arm(tree, kind) {
      healthy();
      equal(`${tag}.pending`, undefined, pending);
      pending = { tree, kind, signal: Promise.withResolvers() };
    },
    async confirm(accepted) {
      healthy();
      const { tree, kind, signal } = pending;
      if (accepted) await bounded(`${tag}.${tree.slot}.${kind}`, () => signal.promise);
      healthy();
      equal(`${tag}.${tree.slot}.${kind}.id`, accepted ? tree.identity.id : undefined, pending.id);
      pending = undefined;
    },
    check(expected) {
      healthy();
      activeRows(expected, [...view.values()], tag);
    },
    async release() {
      await bounded(`${tag}.release`, () => handle.release());
      detach();
      healthy();
      equal(`${tag}.released`, null, handle.subscriptionId);
    },
  };
}
