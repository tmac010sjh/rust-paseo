// v0.21.0: session.handleProjectRenameRequest and DaemonClient.renameProject.
// Difference messages are field labels only. Never include a wire value here.
export class Difference extends Error {}
export function check(ok, field) {
  if (!ok) throw new Difference(field);
}
export function identity(id, field) {
  check(typeof id === 'string' && id.trim().length > 0, field);
  return id;
}

export const cases = [
  { step: 'rename', input: 'Alpha', want: 'Alpha' },
  { step: 'trim', input: ' \t 双端  Beta \n ', want: '双端  Beta' },
  { step: 'unknown', input: 'Not a project', unknown: true },
  { step: 'clear-null', input: null, want: null },
  { step: 'set-before-empty', input: 'Gamma', want: 'Gamma' },
  { step: 'clear-empty', input: '', want: null },
  { step: 'set-before-blank', input: 'Delta', want: 'Delta' },
  { step: 'clear-blank', input: ' \t\n　', want: null },
];

// The public SDK strips accepted, projectId and requestId or throws. Require
// exactly one raw receipt on the caller as well as the matching API outcome.
export function receipt(frames, { requestId, projectId }, test, result) {
  check(frames.length === 1, 'receipt.count');
  const [{ type, payload: p }] = frames;
  check(p?.requestId === requestId, 'receipt.requestId');
  const { error, value } = result;
  if (type === 'rpc_error') {
    check(p.requestType === 'project.rename.request', 'rpc.requestType');
    check(error?.name === 'DaemonRpcError' && error.requestId === requestId &&
      error.requestType === p.requestType && error.code === p.code &&
      error.userMessage === p.error && typeof p.error === 'string' && p.error.trim(), 'rpc.sdk');
    if (p.code === 'UNSUPPORTED_REQUEST') return 'unsupported';
    check(['NOT_FOUND', 'CONFLICT', 'INVALID_REQUEST', 'project_not_found'].includes(p.code), 'rpc.unexpected');
    return 'business_rejected';
  }
  check(type === 'project.rename.response', 'receipt.type');
  check(p.projectId === projectId, 'receipt.projectId');
  if (p.accepted === false) {
    check(p.customName === null && typeof p.error === 'string' && p.error.trim(), 'receipt.rejection');
    check(error?.name === 'Error' && error.message === p.error, 'receipt.sdkRejection');
    return test.unknown && p.error === 'Project not found' ? 'expected_not_found' : 'business_rejected';
  }
  check(!test.unknown && p.accepted === true && p.error === null, 'receipt.accepted');
  check(p.customName === test.want, 'receipt.customName');
  check(!error && value?.customName === test.want, 'receipt.sdkSuccess');
  return 'accepted';
}

// Two unrelated non-Git directories both named "same". Never look up a row
// by display name or rely on the order of a directory page.
export function register(slots, path, row) {
  const projectId = identity(row?.projectId, 'open.projectId');
  const id = identity(row.id, 'open.workspaceId');
  check(!slots.some(s => s.path === path || s.projectId === projectId || s.id === id), 'open.duplicate');
  check(['directory', 'non_git'].includes(row.projectKind), 'open.projectKind');
  const slot = { projectId, id, path, kind: row.projectKind, title: row.title };
  check(row.title == null, 'open.title');
  descriptor(slot, row, null, true);
  slots.push(slot);
}

function descriptor(slot, row, custom, workspace) {
  check(row?.projectId === slot.projectId, 'project.id');
  check(row.projectRootPath === slot.path, 'project.path');
  check(row.projectKind === slot.kind, 'project.kind');
  check(row.projectCustomName === custom, 'project.customName');
  check(row.projectDisplayName === (custom ?? 'same'), 'project.displayName');
  if (workspace) {
    check(row.id === slot.id && row.workspaceDirectory === slot.path, 'workspace.identity');
    check(row.workspaceKind === 'directory', 'workspace.kind');
    check(row.name === 'same' && row.title === slot.title, 'workspace.name');
  } else {
    if (!Object.hasOwn(slot, 'key')) slot.key = row.projectKey;
    check(row.projectKey === slot.key, 'project.key');
  }
}

export function directory(slots, custom, page, workspace) {
  const rows = workspace ? page.entries : page.projects;
  check(slots.length === 2 && rows?.length === 2, 'directory.count');
  if (workspace) {
    const info = page.pageInfo;
    check(info?.hasMore === false && info.nextCursor === null && info.prevCursor === null &&
      (info.totalCount === undefined || info.totalCount === 2), 'directory.partial');
    check(page.emptyProjects?.length === 0, 'directory.emptyProjects');
  }
  for (const slot of slots) {
    const row = rows.find(r => r.projectId === slot.projectId);
    descriptor(slot, row, slot === slots[0] ? custom : null, workspace);
  }
}

// A list refresh or the preceding action's upsert is not evidence of a push.
// Only deltas collected since dispatch may fill this action's two slots.
export function updates(target, custom, events, ids, accepted) {
  const seen = new Set();
  for (const { type, payload } of events) {
    check(accepted, 'update.unexpected');
    check(type === 'workspace_update' || type === 'project.update', 'update.type');
    check(payload.subscriptionId === ids[type] && ids[type], 'update.subscriptionId');
    check(payload.kind === 'upsert', 'update.kind');
    const workspace = type === 'workspace_update';
    descriptor(target, workspace ? payload.workspace : payload.project, custom, workspace);
    seen.add(type);
  }
  return seen.size === 2;
}

export function verdict(actions, coverage) {
  const checkpoints = ['namedReconnect', 'namedRestart', 'clearedReconnect', 'clearedRestart']
    .map(name => coverage?.[name]);
  check(checkpoints.every(value => typeof value === 'boolean'), 'matrix.checkpoints');
  check(actions.length === cases.length && cases.every(({ step, unknown }, i) => {
    const a = actions[i];
    if (a?.step !== step || a.readBack !== true || typeof a.changed !== 'boolean') return false;
    if (a.status === 'accepted') return !unknown && a.peerUpdate === true;
    return !a.changed && a.peerUpdate === false && (['unsupported', 'business_rejected'].includes(a.status) ||
      (unknown && a.status === 'expected_not_found'));
  }), 'matrix.incomplete');
  const count = status => actions.filter(a => a.status === status).length;
  const accepted = count('accepted');
  const changed = actions.filter(a => a.status === 'accepted' && a.changed).length;
  const unsupported = count('unsupported');
  const rejected = count('business_rejected');
  const compatible = changed === cases.length - 1 && count('expected_not_found') === 1 &&
    checkpoints.every(Boolean);
  return { accepted, changed, unsupported, rejected, compatible,
    verdict: compatible ? 'compatible' : unsupported === actions.length ? 'unsupported' :
      !accepted && !unsupported ? 'business_rejected' : 'partial' };
}
