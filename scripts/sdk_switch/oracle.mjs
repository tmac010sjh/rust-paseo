import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fixture, nativeControl } from './git.mjs';

export const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
export const logger = { child() { return this; }, trace() {}, debug() {}, info() {}, warn() {}, error() {} };

// No paths from Git stderr enter the report. Compare the reason, not a temporary
// directory or a runner-specific command prefix.
export function refusal(error, branch) {
  if (error?.code !== 'UNKNOWN' || typeof error.message !== 'string') return 'invalid';
  if (error.message === `Branch not found: ${branch}`) return 'missing';
  if (/already (?:used by worktree|checked out)/i.test(error.message)) return 'occupied';
  if (/working directory has uncommitted changes/i.test(error.message)) return 'dirty';
  return 'other';
}

export async function loadOracle() {
  for (const name of ['server', 'client', 'protocol']) {
    const pkg = JSON.parse(readFileSync(join(upstream, name, 'package.json'), 'utf8'));
    assert.equal(pkg.name, `@getpaseo/${name}`);
    assert.equal(pkg.version, '0.21.0');
  }
  const server = join(upstream, 'server/dist/server/server');
  const { WorkspaceGitServiceImpl } = await import(`${server}/workspace-git-service.js`);
  const { createGitMutationService } = await import(`${server}/session/git-mutation/git-mutation-service.js`);
  const { CheckoutSession } = await import(`${server}/session/checkout/checkout-session.js`);

  return async spec => {
    const native = nativeControl(spec);
    const repo = fixture(spec, 'upstream');
    assert.deepEqual(repo.before, native.before);
    const cwd = repo.target, branch = spec.branch, requestId = `oracle-${spec.name}`;
    const paseoHome = join(process.cwd(), 'oracle-home');
    const workspaceGitService = new WorkspaceGitServiceImpl({ logger, paseoHome });
    const responses = [];
    try {
      // The handler, ref resolution, worktree status and mutation all run upstream.
      // There are no diff or workspace subscribers in this in-process reference.
      const session = new CheckoutSession({ logger, paseoHome, workspaceGitService,
        gitMutation: createGitMutationService({ workspaceGitService, logger }),
        checkoutDiffManager: { scheduleRefreshForCwd() {} },
        host: { emit: message => responses.push(message), emitWorkspaceUpdateForCwd() {} },
      });
      await session.handleCheckoutSwitchBranchRequest({
        type: 'checkout_switch_branch_request', cwd, branch, requestId,
      });
    } finally { await workspaceGitService.dispose(); }
    assert.equal(responses.length, 1);
    const { type, payload } = responses[0];
    assert.equal(type, 'checkout_switch_branch_response');
    assert.equal(payload.cwd, cwd);
    assert.equal(payload.branch, branch);
    assert.equal(payload.requestId, requestId);
    assert.equal(payload.success, !spec.reject);
    if (spec.reject) {
      assert.equal(payload.source, undefined);
      assert.equal(refusal(payload.error, branch), spec.reject);
    } else {
      assert.equal(payload.source, 'local');
      assert.equal(payload.error, null);
    }
    const expected = repo.snapshot();
    assert.deepEqual(expected, spec.reject ? native.before : native.after);
    return { before: native.before, expected, git: native.outcome, v021: spec.reject ?? native.outcome };
  };
}
