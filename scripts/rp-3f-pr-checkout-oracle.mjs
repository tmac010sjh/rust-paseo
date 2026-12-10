#!/usr/bin/env node
// Offline reference oracle: only reads installed Node modules. Injected forge
// services return fixed facts; no daemon, subprocess, API, credentials or model.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import path from 'node:path';

const root = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
const resources = {
  schema: 'protocol/dist/messages.js',
  intent: 'server/dist/server/server/resolve-worktree-creation-intent.js',
  core: 'server/dist/server/server/worktree-core.js',
  refs: 'server/dist/server/utils/change-request-checkout.js',
  github: 'server/dist/server/services/github-service.js',
  gitlab: 'server/dist/server/services/gitlab-service.js',
  gitea: 'server/dist/server/services/gitea-service.js',
  registry: 'server/dist/server/services/forge-registry.js',
};
const sources = Object.fromEntries(await Promise.all(Object.entries(resources).map(async ([key, file]) => [key, await readFile(path.join(root, file), 'utf8')])));
const { WorkspaceCreateRequestSchema } = await import(pathToFileURL(path.join(root, resources.schema)));
const { resolveWorktreeCreationIntent } = await import(pathToFileURL(path.join(root, resources.intent)));
const { buildPullHeadCheckoutRefs } = await import(pathToFileURL(path.join(root, resources.refs)));
const cases = [];
for (const forge of ['github', 'gitlab', 'gitea', 'forgejo', 'codeberg']) {
  const checkoutRefs = forge === 'gitlab'
    ? [{ remoteName: 'origin', remoteRef: 'refs/merge-requests/42/head' }]
    : buildPullHeadCheckoutRefs(42);
  assert.equal(checkoutRefs[0].remoteRef, forge === 'gitlab' ? 'refs/merge-requests/42/head' : 'refs/pull/42/head');
  for (const action of [undefined, 'checkout', 'branch-off']) {
    const fetched = [];
    let requestedNumber;
    const deps = {
      forge,
      forgeService: {
        getPullRequestCheckoutTarget: async ({ number }) => {
          requestedNumber = number;
          return { number, baseRefName: 'main', headRefName: 'topic', isCrossRepository: false, headRefKind: 'branch', checkoutRefs };
        },
      },
      resolveDefaultBranch: async () => 'main',
      fetchRef: async (request) => { fetched.push(request); return 'origin'; },
    };
    const source = { kind: 'worktree', cwd: '/fixture/repo', ...(action ? { action } : {}), checkoutSource: { kind: 'change_request', number: 42, forge }, githubPrNumber: 999, ...(action === 'branch-off' ? { branchName: 'stacked' } : {}) };
    const parsed = WorkspaceCreateRequestSchema.parse({ type: 'workspace.create.request', requestId: 'oracle', source });
    const intent = await resolveWorktreeCreationIntent(parsed.source, '/fixture/repo', deps);
    assert.equal(requestedNumber, 42, 'checkoutSource wins over legacy');
    assert.equal(intent.kind, action === 'branch-off' ? 'branch-off' : 'checkout-change-request');
    assert.equal(fetched.length, action === 'branch-off' ? 2 : 0);
    cases.push({ forge, action: action ?? 'omitted', kind: intent.kind, firstRemoteRef: checkoutRefs[0].remoteRef, headRef: intent.headRef ?? null, branchName: intent.branchName ?? null });
  }
}
// No action plus legacy is checkout, even on a non-GitHub resolved forge.
for (const forge of ['github', 'gitlab']) {
  const deps = { forge, forgeService: { getPullRequestCheckoutTarget: async ({ number }) => ({ number, headRefName:'topic', baseRefName:'main', isCrossRepository:false }) } };
  const intent = await resolveWorktreeCreationIntent({ githubPrNumber: 42 }, '/fixture/repo', deps);
  assert.equal(intent.kind, 'checkout-change-request'); assert.equal(intent.forge, forge);
}
const schema = (source) => WorkspaceCreateRequestSchema.safeParse({ type:'workspace.create.request', requestId:'schema', source:{ kind:'worktree', cwd:'/fixture/repo', ...source } }).success;
for (const number of [0, -1, 1.5, '42', null, 9007199254740992]) {
  assert.equal(schema({ checkoutSource:{ kind:'change_request', number } }), false);
}
for (const text of ['42.0', '4.2e1']) {
  const number = JSON.parse(text);
  assert.equal(schema({ checkoutSource:{ kind:'change_request', number } }), true);
  assert.equal(schema({ githubPrNumber:number }), true);
}
assert.equal(schema({ action:'checkout_pr', githubPrNumber:42 }), false);
assert.equal(schema({ checkoutSource:{ kind:'change_request', number:42 } }), true);
assert.equal(schema({ checkoutSource:{ kind:'change_request', number:42, forge:'unknown' } }), true);
await assert.rejects(() => resolveWorktreeCreationIntent({ checkoutSource:{ kind:'change_request', number:42, forge:'gitlab' } }, '/fixture/repo', { forge:'github' }), { name:'CheckoutSourceForgeMismatchError' });
// Verify actual adapter/ref/default facts rather than guessing from forge names.
assert.match(sources.core, /fall back to GitHub, the wire-default forge/);
assert.match(sources.github, /remoteRef: `refs\/pull\/\$\{pullRequest.number\}\/head`/);
assert.match(sources.gitlab, /remoteRef: `refs\/merge-requests\/\$\{mr.iid\}\/head`/);
assert.match(sources.gitea, /buildPullHeadCheckoutRefs\(summary.number\)/);
for (const forge of ['github', 'gitlab', 'gitea', 'forgejo', 'codeberg']) assert.ok(sources.registry.includes(`"${forge}"`));
const version = JSON.parse(await readFile(path.join(root, 'server/package.json'), 'utf8')).version;
assert.equal(version, '0.18.2');
const report = {
  task:'rp-3f-pr-worktree-checkout', baseline:{ package:'@getpaseo/server', version,
    sourceSha256:Object.fromEntries(Object.entries(sources).map(([key, text]) => [resources[key], createHash('sha256').update(text).digest('hex')])) },
  offline:true, externalApiCalls:0, credentialsRead:false, cases,
  assertions:{ legacyUsesResolvedForge:true, checkoutSourcePrecedence:true, omittedActionChecksOut:true, branchOffFetchesHead:true, defaultForge:'github', invalidNumbersRejected:true, integerJsonNumberRepresentationsAccepted:true, legacyCheckoutPrActionRejected:true, forgeMismatchRejected:true },
  profileDifferences:[
    'Rust fetches only configured origin, with verified synthetic refs; no metadata API or origin/upstream ambiguity.',
    'Rust local branch is explicit refName or pr-<n>; API head/base/owner/push tracking metadata are unavailable.',
    'Rust accepts explicitly selected verified forge adapters for local/self-hosted remotes; no host network probing.',
    'Nonempty projectPath cross-project routing is explicitly unsupported.',
  ],
  scope:'Reference intent/schema/ref oracle only. Real Rust Git/Daemon behavior is verified separately; full CLI and official UI are not accepted by this report.',
};
const destination = process.argv[2];
if (!destination) throw new Error('usage: node scripts/rp-3f-pr-checkout-oracle.mjs <report.json>');
await writeFile(destination, `${JSON.stringify(report, null, 2)}\n`);
console.log(JSON.stringify({ task:report.task, version, passed:true, cases:cases.length, offline:true }));
