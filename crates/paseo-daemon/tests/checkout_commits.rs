//! Real v0.21 SDK -> authenticated session -> Git, with no running daemon prerequisite.
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::DaemonSessionMessage;
use serde_json::json;
use std::time::Duration;
use tokio::{process::Command, time::timeout};

// Keep the oracle independent of the daemon's `log --raw --numstat` parser. Use
// native revision walks for membership/order and the actual v0.21 server for
// full record comparison, including fields the SDK does not render in the UI.
const SDK: &str = r#"
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
for (const pkg of ['client', 'server']) {
  assert.equal(JSON.parse(readFileSync(`${upstream}/${pkg}/package.json`)).version, '0.21.0');
}
const { createHostClient } = await import(`${upstream}/client/dist/node/index.js`);
const reference = await import(`${upstream}/server/dist/server/utils/checkout-git.js`);
const root = process.cwd(), repo = join(root, 'repo'), paseoHome = process.env.PASEO_HOME;
assert.equal(root, process.env.HOME);
mkdirSync(repo);
const client = createHostClient(process.argv[1], {
  clientId: 'checkout-commits-test', clientType: 'cli',
  localCredential: () => readFileSync(join(paseoHome, 'local-credential'), 'utf8').trim(),
  connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
  logger: { debug() {}, info() {}, warn() {}, error() {} },
});
const git = (...args) => execFileSync('/usr/bin/git', args, {
  cwd: repo, encoding: 'utf8', timeout: 3000, stdio: ['ignore', 'pipe', 'ignore'],
}).trimEnd();
const write = (name, body) => writeFileSync(join(repo, name), body);
function commit(subject) {
  git('add', '-A');
  git('commit', '-q', '--allow-empty', '-m', subject);
}
const revs = (...args) => git('rev-list', ...args).split('\n').filter(Boolean);
async function check(label, baseRef, workspace, context, cwd = repo) {
  const actual = await client.listCheckoutCommits(cwd, `list-${label}`);
  assert.deepEqual(actual, await reference.listCheckoutCommits({cwd, context: {paseoHome}}), label);
  assert.equal(actual.baseRef, baseRef, label);
  const work = baseRef ? revs(`${baseRef}..HEAD`) : [];
  const base = context ? revs('-10', baseRef ? git('merge-base', baseRef, 'HEAD') : 'HEAD') : [];
  assert.deepEqual([work.length, base.length], [workspace, context], label);
  const remote = new Set(revs('--remotes'));
  assert.deepEqual(actual.commits.map(c => [c.sha, c.isOnBase, c.isOnRemote]),
    [...work, ...base].map((sha, i) => [sha, i >= workspace, remote.has(sha)]), label);
  return actual.commits;
}
try {
  await client.connect();
  git('init', '-q', '-b', 'main');
  git('config', 'user.name', 'History Test');
  git('config', 'user.email', 'test@example.invalid');
  await check('nonrepo', null, 0, 0, root);
  await check('unborn', null, 0, 0);
  write('binary', Buffer.from([0, 1, 2]));
  write('old name', 'a\nb\nc\nd\ne\nf\n');
  commit('root');
  for (let i = 2; i <= 11; i++) {
    write('notes', `${i}\n`);
    commit(`base-${i}`);
    if (i === 7) git('update-ref', 'refs/remotes/offline/published', 'HEAD');
    if (i >= 9) {
      const entries = await check(`base-${i}`, null, 0, Math.min(10, i));
      if (i === 9) assert.deepEqual(entries.at(-1).files[0],
        {path: 'binary', status: 'added', additions: 0, deletions: 0});
    }
  }
  git('switch', '-q', '--detach');
  await check('detached', null, 0, 0);
  git('switch', '-q', 'main');
  git('branch', 'topic');
  write('excluded', 'main only\n');
  commit('not part of the comparison');
  git('update-ref', 'refs/remotes/origin/main', 'main');
  git('switch', '-q', 'topic');
  const renamed = '\x1e新\tname\n.txt';
  git('mv', 'old name', renamed);
  write(renamed, 'a\nb\nc\nd\ne\nedit\n');
  commit('rename\t\x1e');
  git('rm', '-q', 'binary');
  commit('delete');
  commit('empty');
  for (let i = 4; i <= 8; i++) {
    write('notes', `topic ${i}\n`);
    commit(`topic-${i}`);
  }
  git('switch', '-qc', 'side');
  write('side', 'from side\n');
  commit('side');
  git('switch', '-q', 'topic');
  write('first', 'on first parent\n');
  commit('first');
  git('merge', '-q', '--no-ff', '-m', 'merge', 'side');
  const clean = await check('merge', 'main', 11, 10);
  assert.equal(new Set(clean.map(c => c.authorDate)).size, 1);
  assert.deepEqual(clean[0].files, [{path: 'side', status: 'added', additions: 1, deletions: 0}]);
  assert.deepEqual(clean.find(c => c.subject === 'empty').files, []);
  assert.deepEqual(clean.find(c => c.subject.startsWith('rename')).files,
    [{path: renamed, status: 'renamed', additions: 1, deletions: 1}]);
  write('notes', 'index\n');
  git('add', 'notes');
  write('notes', 'working tree\n');
  write('scratch', 'untracked\n');
  mkdirSync(join(repo, 'sub'));
  const dirty = git('status', '--porcelain');
  assert.equal(dirty, 'MM notes\n?? scratch');
  assert.deepEqual(await check('dirty', 'main', 11, 10, join(repo, 'sub')), clean);
  assert.equal(git('status', '--porcelain'), dirty);
  assert.equal(git('show', ':notes'), 'index');
  assert.equal(readFileSync(join(repo, 'notes'), 'utf8'), 'working tree\n');

  const ahead = git('commit-tree', 'main^{tree}', '-p', 'main', '-m', 'remote ahead');
  git('update-ref', 'refs/remotes/origin/main', ahead);
  await check('ahead', 'origin/main', 11, 10);
  git('remote', 'add', 'fork', repo);
  git('update-ref', 'refs/remotes/fork/main', 'HEAD^1');
  git('branch', '--set-upstream-to=fork/main', 'main');
  await check('tracked', 'refs/remotes/fork/main', 2, 10);
  const unrelated = git('commit-tree', 'main^{tree}', '-m', 'unrelated root');
  git('update-ref', 'refs/remotes/fork/main', unrelated);
  await check('unrelated', 'refs/remotes/fork/main', 22, 0);

  // The linked checkout and topic currently share the same HEAD, but the
  // checkout's stored, qualified ref must override the repository default.
  const linked = join(root, 'linked');
  git('worktree', 'add', '-q', '-b', 'review', linked, 'HEAD');
  const admin = join(git('-C', linked, 'rev-parse', '--absolute-git-dir'), 'paseo');
  mkdirSync(admin);
  const store = baseRef => writeFileSync(join(admin, 'worktree.json'), JSON.stringify({
    version: 1, baseRefName: 'retired', baseRef,
  }));
  store('refs/heads/main');
  await Promise.all([
    check('exact', 'refs/heads/main', 11, 10, linked),
    check('other-request-id', 'refs/remotes/fork/main', 22, 0),
  ]);
  store('refs/heads/retired');
  const missing = {message: 'Base ref not found: refs/heads/retired'};
  await assert.rejects(reference.listCheckoutCommits({cwd: linked, context: {paseoHome}}), missing);
  await assert.rejects(client.listCheckoutCommits(linked, 'missing-base'), missing);
  store(undefined);
  await check('legacy-fallback', 'refs/remotes/fork/main', 22, 0, linked);
  git('update-ref', 'refs/remotes/origin/stable', 'side');
  git('symbolic-ref', 'refs/remotes/origin/HEAD', 'refs/remotes/origin/stable');
  await check('origin-head', 'origin/stable', 2, 10);
} finally {
  await client.close();
}
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_matches_git_and_v021_on_real_histories() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("daemon");
    let dispatch = SessionDispatcher::open(&home).await.unwrap();
    dispatch
        .storage()
        .home
        .rotate_local_credential()
        .await
        .unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatch,
        LocalCredential::load(&home).await.unwrap(),
    )
    .await
    .unwrap();
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback() && !matches!(addr.port(), 0 | 6767));
    let mut node = Command::new("node");
    node.current_dir(root.path())
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", root.path())
        .env("TMPDIR", root.path())
        .env("PASEO_HOME", &home)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_ALLOW_PROTOCOL", "file")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_AUTHOR_DATE", "1700000000 +0530")
        .env("GIT_COMMITTER_DATE", "1700000000 +0530")
        .args(["--input-type=module", "-e", SDK, &addr.to_string()])
        .kill_on_drop(true);
    let result = timeout(Duration::from_secs(40), node.output()).await;
    server.shutdown().await.unwrap();
    let output = result.expect("SDK timeout").expect("start Node SDK");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn oversized_history_is_a_correlated_checkout_error_not_a_partial_result() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().join("repo");
    std::fs::create_dir(&cwd).unwrap();
    let dispatcher = SessionDispatcher::open(root.path().join("daemon"))
        .await
        .unwrap();
    let git = |args: &[&str]| {
        let mut command = Command::new("/usr/bin/git");
        command
            .current_dir(&cwd)
            .env_clear()
            .env("HOME", root.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
            ])
            .args(args)
            .kill_on_drop(true);
        command
    };
    assert!(
        git(&["init", "-q", "-b", "main"])
            .status()
            .await
            .unwrap()
            .success()
    );
    for (id, subject) in [
        // Git stays below 1 MiB; JSON escaping alone crosses the wire budget.
        ("escaped", "\x01".repeat(360 * 1024)),
        ("raw", "a".repeat(1024 * 1024)),
    ] {
        std::fs::write(root.path().join("subject"), subject).unwrap();
        assert!(
            git(&["commit", "-q", "--allow-empty", "-F", "../subject"])
                .status()
                .await
                .unwrap()
                .success()
        );
        let request = json!({"type":"checkout.commits.list.request","requestId":id,"cwd":cwd});
        let response = timeout(Duration::from_secs(15), dispatcher.dispatch(request))
            .await
            .unwrap();
        serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
        assert_eq!(
            response,
            json!({"type":"checkout.commits.list.response","payload":{
                "requestId":id,"cwd":cwd,"baseRef":null,"commits":[],
                "error":{"code":"UNKNOWN","message":"Commit history exceeded the git output limit"}
            }})
        );
    }
}
