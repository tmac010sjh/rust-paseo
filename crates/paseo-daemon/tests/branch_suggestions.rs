//! Real, offline Git refs and the same dispatcher for both linked worktrees.
use paseo_daemon::dispatch::SessionDispatcher;
use paseo_git::{GitService, GitServiceOptions};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

// The protocol round-trip serializes committerDate as a JS number (f64).
const DAY: f64 = 86_400.0;
const FIRST: f64 = 1_704_110_400.0;
const WAIT: Duration = Duration::from_secs(10);

async fn git(cwd: &Path, args: &[&str]) {
    git_input(cwd, args, "").await;
}

async fn git_input(cwd: &Path, args: &[&str], input: &str) {
    let mut cmd = Command::new("/usr/bin/git");
    cmd.current_dir(cwd)
        .env_clear()
        .env("HOME", cwd)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .kill_on_drop(true);
    if args[0] == "commit" {
        cmd.env("GIT_COMMITTER_DATE", args.last().unwrap());
    }
    let output = timeout(WAIT, async {
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .await?;
        child.wait_with_output().await
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

struct Repo {
    dispatcher: Arc<SessionDispatcher>,
    main: PathBuf,
    linked: PathBuf,
    _root: TempDir,
}

impl Repo {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let main = root.path().join("main");
        let linked = root.path().join("关联 tree");
        git(root.path(), &["init", "-q", "-b", "main", "main"]).await;
        for day in 1..=3 {
            let date = format!("2024-01-0{day}T12:00:00Z");
            git(&main, &["commit", "--allow-empty", "-qm", &date]).await;
        }
        git(
            &main,
            &["worktree", "add", "-qb", "linked", linked.to_str().unwrap()],
        )
        .await;
        let dispatcher = SessionDispatcher::open(root.path().join("daemon"))
            .await
            .unwrap();
        Self {
            dispatcher,
            main,
            linked,
            _root: root,
        }
    }

    async fn call(&self, cwd: &Path, mut request: Value) -> Value {
        let id = uuid::Uuid::new_v4().to_string();
        request["type"] = json!("branch_suggestions_request");
        request["requestId"] = json!(id);
        request["cwd"] = json!(cwd);
        let mut response = timeout(WAIT, self.dispatcher.dispatch(request))
            .await
            .unwrap();
        assert_eq!(
            response["type"], "branch_suggestions_response",
            "{response}"
        );
        serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
        assert_eq!(response["payload"]["requestId"], id);
        response["payload"].take()
    }

    async fn expect(&self, cwd: &Path, options: Value, names: &[&str]) -> Value {
        let payload = self.call(cwd, options.clone()).await;
        assert!(payload["error"].is_null(), "{payload}");
        assert_eq!(payload["branches"], json!(names), "{cwd:?} {options}");
        let details = &payload["branchDetails"];
        let detail_names: Vec<_> = details
            .as_array()
            .unwrap()
            .iter()
            .map(|item| &item["name"])
            .collect();
        assert_eq!(json!(detail_names), payload["branches"]);
        details.clone()
    }
}

const OLD: &str = "sync/中文-初版";
const NEW: &str = "sync/中文-改名";

#[tokio::test]
async fn first_read_after_each_external_write_sees_the_other_trees_refs() {
    let repo = Repo::new().await;
    let (a, b) = (&repo.main, &repo.linked);
    let query = json!({"query":"sync/中文"});
    for tree in [a, b] {
        repo.expect(tree, query.clone(), &[]).await;
    }
    for (writer, reader, args, names) in [
        (a, b, vec!["branch", OLD], vec![OLD]),
        (b, a, vec!["branch", "-m", OLD, NEW], vec![NEW]),
        (a, b, vec!["branch", "-d", NEW], vec![]),
    ] {
        git(writer, &args).await;
        repo.expect(reader, query.clone(), &names).await;
        repo.expect(writer, query.clone(), &names).await;
    }
}

#[tokio::test]
async fn rename_of_a_packed_branch_removes_the_old_name_immediately() {
    let repo = Repo::new().await;
    git(&repo.main, &["branch", OLD]).await;
    git(&repo.main, &["pack-refs", "--all"]).await;
    let query = json!({"query":"sync/中文"});
    repo.expect(&repo.main, query.clone(), &[OLD]).await;
    git(&repo.linked, &["branch", "-m", OLD, NEW]).await;
    repo.expect(&repo.main, query, &[NEW]).await;
    repo.expect(&repo.main, json!({"query":OLD}), &[]).await;
}

#[tokio::test]
async fn deletion_in_an_existing_nested_namespace_is_visible_immediately() {
    let repo = Repo::new().await;
    git(&repo.main, &["branch", NEW]).await;
    git(&repo.main, &["branch", "sync/keep"]).await;
    let query = json!({"query":"sync/中文"});
    repo.expect(&repo.linked, query.clone(), &[NEW]).await;
    git(&repo.main, &["branch", "-d", NEW]).await;
    repo.expect(&repo.linked, query, &[]).await;
}

#[tokio::test]
async fn ordinary_query_normalizes_and_ranks_before_limiting() {
    let repo = Repo::new().await;
    let (a, b) = (&repo.main, &repo.linked);
    for (name, rev) in [
        ("feature/app", "HEAD~2"),
        ("feature/apple", "HEAD~1"),
        ("feature/apply", "HEAD~1"),
        ("feature/应用", "HEAD~1"),
        ("feature/应用程序", "HEAD~1"),
        ("chore/feature/app", "HEAD"),
        ("fix/应用", "HEAD"),
    ] {
        git(a, &["branch", name, rev]).await;
    }
    git(a, &["tag", "feature/app-tag"]).await;
    let expected = [
        "feature/apple",
        "feature/apply",
        "feature/app",
        "chore/feature/app",
    ];
    for query in [
        "feature/app",
        "  REFS/HEADS/Feature/App  ",
        "origin/feature/app",
        "refs/remotes/origin/feature/app",
    ] {
        repo.expect(a, json!({"query":query}), &expected).await;
    }
    repo.expect(b, json!({"query":"FEATURE/APP", "limit":2}), &expected[..2])
        .await;
    repo.expect(a, json!({"query":"FEATURE/APPLE"}), &expected[..1])
        .await;
    repo.expect(
        b,
        json!({"query":"feature/应用"}),
        &["feature/应用", "feature/应用程序"],
    )
    .await;
    repo.expect(
        a,
        json!({"query":"应用"}),
        &["fix/应用", "feature/应用", "feature/应用程序"],
    )
    .await;
    for query in ["feature/app-tag", "不存在/none"] {
        repo.expect(b, json!({"query":query}), &[]).await;
    }
    repo.expect(
        b,
        json!({"query":"feature/app", "refMode":"exact", "limit":2}),
        &["refs/heads/chore/feature/app", "refs/heads/feature/apple"],
    )
    .await;
}

#[tokio::test]
async fn ordinary_folds_only_origin_and_keeps_the_newest_date_and_sources() {
    let repo = Repo::new().await;
    let a = &repo.main;
    git(a, &["branch", "topic/both", "HEAD~2"]).await;
    git(a, &["branch", "topic/local", "HEAD~1"]).await;
    git(a, &["branch", "topic/same"]).await;
    for (name, rev) in [
        ("origin/topic/both", "HEAD"),
        ("origin/topic/same", "HEAD"),
        ("origin/topic/remote", "HEAD~2"),
        ("elsewhere/topic/ignored", "HEAD"),
    ] {
        git(a, &["update-ref", &format!("refs/remotes/{name}"), rev]).await;
    }
    git(
        a,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/topic/both",
        ],
    )
    .await;
    let details = repo
        .expect(
            &repo.linked,
            json!({"query":" ORIGIN/topic "}),
            &["topic/both", "topic/same", "topic/local", "topic/remote"],
        )
        .await;
    assert_eq!(
        details,
        json!([
            {"name":"topic/both", "committerDate":FIRST+2.0*DAY, "hasLocal":true, "hasRemote":true},
            {"name":"topic/same", "committerDate":FIRST+2.0*DAY, "hasLocal":true, "hasRemote":true, "localAhead":0, "localBehind":0},
            {"name":"topic/local", "committerDate":FIRST+DAY, "hasLocal":true, "hasRemote":false},
            {"name":"topic/remote", "committerDate":FIRST, "hasLocal":false, "hasRemote":true}
        ])
    );
    repo.expect(&repo.linked, json!({"query":"HEAD"}), &[])
        .await;
    // Repoint an existing ref, without changing the set of names.
    git(
        a,
        &["update-ref", "refs/remotes/origin/topic/both", "HEAD~2"],
    )
    .await;
    let details = repo
        .expect(&repo.linked, json!({"query":"topic/both"}), &["topic/both"])
        .await;
    assert_eq!(details[0]["committerDate"], FIRST);
    assert_eq!(details[0]["localBehind"], 0);
}

#[tokio::test]
async fn same_time_uses_locale_order_and_non_repositories_are_not_empty_successes() {
    let repo = Repo::new().await;
    for name in ["mix/Zulu", "mix/apple", "mix/Apple", "mix/éclair"] {
        git(&repo.main, &["branch", name]).await;
    }
    repo.expect(
        &repo.main,
        json!({"query":"\u{feff} Mix/ "}),
        &["mix/apple", "mix/Apple", "mix/éclair", "mix/Zulu"],
    )
    .await;
    let outside = tempfile::tempdir().unwrap();
    let payload = repo.call(outside.path(), json!({})).await;
    assert_eq!(payload["branches"], json!([]));
    assert_eq!(payload["branchDetails"], json!([]));
    assert!(!payload["error"].as_str().unwrap().is_empty());
}

#[tokio::test]
async fn exact_matches_full_refs_without_prefix_priority_or_origin_folding() {
    let repo = Repo::new().await;
    let a = &repo.main;
    git(a, &["branch", "feature/app", "HEAD~2"]).await;
    git(a, &["branch", "chore/feature/app"]).await;
    git(a, &["branch", "feature/应用"]).await;
    git(a, &["tag", "feature/app"]).await;
    git(
        a,
        &["update-ref", "refs/remotes/upstream/feature/app", "HEAD~1"],
    )
    .await;
    git(
        a,
        &["update-ref", "refs/remotes/origin/feature/app", "HEAD"],
    )
    .await;
    git(
        a,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/feature/app",
        ],
    )
    .await;
    let options = json!({"query":"  FEATURE/APP ", "refMode":"exact"});
    let names = [
        "refs/heads/chore/feature/app",
        "refs/remotes/origin/feature/app",
        "refs/remotes/upstream/feature/app",
        "refs/heads/feature/app",
    ];
    let details = repo.expect(&repo.linked, options, &names).await;
    assert_eq!(
        details[2],
        json!({"name":names[2],"committerDate":FIRST+DAY,"hasLocal":false,"hasRemote":true})
    );
    repo.expect(
        a,
        json!({"query":"refs/heads/feature/应用", "refMode":"exact"}),
        &["refs/heads/feature/应用"],
    )
    .await;
    repo.expect(
        a,
        json!({"query":"refs/remotes/origin/HEAD", "refMode":"exact"}),
        &[],
    )
    .await;
}

#[tokio::test]
async fn default_limit_is_fifty_for_both_modes() {
    let repo = Repo::new().await;
    let refs: String = (0..201)
        .map(|n| format!("create refs/heads/bulk/b{n:03} HEAD\n"))
        .collect();
    git_input(&repo.main, &["update-ref", "--stdin"], &refs).await;
    for (options, prefix, limit) in [
        (json!({}), "", 50),
        (json!({"refMode":"exact"}), "refs/heads/", 50),
        (json!({"limit":200}), "", 200),
        (json!({"refMode":"exact", "limit":1}), "refs/heads/", 1),
    ] {
        let payload = repo.call(&repo.linked, options).await;
        let expected: Vec<_> = (0..limit)
            .map(|n| format!("{prefix}bulk/b{n:03}"))
            .collect();
        assert_eq!(payload["branches"], json!(expected));
        assert_eq!(payload["branchDetails"].as_array().unwrap().len(), limit);
    }
    let git = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let warm = git.branches(&repo.main).await.unwrap();
    let before = git.metrics().git_commands;
    let refs = git.branch_refs(&repo.main, false).await.unwrap();
    assert_eq!(refs.len(), 203);
    assert_eq!(git.metrics().git_commands - before, 1);
    assert!(Arc::ptr_eq(&warm, &git.branches(&repo.main).await.unwrap()));
}
