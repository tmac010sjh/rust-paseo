//! CLI checkout-pr acceptance against the real Rust daemon/Git backend.
//! All remotes, homes, providers and listeners are local, isolated fixtures.
use super::{Fixture, failure};
use paseo_daemon::dispatch::SessionDispatcher;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Command,
};

const PROMPT: &str = "PR CLI offline echo";

struct PrRepo {
    repo: PathBuf,
    writer: PathBuf,
    base: String,
    pull_head: String,
    merge_head: String,
}
impl PrRepo {
    fn new(root: &Path) -> Self {
        let repo = root.join("repo 空格");
        let writer = root.join("writer");
        let origin = root.join("origin.git");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "main"]);
        std::fs::write(repo.join("content"), "base\n").unwrap();
        git(&repo, &["add", "content"]);
        git(&repo, &["commit", "-m", "base"]);
        let base = git(&repo, &["rev-parse", "HEAD"]);
        git(root, &["init", "--bare", origin.to_str().unwrap()]);
        git(
            &repo,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        git(&repo, &["push", "origin", "main"]);
        // Only the separate writer has the PR commits before the daemon fetch.
        git(
            root,
            &[
                "clone",
                "--branch",
                "main",
                origin.to_str().unwrap(),
                writer.to_str().unwrap(),
            ],
        );
        git(&writer, &["checkout", "-b", "fixture-head"]);
        std::fs::write(writer.join("content"), "pull head\n").unwrap();
        git(&writer, &["commit", "-am", "pull head"]);
        let pull_head = git(&writer, &["rev-parse", "HEAD"]);
        git(&writer, &["push", "origin", "HEAD:refs/pull/42/head"]);
        std::fs::write(writer.join("content"), "merge-request head\n").unwrap();
        git(&writer, &["commit", "-am", "merge-request head"]);
        let merge_head = git(&writer, &["rev-parse", "HEAD"]);
        git(
            &writer,
            &["push", "origin", "HEAD:refs/merge-requests/42/head"],
        );
        assert_eq!(git(&repo, &["rev-list", "--all"]), base);
        Self {
            repo,
            writer,
            base,
            pull_head,
            merge_head,
        }
    }
    fn update_pull_head(&self) -> String {
        std::fs::write(self.writer.join("content"), "updated pull head\n").unwrap();
        git(&self.writer, &["commit", "-am", "updated pull head"]);
        git(&self.writer, &["push", "origin", "HEAD:refs/pull/42/head"]);
        git(&self.writer, &["rev-parse", "HEAD"])
    }
    fn snapshot(&self) -> (String, String) {
        (
            git(&self.repo, &["worktree", "list", "--porcelain"]),
            git(
                &self.repo,
                &["for-each-ref", "--format=%(refname) %(objectname)"],
            ),
        )
    }
    fn assert_main_untouched(&self) {
        assert_eq!(git(&self.repo, &["rev-parse", "HEAD"]), self.base);
        assert_eq!(git(&self.repo, &["branch", "--show-current"]), "main");
        assert_eq!(
            std::fs::read_to_string(self.repo.join("content")).unwrap(),
            "base\n"
        );
        assert!(git(&self.repo, &["status", "--porcelain"]).is_empty());
        assert!(git(&self.repo, &["for-each-ref", "refs/paseo/"]).is_empty());
    }
}
fn git(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("/usr/bin/git")
        .env_clear()
        .env("HOME", cwd)
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "CLI fixture")
        .env("GIT_AUTHOR_EMAIL", "cli-fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "CLI fixture")
        .env("GIT_COMMITTER_EMAIL", "cli-fixture@example.invalid")
        .current_dir(cwd)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "isolated git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn assert_checkout(
    f: &Fixture,
    repo: &PrRepo,
    run: &Value,
    head: &str,
    content: &str,
    branch: &str,
) -> (String, Value) {
    let id = run["agentId"].as_str().unwrap();
    assert_eq!(run["provider"], "pi");
    assert_eq!(run["title"], "PR CLI");
    let cwd = Path::new(run["cwd"].as_str().unwrap());
    assert!(cwd.starts_with(f.home.path().join("worktrees")));
    assert_eq!(git(cwd, &["rev-parse", "HEAD"]), head);
    assert_eq!(git(cwd, &["branch", "--show-current"]), branch);
    assert_eq!(
        std::fs::read_to_string(cwd.join("content")).unwrap(),
        content
    );
    let inspected = f.invoke(&["inspect", id, "--json"]);
    assert_eq!(inspected["Id"], id);
    assert_eq!(inspected["Cwd"], run["cwd"]);
    assert_eq!(inspected["Status"], "idle");
    let agent = f.dispatcher.storage().agents.get(id).unwrap();
    assert_eq!(agent.cwd, cwd.to_str().unwrap());
    let workspace_id = agent.workspace_id.as_deref().unwrap();
    let stored = f.dispatcher.storage().workspaces.get(workspace_id).unwrap();
    assert_eq!(stored["cwd"], run["cwd"]);
    assert_eq!(stored["kind"], "worktree");
    assert_eq!(stored["mainRepoRoot"], json!(repo.repo));
    assert_eq!(stored["isPaseoOwnedWorktree"], true);
    assert_eq!(stored["branch"], branch);
    assert_eq!(stored["displayName"], branch);
    assert_eq!(stored["title"], "PR CLI");
    assert!(stored["baseBranch"].is_null());
    let listed = f.invoke(&["workspace", "ls", "--json"]);
    let row = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["workspaceId"] == workspace_id)
        .unwrap();
    assert_eq!(row["cwd"], run["cwd"]);
    assert_eq!(row["isolation"], "worktree");
    assert_eq!(row["name"], stored["title"]);
    let logs = f.invoke(&["logs", id, "--filter", "user", "--json"]);
    assert_eq!(logs["items"].as_array().unwrap().len(), 1);
    assert_eq!(logs["items"][0]["text"], PROMPT);
    repo.assert_main_untouched();
    (id.to_owned(), (*stored).clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_pr_checkout_fetches_forge_heads_refreshes_and_persists() {
    let f = Fixture::new().await;
    let repo = PrRepo::new(f.cwd.path());
    let mut persisted = Vec::new();
    for (index, forge) in [
        None,
        Some("github"),
        Some("gitlab"),
        Some("gitea"),
        Some("forgejo"),
        Some("codeberg"),
    ]
    .into_iter()
    .enumerate()
    {
        if index == 1 {
            // Exercise the same PR path over Unix first, then authenticated WS.
            std::fs::write(
                f.home.path().join("paseo.pid"),
                json!({"pid":std::process::id(),"listen":f.endpoint}).to_string(),
            )
            .unwrap();
        }
        let mut args = vec![
            "run",
            PROMPT,
            "--provider",
            "pi",
            "--title",
            "PR CLI",
            "--cwd",
            repo.repo.to_str().unwrap(),
            "--new-workspace",
            "worktree",
            "--worktree-mode",
            "checkout-pr",
            "--pr-number",
            "42",
            "--wait-timeout",
            "5s",
            "--json",
        ];
        if let Some(forge) = forge {
            args.extend(["--forge", forge]);
        }
        if index == 0 {
            args.push("--no-wait");
        }
        let run = f.invoke(&args);
        if index == 0 {
            assert!(matches!(
                run["status"].as_str(),
                Some("created" | "running")
            ));
            f.idle(run["agentId"].as_str().unwrap()).await;
        } else {
            assert_eq!(run["status"], "completed");
        }
        let (head, content) = if forge == Some("gitlab") {
            (&repo.merge_head, "merge-request head\n")
        } else {
            (&repo.pull_head, "pull head\n")
        };
        let branch = if index == 0 {
            "pr-42".to_owned()
        } else {
            format!("pr-42-{index}")
        };
        persisted.push(assert_checkout(&f, &repo, &run, head, content, &branch));
    }
    let updated_head = repo.update_pull_head();
    let updated = f.invoke(&[
        "run",
        PROMPT,
        "--provider",
        "pi",
        "--title",
        "PR CLI",
        "--cwd",
        repo.repo.to_str().unwrap(),
        "--worktree",
        "refreshed-pr",
        "--worktree-mode",
        "checkout-pr",
        "--pr-number",
        "42",
        "--wait-timeout",
        "5s",
        "--json",
    ]);
    assert_eq!(updated["status"], "completed");
    assert!(updated["cwd"].as_str().unwrap().ends_with("/refreshed-pr"));
    persisted.push(assert_checkout(
        &f,
        &repo,
        &updated,
        &updated_head,
        "updated pull head\n",
        "pr-42-6",
    ));
    for (_, ws) in &persisted[..6] {
        let expected = if ws["branch"] == "pr-42-2" {
            &repo.merge_head
        } else {
            &repo.pull_head
        };
        assert_eq!(
            git(
                Path::new(ws["cwd"].as_str().unwrap()),
                &["rev-parse", "HEAD"]
            ),
            *expected
        );
    }
    assert_eq!(
        f.invoke(&["ls", "--all", "--global", "--json"])
            .as_array()
            .unwrap()
            .len(),
        7
    );
    assert_eq!(
        f.invoke(&["workspace", "ls", "--json"])
            .as_array()
            .unwrap()
            .len(),
        7
    );
    assert_eq!(
        f.invoke(&["project", "ls", "--json"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(repo.snapshot().0.matches("worktree ").count(), 8);
    let Fixture {
        home,
        cwd,
        dispatcher,
        server,
        ..
    } = f;
    server.shutdown().await.unwrap();
    drop(dispatcher);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(reopened.storage().workspaces.list_all().len(), 7);
    for (id, ws) in persisted {
        let stored = reopened
            .storage()
            .workspaces
            .get(ws["workspaceId"].as_str().unwrap())
            .unwrap();
        assert_eq!(*stored, ws);
        let agent = reopened.storage().agents.get(&id).unwrap();
        assert_eq!(agent.cwd, ws["cwd"].as_str().unwrap());
        assert_eq!(agent.workspace_id.as_deref(), ws["workspaceId"].as_str());
    }
    repo.assert_main_untouched();
    reopened.shutdown().await;
    drop(reopened);
    drop(cwd);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_pr_checkout_failures_leave_no_agent_workspace_branch_or_worktree() {
    let f = Fixture::new().await;
    let repo = PrRepo::new(f.cwd.path());
    let cases: &[(&[&str], &str)] = &[
        (&["--pr-number", "404"], "INTERNAL_ERROR"),
        (
            &["--pr-number", "42", "--forge", "unknown-forge"],
            "UNSUPPORTED_REQUEST",
        ),
        (
            &["--pr-number", "42", "--worktree-slug", "../escape"],
            "INVALID_REQUEST",
        ),
    ];
    for (extra, code) in cases {
        let snapshot = repo.snapshot();
        let mut args = vec![
            "run",
            PROMPT,
            "--provider",
            "pi",
            "--cwd",
            repo.repo.to_str().unwrap(),
            "--new-workspace",
            "worktree",
            "--worktree-mode",
            "checkout-pr",
            "--no-wait",
            "--json",
        ];
        args.extend_from_slice(extra);
        failure(f.command(&args).output().unwrap(), code);
        assert_eq!(f.invoke(&["ls", "--all", "--global", "--json"]), json!([]));
        assert_eq!(f.invoke(&["workspace", "ls", "--json"]), json!([]));
        assert_eq!(f.invoke(&["project", "ls", "--json"]), json!([]));
        assert_eq!(repo.snapshot(), snapshot);
        let worktrees = f.home.path().join("worktrees");
        if worktrees.exists() {
            assert_eq!(std::fs::read_dir(worktrees).unwrap().count(), 0);
        }
        assert!(!f.home.path().join("peer.jsonl").exists());
        repo.assert_main_untouched();
    }
    f.server.shutdown().await.unwrap();
}
