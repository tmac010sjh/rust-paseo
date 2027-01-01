//! Real Git, local bare remotes, isolated HOME; never a forge API.
#[cfg(target_os = "linux")]
mod common;

use paseo_git::{
    ChangeRequestCheckout, ChangeRequestForge, GitError, GitService, GitServiceOptions,
};
use std::{
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tempfile::TempDir;

struct Fixture {
    temp: TempDir,
    repo: PathBuf,
    remote: PathBuf,
    head: String,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo 空格");
        let remote = temp.path().join("remote.git");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "main"]);
        std::fs::write(repo.join("content"), "base\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-m", "base"]);
        git(&repo, &["init", "--bare", remote.to_str().unwrap()]);
        git(
            &repo,
            &["remote", "add", "origin", remote.to_str().unwrap()],
        );
        git(&repo, &["push", "origin", "main"]);
        std::fs::write(repo.join("content"), "PR head\n").unwrap();
        git(&repo, &["commit", "-am", "PR"]);
        let head = git(&repo, &["rev-parse", "HEAD"]);
        for reference in ["refs/pull/42/head", "refs/merge-requests/42/head"] {
            git(&repo, &["push", "origin", &format!("HEAD:{reference}")]);
        }
        // Ordinary checkout stays at the base; only remote PR refs have the head.
        git(&repo, &["checkout", "-b", "local", "HEAD~1"]);
        Self {
            temp,
            repo,
            remote,
            head,
        }
    }
    fn request(&self, forge: Option<ChangeRequestForge>, unique: bool) -> ChangeRequestCheckout {
        ChangeRequestCheckout {
            number: 42,
            forge,
            branch_name: "pr-42".into(),
            unique_branch: unique,
        }
    }
    fn dest(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }
    fn assert_no_staging(&self) {
        assert!(git(&self.repo, &["for-each-ref", "refs/paseo/pr-checkout/"]).is_empty());
    }
}
fn git(cwd: &Path, args: &[&str]) -> String {
    let mut command = Command::new("/usr/bin/git");
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    let output = command
        .current_dir(cwd)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("HOME", cwd)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "Fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "isolated git: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

#[tokio::test]
async fn fetches_real_pr_heads_for_default_and_all_verified_forges_and_invalidates_cache() {
    let f = Fixture::new();
    let service = GitService::default();
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 1);
    for (i, forge) in [
        None,
        Some(ChangeRequestForge::Github),
        Some(ChangeRequestForge::Gitlab),
        Some(ChangeRequestForge::Gitea),
        Some(ChangeRequestForge::Forgejo),
        Some(ChangeRequestForge::Codeberg),
    ]
    .into_iter()
    .enumerate()
    {
        let tree = service
            .create_change_request_worktree(
                &f.repo,
                f.dest(&format!("wt-{i}")),
                f.request(forge, true),
            )
            .await
            .unwrap();
        assert_eq!(tree.head.as_deref(), Some(f.head.as_str()));
        assert_eq!(
            std::fs::read_to_string(tree.path.join("content")).unwrap(),
            "PR head\n"
        );
        assert_eq!(
            service.status(&tree.path).await.unwrap().head.as_deref(),
            Some(f.head.as_str())
        );
        f.assert_no_staging();
    }
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 7);
    assert!(!f.repo.join(".git/FETCH_HEAD").exists());
}

#[tokio::test]
async fn repeated_request_refetches_updated_head_and_missing_ref_never_reuses_previous_checkout() {
    let f = Fixture::new();
    let service = GitService::default();
    let first = service
        .create_change_request_worktree(&f.repo, f.dest("first"), f.request(None, true))
        .await
        .unwrap();
    std::fs::write(f.repo.join("content"), "updated PR head\n").unwrap();
    git(&f.repo, &["commit", "-am", "updated PR"]);
    let updated = git(&f.repo, &["rev-parse", "HEAD"]);
    git(&f.repo, &["push", "origin", "+HEAD:refs/pull/42/head"]);
    let second = service
        .create_change_request_worktree(&f.repo, f.dest("second"), f.request(None, true))
        .await
        .unwrap();
    assert_eq!(first.head.as_deref(), Some(f.head.as_str()));
    assert_eq!(second.head.as_deref(), Some(updated.as_str()));
    assert_eq!(
        std::fs::read_to_string(second.path.join("content")).unwrap(),
        "updated PR head\n"
    );
    git(&f.repo, &["push", "origin", ":refs/pull/42/head"]);
    assert_eq!(
        service
            .create_change_request_worktree(
                &f.repo,
                f.dest("missing-after-success"),
                f.request(None, true)
            )
            .await
            .unwrap_err(),
        GitError::FetchFailed
    );
    assert!(!f.dest("missing-after-success").exists());
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 3);
    f.assert_no_staging();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_use_unique_branches_and_do_not_reset_existing_refs() {
    let f = Fixture::new();
    let service = GitService::default();
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..8 {
        let service = service.clone();
        let repo = f.repo.clone();
        let dest = f.dest(&format!("wt-{i}"));
        let request = f.request(None, true);
        jobs.spawn(async move {
            service
                .create_change_request_worktree(repo, dest, request)
                .await
                .unwrap()
        });
    }
    let mut branches = std::collections::HashSet::new();
    while let Some(result) = jobs.join_next().await {
        assert!(branches.insert(result.unwrap().branch.unwrap()));
    }
    assert_eq!(branches.len(), 8);
    assert_eq!(git(&f.repo, &["rev-parse", "main"]), f.head);
    f.assert_no_staging();
}

#[tokio::test]
async fn invalid_inputs_missing_refs_and_conflicts_publish_nothing() {
    let f = Fixture::new();
    let service = GitService::default();
    for number in [0, 9_007_199_254_740_992, u64::MAX] {
        let mut request = f.request(None, true);
        request.number = number;
        assert!(matches!(
            service
                .create_change_request_worktree(&f.repo, f.dest("bad"), request)
                .await,
            Err(GitError::InvalidInput(_))
        ));
    }
    for branch in [
        "--help",
        "refs/heads/no",
        "x..y",
        "a/../escape",
        "x\nsecret",
        "foo.lock",
        "HEAD",
    ] {
        let mut request = f.request(None, true);
        request.branch_name = branch.into();
        assert!(matches!(
            service
                .create_change_request_worktree(&f.repo, f.dest("bad"), request)
                .await,
            Err(GitError::InvalidInput(_))
        ));
    }
    let mut missing = f.request(None, true);
    missing.number = 999;
    assert_eq!(
        service
            .create_change_request_worktree(&f.repo, f.dest("missing"), missing)
            .await
            .unwrap_err(),
        GitError::FetchFailed
    );
    assert!(!f.dest("missing").exists());
    let first = service
        .create_change_request_worktree(&f.repo, f.dest("first"), f.request(None, false))
        .await
        .unwrap();
    assert_eq!(
        service
            .create_change_request_worktree(&f.repo, f.dest("second"), f.request(None, false))
            .await
            .unwrap_err(),
        GitError::Conflict
    );
    assert!(
        service
            .create_change_request_worktree(&f.repo, &first.path, f.request(None, true))
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read_to_string(first.path.join("content")).unwrap(),
        "PR head\n"
    );
    assert!(!f.dest("bad").exists());
    assert!(!f.dest("second").exists());
    f.assert_no_staging();
}

#[tokio::test]
async fn forge_mismatch_fails_before_network_and_fetch_errors_are_redacted() {
    #[cfg(target_os = "linux")]
    if !common::in_subreaper("forge_mismatch_fails_before_network_and_fetch_errors_are_redacted") {
        return;
    }
    let f = Fixture::new();
    let service = GitService::default();
    // Local insteadOf keeps even an accidental fetch offline.
    let base = git(&f.repo, &["rev-parse", "local"]);
    git(
        &f.repo,
        &["push", "origin", "+local:refs/merge-requests/42/head"],
    );
    git(
        &f.repo,
        &[
            "config",
            &format!("url.{}.insteadOf", f.remote.display()),
            "https://gitlab.com/fake/repo",
        ],
    );
    git(
        &f.repo,
        &[
            "remote",
            "set-url",
            "origin",
            "https://gitlab.com/fake/repo",
        ],
    );
    assert_eq!(
        service
            .create_change_request_worktree(
                &f.repo,
                f.dest("mismatch"),
                f.request(Some(ChangeRequestForge::Github), true)
            )
            .await
            .unwrap_err(),
        GitError::ForgeMismatch
    );
    // Default selection follows recognized GitLab and fetches the actual MR ref.
    let tree = service
        .create_change_request_worktree(&f.repo, f.dest("gitlab"), f.request(None, true))
        .await
        .unwrap();
    assert_eq!(tree.head.as_deref(), Some(base.as_str()));
    assert_eq!(
        std::fs::read_to_string(tree.path.join("content")).unwrap(),
        "base\n"
    );
    git(
        &f.repo,
        &[
            "remote",
            "set-url",
            "origin",
            "/missing/local/secret-token-123.git",
        ],
    );
    // Git may exit without waiting for the local transport on fetch failure.
    // Record its PID before exec, retaining the real failing upload-pack.
    #[cfg(target_os = "linux")]
    git(
        &f.repo,
        &[
            "config",
            "remote.origin.uploadpack",
            r#"printf '%s' "$$" >.git/upload.pid; exec git-upload-pack"#,
        ],
    );
    let error = service
        .create_change_request_worktree(&f.repo, f.dest("bad"), f.request(None, true))
        .await
        .unwrap_err();
    assert_eq!(error, GitError::FetchFailed);
    assert!(!format!("{error:?}").contains("secret-token"));
    #[cfg(target_os = "linux")]
    if let Some(status) = common::wait_for_helper(&f.repo.join(".git/upload.pid")).await {
        assert_eq!(status.code(), Some(128));
    }
    f.assert_no_staging();
}

#[tokio::test]
async fn failed_checkout_filter_cleans_registered_worktree_branch_and_temporary_ref() {
    let f = Fixture::new();
    // A real checkout failure after branch allocation exercises rollback.
    git(&f.repo, &["config", "filter.fail.required", "true"]);
    git(&f.repo, &["config", "filter.fail.smudge", "/bin/false"]);
    std::fs::write(f.repo.join(".git/info/attributes"), "content filter=fail\n").unwrap();
    let service = GitService::default();
    assert!(
        service
            .create_change_request_worktree(&f.repo, f.dest("failed"), f.request(None, true))
            .await
            .is_err()
    );
    assert!(!f.dest("failed").exists());
    assert!(git(&f.repo, &["for-each-ref", "refs/heads/pr-42"]).is_empty());
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 1);
    f.assert_no_staging();
}

#[tokio::test]
async fn unpublished_worktree_rollback_removes_only_new_branch() {
    let f = Fixture::new();
    let service = GitService::default();
    let tree = service
        .create_change_request_worktree(&f.repo, f.dest("rollback"), f.request(None, true))
        .await
        .unwrap();
    service
        .rollback_worktree(&f.repo, tree, true)
        .await
        .unwrap();
    assert!(!f.dest("rollback").exists());
    assert!(git(&f.repo, &["for-each-ref", "refs/heads/pr-42"]).is_empty());
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn cancelled_caller_does_not_abandon_a_successful_fetch_transaction() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    let program = f.dest("gated-git");
    std::fs::write(
        &program,
        r#"#!/usr/bin/python3
import os, sys, time
if 'fetch' in sys.argv:
    open('fetch.started', 'w').close()
    while not os.path.exists('fetch.release'):
        time.sleep(0.01)
os.execv('/usr/bin/git', ['/usr/bin/git'] + sys.argv[1:])
"#,
    )
    .unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    let service = GitService::new(GitServiceOptions {
        git_program: program,
        ..Default::default()
    })
    .unwrap();
    let other = service.clone();
    let repo = f.repo.clone();
    let dest = f.dest("success-after-disconnect");
    let request = f.request(None, true);
    let task = tokio::spawn(async move {
        other
            .create_change_request_worktree(repo, dest, request)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !f.repo.join("fetch.started").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    task.abort();
    std::fs::write(f.repo.join("fetch.release"), "").unwrap();
    // A second mutation queues behind the cancelled caller's transaction, so its
    // completion also proves the first transaction's cleanup has finished.
    let tree = service
        .create_change_request_worktree(&f.repo, f.dest("after-cancel"), f.request(None, true))
        .await
        .unwrap();
    assert_eq!(tree.branch.as_deref(), Some("refs/heads/pr-42-1"));
    assert_eq!(
        git(&f.dest("success-after-disconnect"), &["rev-parse", "HEAD"]),
        f.head
    );
    f.assert_no_staging();
}

#[cfg(unix)]
#[tokio::test]
async fn fetch_is_bounded_and_noninteractive_and_cancelled_caller_cannot_skip_cleanup() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    let program = f.dest("git-wrapper");
    std::fs::write(
        &program,
        r#"#!/usr/bin/python3
import os, sys, time
if 'fetch' in sys.argv:
    assert os.environ['GIT_TERMINAL_PROMPT'] == '0'
    assert os.environ['GIT_ASKPASS'] == '/bin/false'
    assert 'BatchMode=yes' in os.environ['GIT_SSH_COMMAND']
    if os.path.exists('flood'):
        sys.stderr.write('secret-token' * 1000)
        sys.exit(1)
    open('fetch.started', 'w').close()
    time.sleep(30)
os.execv('/usr/bin/git', ['/usr/bin/git'] + sys.argv[1:])
"#,
    )
    .unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    let service = GitService::new(GitServiceOptions {
        git_program: program,
        command_timeout: Duration::from_secs(2),
        max_output_bytes: 1024,
        ..Default::default()
    })
    .unwrap();
    let error = service
        .create_change_request_worktree(&f.repo, f.dest("timeout"), f.request(None, true))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        GitError::Timeout {
            operation: "change-request fetch"
        }
    );
    f.assert_no_staging();
    std::fs::write(f.repo.join("flood"), "").unwrap();
    assert_eq!(
        service
            .create_change_request_worktree(&f.repo, f.dest("flood"), f.request(None, true))
            .await
            .unwrap_err(),
        GitError::OutputLimit {
            operation: "change-request fetch"
        }
    );
    std::fs::remove_file(f.repo.join("flood")).unwrap();
    let other = service.clone();
    let repo = f.repo.clone();
    let dest = f.dest("cancelled");
    let request = f.request(None, true);
    std::fs::remove_file(f.repo.join("fetch.started")).unwrap();
    let task = tokio::spawn(async move {
        other
            .create_change_request_worktree(repo, dest, request)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !f.repo.join("fetch.started").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    task.abort();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if service.metrics().active_commands == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert!(!f.dest("cancelled").exists());
    f.assert_no_staging();
}

#[cfg(unix)]
#[path = "change_request/recovery.rs"]
mod recovery;

#[cfg(unix)]
#[path = "change_request/relocation.rs"]
mod relocation;

#[cfg(unix)]
#[path = "change_request/late_writer.rs"]
mod late_writer;

#[path = "change_request/origin_recovery.rs"]
mod origin_recovery;
