//! Git config and ref faults in a real local repo, with the same destination
//! and branch reused after every failed transaction.
use super::*;
use std::fs;

fn assert_untouched(f: &Fixture, service: &GitService, destination: &Path) {
    assert!(!destination.try_exists().unwrap());
    assert!(git(&f.repo, &["for-each-ref", "refs/heads/pr-42"]).is_empty());
    assert_eq!(git(&f.repo, &["branch", "--show-current"]), "local");
    assert_eq!(git(&f.repo, &["show", ":content"]), "base");
    assert_eq!(fs::read(f.repo.join("content")).unwrap(), b"base\n");
    assert!(!f.repo.join(".git/FETCH_HEAD").exists());
    assert_eq!(service.metrics().active_commands, 0);
    f.assert_no_staging();
}

#[tokio::test]
async fn repaired_origin_and_commit_allow_retry_without_stale_refs() {
    let f = Fixture::new();
    let service = GitService::default();
    let path = f.dest("retry");
    let checkout =
        || service.create_change_request_worktree(&f.repo, &path, f.request(None, false));
    let config = f.repo.join(".git/config");
    let original = fs::read(&config).unwrap();
    git(&f.repo, &["config", "--unset", "remote.origin.url"]);
    assert_eq!(checkout().await.unwrap_err(), GitError::FetchFailed);
    assert_untouched(&f, &service, &path);
    let mut malformed = fs::read(&config).unwrap();
    malformed.extend_from_slice(b"\n[remote \"origin\"]\nurl = ./broken-\xff\n");
    fs::write(&config, malformed).unwrap();
    assert_eq!(checkout().await.unwrap_err(), GitError::FetchFailed);
    assert_untouched(&f, &service, &path);
    fs::write(&config, &original).unwrap();

    // A fetch may succeed while rev-parse <ref>^{commit} must fail.
    let blob = git(&f.repo, &["rev-parse", "HEAD:content"]);
    git(
        &f.repo,
        &["push", "origin", &format!("+{blob}:refs/pull/42/head")],
    );
    assert_eq!(
        git(&f.remote, &["cat-file", "-t", "refs/pull/42/head"]),
        "blob"
    );
    assert_eq!(checkout().await.unwrap_err(), GitError::FetchFailed);
    assert_untouched(&f, &service, &path);
    git(
        &f.repo,
        &["push", "origin", &format!("+{}:refs/pull/42/head", f.head)],
    );
    let tree = checkout().await.unwrap();
    assert_eq!(tree.path, path);
    assert_eq!(tree.head.as_deref(), Some(f.head.as_str()));
    assert_eq!(tree.branch.as_deref(), Some("refs/heads/pr-42"));
    assert_eq!(fs::read(path.join("content")).unwrap(), b"PR head\n");
    assert_eq!(git(&path, &["show", ":content"]), "PR head");
    assert_eq!(fs::read(config).unwrap(), original);
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 2);
    assert_eq!(service.metrics().active_commands, 0);
    f.assert_no_staging();
}

#[tokio::test]
async fn recognized_origins_reject_mismatches_and_private_hosts_allow_explicit_selection() {
    let f = Fixture::new();
    let service = GitService::default();
    let path = f.dest("origin");
    let route = |url: &str| {
        git(
            &f.repo,
            &[
                "config",
                &format!("url.{}.insteadOf", f.remote.display()),
                url,
            ],
        );
        git(&f.repo, &["remote", "set-url", "origin", url]);
        // Even if the service unexpectedly fetches, only file transport is allowed.
        assert_eq!(
            git(&f.repo, &["remote", "get-url", "origin"]),
            f.remote.to_str().unwrap()
        );
    };
    git(&f.repo, &["config", "protocol.allow", "never"]);
    git(&f.repo, &["config", "protocol.file.allow", "always"]);
    let checkout = || {
        service.create_change_request_worktree(
            &f.repo,
            &path,
            f.request(Some(ChangeRequestForge::Gitlab), false),
        )
    };
    for url in [
        "git@GitHub.com:example/repo",
        "https://gitea.com:443/example/repo",
        "https://codeberg.org/example/repo",
    ] {
        route(url);
        assert_eq!(checkout().await.unwrap_err(), GitError::ForgeMismatch);
        assert_untouched(&f, &service, &path);
    }
    // Make the MR target distinguishable from the default pull request.
    git(
        &f.repo,
        &["push", "origin", "+local:refs/merge-requests/42/head"],
    );
    route("https://gitlab.com.example.invalid/example/repo");
    let tree = checkout().await.unwrap();
    let base = git(&f.repo, &["rev-parse", "local"]);
    assert_ne!(base, f.head);
    assert_eq!(tree.head.as_deref(), Some(base.as_str()));
    assert_eq!(git(&path, &["rev-parse", "HEAD"]), base);
    assert_eq!(fs::read(path.join("content")).unwrap(), b"base\n");
    assert_eq!(service.metrics().active_commands, 0);
    f.assert_no_staging();
}
