use super::*;
use std::{fs, os::unix::fs::PermissionsExt};

// Advance another writer at a deterministic point in the real Git transaction.
// All commands, including those that fail, run /usr/bin/git against the fixture.
fn competing_writer(f: &Fixture, action: &str) -> GitService {
    let launcher = f.dest("git-with-writer");
    fs::write(
        &launcher,
        format!(
            r#"#!/bin/sh
set -eu
/usr/bin/git "$@"
case " $* " in
  *" fetch "*)
    {action}
    ;;
esac
"#
        ),
    )
    .unwrap();
    fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700)).unwrap();
    GitService::new(GitServiceOptions {
        git_program: launcher,
        ..Default::default()
    })
    .unwrap()
}

fn verify_original(f: &Fixture, service: &GitService) {
    assert_eq!(git(&f.repo, &["branch", "--show-current"]), "local");
    assert_eq!(git(&f.repo, &["status", "--porcelain"]), "");
    assert_eq!(fs::read(f.repo.join("content")).unwrap(), b"base\n");
    assert_eq!(git(&f.repo, &["branch", "--list", "pr-42"]), "");
    assert_eq!(
        git(&f.repo, &["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        1
    );
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn concurrent_directory_claim_and_disappearing_parent_undo_the_reservation() {
    for (action, expected) in [
        (
            "mkdir ../parent/pr && printf keep > ../parent/pr/owner",
            GitError::Conflict,
        ),
        ("rmdir ../parent", GitError::FetchFailed),
    ] {
        let f = Fixture::new();
        fs::create_dir(f.dest("parent")).unwrap();
        let destination = f.dest("parent/pr");
        let service = competing_writer(&f, action);
        let error = service
            .create_change_request_worktree(&f.repo, &destination, f.request(None, false))
            .await
            .unwrap_err();
        assert_eq!(error, expected);
        if error == GitError::Conflict {
            assert_eq!(fs::read(destination.join("owner")).unwrap(), b"keep");
            assert_eq!(fs::read_dir(&destination).unwrap().count(), 1);
        } else {
            assert!(!f.dest("parent").try_exists().unwrap());
        }
        verify_original(&f, &service);
        f.assert_no_staging();
    }
}

#[tokio::test]
async fn locked_staging_ref_is_reported_and_checkout_is_retracted() {
    for blocked_checkout in [false, true] {
        let f = Fixture::new();
        let conflict = if blocked_checkout { "mkdir ../pr" } else { ":" };
        let service = competing_writer(
            &f,
            &format!(
                r#"
            for ref in .git/refs/paseo/pr-checkout/*; do
                test -f "$ref"
                printf keep > "$ref.lock"
            done
            {conflict}"#
            ),
        );
        let checkout = || f.request(None, false);
        let destination = f.dest("pr");
        assert_eq!(
            service
                .create_change_request_worktree(&f.repo, &destination, checkout())
                .await
                .unwrap_err(),
            GitError::RollbackFailed
        );
        verify_original(&f, &service);
        assert_eq!(destination.try_exists().unwrap(), blocked_checkout);
        if blocked_checkout {
            fs::remove_dir(&destination).unwrap();
        }
        let staging = git(
            &f.repo,
            &[
                "for-each-ref",
                "--format=%(refname)",
                "refs/paseo/pr-checkout/",
            ],
        );
        assert_eq!(staging.lines().count(), 1);
        assert_eq!(git(&f.repo, &["rev-parse", &staging]), f.head);
        let lock = f.repo.join(".git").join(format!("{staging}.lock"));
        assert_eq!(fs::read(&lock).unwrap(), b"keep");
        fs::remove_file(lock).unwrap();
        git(&f.repo, &["update-ref", "-d", &staging, &f.head]);
        let retry = GitService::default();
        let tree = retry
            .create_change_request_worktree(&f.repo, &destination, checkout())
            .await
            .unwrap();
        assert_eq!(git(&tree.path, &["rev-parse", "HEAD"]), f.head);
        assert_eq!(fs::read(tree.path.join("content")).unwrap(), b"PR head\n");
        retry.rollback_worktree(&f.repo, tree, true).await.unwrap();
        verify_original(&f, &retry);
        f.assert_no_staging();
    }
}

#[tokio::test]
async fn explicitly_matching_forge_uses_only_the_local_remote() {
    let f = Fixture::new();
    let url = "https://gitlab.com/test/local";
    git(
        &f.repo,
        &[
            "config",
            &format!("url.{}.insteadOf", f.remote.display()),
            url,
        ],
    );
    git(&f.repo, &["remote", "set-url", "origin", url]);
    assert_eq!(
        git(&f.repo, &["remote", "get-url", "origin"]),
        f.remote.to_str().unwrap()
    );
    let service = GitService::default();
    let tree = service
        .create_change_request_worktree(
            &f.repo,
            f.dest("mr"),
            f.request(Some(ChangeRequestForge::Gitlab), false),
        )
        .await
        .unwrap();
    assert_eq!(tree.head.as_ref(), Some(&f.head));
    assert_eq!(git(&tree.path, &["branch", "--show-current"]), "pr-42");
    service
        .rollback_worktree(&f.repo, tree, true)
        .await
        .unwrap();
    verify_original(&f, &service);
    f.assert_no_staging();
}

#[tokio::test]
async fn detached_checkout_after_add_is_never_published_as_a_verified_branch() {
    let f = Fixture::new();
    let destination = f.dest("pr");
    let launcher = f.dest("detach-after-add");
    fs::write(
        &launcher,
        r#"#!/bin/sh
set -eu
/usr/bin/git "$@"
case " $* " in
    *" worktree add "*)
        /usr/bin/git -C ../pr switch --detach --quiet
        /usr/bin/git -C ../pr rev-parse HEAD > ../detached
        ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700)).unwrap();
    let service = GitService::new(GitServiceOptions {
        git_program: launcher,
        ..Default::default()
    })
    .unwrap();
    let before = service.list_worktrees(&f.repo).await.unwrap();
    let error = service
        .create_change_request_worktree(&f.repo, &destination, f.request(None, false))
        .await
        .unwrap_err();
    assert_eq!(error, GitError::FetchFailed);
    assert_eq!(
        fs::read_to_string(f.dest("detached")).unwrap().trim(),
        f.head
    );
    assert!(!destination.try_exists().unwrap());
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap(), before);
    verify_original(&f, &service);
    f.assert_no_staging();
}

#[tokio::test]
async fn changing_commondir_during_probe_does_not_cache_an_unverified_worktree() {
    for (action, operation) in [
        ("ln -s commondir .git/commondir", "probe commondir"),
        (
            "printf 'missing\\n' > .git/commondir",
            "probe common directory",
        ),
    ] {
        let f = Fixture::new();
        let launcher = f.dest("edit-after-probe");
        fs::write(
            &launcher,
            format!(
                r#"#!/bin/sh
set -eu
/usr/bin/git "$@"
case " $* " in
    *" --absolute-git-dir "*)
        if test ! -f ../modified; then
            {action}
            touch ../modified
        fi
        ;;
esac
"#
            ),
        )
        .unwrap();
        fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700)).unwrap();
        let service = GitService::new(GitServiceOptions {
            git_program: launcher,
            ..Default::default()
        })
        .unwrap();
        assert!(
            matches!(service.probe(&f.repo).await,Err(GitError::Io { operation: op, .. }) if op == operation)
        );
        assert!(f.dest("modified").is_file());
        fs::remove_file(f.repo.join(".git/commondir")).unwrap();
        service.invalidate(&f.repo).await.unwrap();
        let info = service.probe(&f.repo).await.unwrap();
        assert_eq!(info.common_dir, f.repo.join(".git"));
        assert_eq!(info.git_dir, info.common_dir);
        assert!(!info.is_linked_worktree);
        verify_original(&f, &service);
    }
}

#[tokio::test]
async fn compare_and_delete_cannot_retract_another_writers_branch_tip() {
    let f = Fixture::new();
    let base = git(&f.repo, &["rev-parse", "HEAD"]);
    assert_ne!(base, f.head);
    let program = f.dest("move-ref-after-remove");
    fs::write(
        &program,
        r#"#!/bin/sh
set -eu
/usr/bin/git "$@"
case " $* " in
    *" worktree remove "*)
        /usr/bin/git update-ref refs/heads/pr-42 HEAD main
        ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
    let service = GitService::new(GitServiceOptions {
        git_program: program,
        ..Default::default()
    })
    .unwrap();
    let destination = f.dest("unpublished");
    let tree = service
        .create_change_request_worktree(&f.repo, &destination, f.request(None, false))
        .await
        .unwrap();
    assert_eq!(tree.head.as_ref(), Some(&f.head));
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 2);
    assert_eq!(
        service.rollback_worktree(&f.repo, tree, true).await,
        Err(GitError::RollbackFailed)
    );
    assert!(!destination.try_exists().unwrap());
    assert_eq!(git(&f.repo, &["rev-parse", "refs/heads/pr-42"]), base);
    assert_eq!(service.list_worktrees(&f.repo).await.unwrap().len(), 1);
    assert_eq!(git(&f.repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(git(&f.repo, &["status", "--porcelain"]), "");
    f.assert_no_staging();
    let retry = GitService::default();
    let tree = retry
        .create_change_request_worktree(&f.repo, &destination, f.request(None, true))
        .await
        .unwrap();
    assert_eq!(tree.branch.as_deref(), Some("refs/heads/pr-42-1"));
    assert_eq!(fs::read(destination.join("content")).unwrap(), b"PR head\n");
    retry.rollback_worktree(&f.repo, tree, true).await.unwrap();
    assert_eq!(git(&f.repo, &["rev-parse", "refs/heads/pr-42"]), base);
    assert_eq!(git(&f.repo, &["branch", "--list", "pr-42-1"]), "");
    assert_eq!(retry.metrics().active_commands, 0);
    f.assert_no_staging();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn interrupted_add_retracts_the_registered_tree_before_reusing_its_path() {
    let operation = "PR worktree add";
    for (action, expected) in [
        (
            "/usr/bin/git -C ../pr switch --quiet --detach HEAD^ && /usr/bin/git -C ../pr rev-parse HEAD > ../moved",
            GitError::FetchFailed,
        ),
        ("exec /bin/sleep 60", GitError::Timeout { operation }),
        (
            "exec /usr/bin/git -C ../pr archive --format=tar HEAD",
            GitError::OutputLimit { operation },
        ),
    ] {
        let f = Fixture::new();
        let destination = f.dest("pr");
        let launcher = f.dest("inspect-checkout");
        // One-shot post-add action. All Git operations run on real on-disk
        // data. The archive exceeds the reader budget even for a tiny tree.
        fs::write(
            &launcher,
            format!(
                r#"#!/bin/sh
set -eu
/usr/bin/git "$@"
case " $* " in
    *" worktree add "*)
        if test ! -f ../added; then
            /usr/bin/git -C ../pr rev-parse HEAD > ../added
            echo "$$" > ../owner
            {action}
        fi
        ;;
esac
"#
            ),
        )
        .unwrap();
        fs::set_permissions(&launcher, fs::Permissions::from_mode(0o700)).unwrap();
        let service = GitService::new(GitServiceOptions {
            git_program: launcher,
            command_timeout: Duration::from_secs(3),
            max_output_bytes: 2048,
            ..Default::default()
        })
        .unwrap();
        let initial = service.list_worktrees(&f.repo).await.unwrap();
        let checkout = || {
            service.create_change_request_worktree(&f.repo, &destination, f.request(None, false))
        };
        assert_eq!(checkout().await.unwrap_err(), expected);
        assert_eq!(fs::read_to_string(f.dest("added")).unwrap().trim(), f.head);
        let pid = fs::read_to_string(f.dest("owner"))
            .unwrap()
            .trim()
            .parse::<u32>()
            .unwrap();
        assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        if expected == GitError::FetchFailed {
            let moved = fs::read_to_string(f.dest("moved")).unwrap();
            assert_ne!(moved.trim(), f.head);
            assert_eq!(moved.trim(), git(&f.repo, &["rev-parse", "HEAD"]));
        }
        assert!(!destination.try_exists().unwrap());
        assert_eq!(service.list_worktrees(&f.repo).await.unwrap(), initial);
        verify_original(&f, &service);
        f.assert_no_staging();
        let retry = checkout().await.unwrap();
        assert_eq!(retry.path, destination);
        assert_eq!(retry.head.as_ref(), Some(&f.head));
        assert_eq!(fs::read(retry.path.join("content")).unwrap(), b"PR head\n");
        service
            .rollback_worktree(&f.repo, retry, true)
            .await
            .unwrap();
        verify_original(&f, &service);
        f.assert_no_staging();
    }
}
