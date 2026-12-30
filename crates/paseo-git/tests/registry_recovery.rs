#![cfg(unix)]
mod common;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{
    ChangeRequestCheckout, ChangeRequestForge, GitError, GitService, GitServiceOptions,
    WorktreeCheckout,
};
use std::{fs, os::unix::fs::symlink, time::Duration};

fn oid(repo: &Repo, name: &str) -> String {
    String::from_utf8(repo.git(["rev-parse", "--verify", name]).stdout)
        .unwrap()
        .trim()
        .to_owned()
}

#[tokio::test]
async fn suggestions_refresh_after_external_edits_and_filter_remote_namespaces() {
    let repo = Repo::new();
    let base = oid(&repo, "HEAD");
    repo.git(["remote", "add", "origin", "."]);
    repo.git(["update-ref", "refs/remotes/origin/main", "HEAD"]);
    repo.git(["update-ref", "refs/remotes/other/main", "HEAD"]);
    repo.git(["branch", "--set-upstream-to=origin/main", "main"]);
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(600),
        ..Default::default()
    })
    .unwrap();
    let before = service.branch_refs(&repo.path, false).await.unwrap();
    assert_eq!(before.len(), 2);
    assert!(
        before
            .iter()
            .all(|r| r.head == base && r.committer_date > 0)
    );
    assert!(
        before
            .iter()
            .any(|r| r.reference == "refs/remotes/origin/main")
    );
    assert!(before.iter().any(|r| r.reference == "refs/heads/main"));
    repo.write("tracked.txt", "local\n");
    repo.git(["commit", "-am", "local"]);
    let updated = oid(&repo, "HEAD");
    assert_ne!(updated, base);
    for all in [false, true] {
        let refs = service.branch_refs(&repo.path, all).await.unwrap();
        assert_eq!(refs.len(), if all { 3 } else { 2 });
        assert!(
            refs.iter()
                .any(|r| r.reference == "refs/heads/main" && r.head == updated)
        );
        assert_eq!(
            refs.iter()
                .any(|r| r.reference == "refs/remotes/other/main" && r.head == base),
            all
        );
    }
    let status = service.status(&repo.path).await.unwrap();
    assert_eq!(status.upstream.as_deref(), Some("origin/main"));
    assert_eq!((status.ahead, status.behind), (1, 0));
    let branches = service.branches(&repo.path).await.unwrap();
    let current = branches.iter().find(|b| b.is_current).unwrap();
    assert_eq!(
        current.upstream.as_deref(),
        Some("refs/remotes/origin/main")
    );
    assert_eq!(current.head, updated);
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn rollback_protects_main_moved_head_and_dirty_files_then_allows_retry() {
    let repo = Repo::new();
    let service = GitService::default();
    let main = service.list_worktrees(&repo.path).await.unwrap()[0].clone();
    assert_eq!(
        service
            .rollback_worktree(&repo.path, main.clone(), true)
            .await,
        Err(GitError::RollbackFailed)
    );
    let path = repo.destination("draft");
    let tree = service
        .create_worktree(
            &repo.path,
            &path,
            WorktreeCheckout::NewBranch {
                name: "draft".into(),
                start_point: None,
            },
        )
        .await
        .unwrap();
    let edit = path.join("tracked.txt");
    fs::write(&edit, "dirty\n").unwrap();
    assert_eq!(
        service
            .rollback_worktree(&repo.path, tree.clone(), true)
            .await,
        Err(GitError::RollbackFailed)
    );
    assert_eq!(fs::read(&edit).unwrap(), b"dirty\n");
    let git = |args: &[&str]| git_at(&path, repo.temp.path(), args);
    git(&["commit", "-am", "changed"]);
    let changed = oid(&repo, "draft");
    assert_ne!(Some(&changed), tree.head.as_ref());
    assert_eq!(
        service.rollback_worktree(&repo.path, tree, true).await,
        Err(GitError::RollbackFailed)
    );
    assert_eq!(oid(&repo, "draft"), changed);
    let current = service
        .list_worktrees(&repo.path)
        .await
        .unwrap()
        .iter()
        .find(|t| t.path == path)
        .unwrap()
        .clone();
    assert_eq!(current.head.as_ref(), Some(&changed));
    git(&["switch", "--detach"]);
    assert_eq!(
        service.rollback_worktree(&repo.path, current, true).await,
        Err(GitError::RollbackFailed)
    );
    assert!(path.is_dir());
    let detached = service
        .list_worktrees(&repo.path)
        .await
        .unwrap()
        .iter()
        .find(|t| t.path == path)
        .unwrap()
        .clone();
    assert!(detached.detached && detached.branch.is_none());
    service
        .rollback_worktree(&repo.path, detached, true)
        .await
        .unwrap();
    assert!(!path.try_exists().unwrap());
    let retry = service
        .create_worktree(
            &repo.path,
            &path,
            WorktreeCheckout::ExistingBranch {
                name: "draft".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(fs::read(&edit).unwrap(), b"dirty\n");
    service
        .rollback_worktree(&repo.path, retry.clone(), false)
        .await
        .unwrap();
    assert_eq!(
        service.rollback_worktree(&repo.path, retry, true).await,
        Err(GitError::RollbackFailed)
    );
    assert_eq!(oid(&repo, "draft"), changed);
    assert_eq!(
        service.list_worktrees(&repo.path).await.unwrap().as_slice(),
        &[main]
    );
    assert!(!path.try_exists().unwrap());
    assert!(repo.git(["status", "--porcelain"]).stdout.is_empty());
}

#[tokio::test]
async fn invalid_inputs_and_unregistered_copy_cannot_write_to_the_shared_stash() {
    let repo = Repo::new();
    let service = GitService::default();
    let file = repo.path.join("tracked.txt");
    assert!(matches!(
        service.probe(&file).await,
        Err(GitError::InvalidInput(_))
    ));
    let cycle = repo.destination("cycle");
    symlink(&cycle, &cycle).unwrap();
    assert!(matches!(
        service.status(&cycle).await,
        Err(GitError::Io {
            operation: "resolve working directory",
            ..
        })
    ));
    assert!(matches!(
        service.stash_save(&repo.path, Some("draft\0tail")).await,
        Err(GitError::InvalidInput(_))
    ));
    let copy = repo.destination("copy");
    fs::create_dir(&copy).unwrap();
    symlink(repo.path.join(".git"), copy.join(".git")).unwrap();
    fs::write(copy.join("tracked.txt"), b"preserve\n").unwrap();
    assert_eq!(
        service.stash_save(&copy, None).await,
        Err(GitError::NotWorkingTree(copy.clone()))
    );
    assert_eq!(fs::read(copy.join("tracked.txt")).unwrap(), b"preserve\n");
    assert!(repo.git(["stash", "list"]).stdout.is_empty());
    assert!(repo.git(["status", "--porcelain"]).stdout.is_empty());
}

#[test]
fn reject_out_of_range_settings_and_unsafe_checkout_names() {
    for (opt, reason) in [
        (
            GitServiceOptions {
                max_concurrency: usize::MAX,
                ..Default::default()
            },
            "invalid max_concurrency",
        ),
        (
            GitServiceOptions {
                max_output_bytes: usize::MAX,
                ..Default::default()
            },
            "invalid max_output_bytes",
        ),
        (
            GitServiceOptions {
                error_ttl: Duration::MAX,
                ..Default::default()
            },
            "TTL exceeds clock range",
        ),
        (
            GitServiceOptions {
                git_program: Default::default(),
                ..Default::default()
            },
            "git_program is empty",
        ),
    ] {
        assert_eq!(
            GitService::new(opt).err(),
            Some(GitError::Configuration(reason))
        );
    }
    for name in ["", "a\0b", "a\x7fb", "a./b", "a?b", "a//b"] {
        assert!(matches!(
            GitService::validate_worktree_checkout(&WorktreeCheckout::ExistingBranch {
                name: name.into()
            }),
            Err(GitError::InvalidInput(_))
        ));
    }
    use ChangeRequestForge::*;
    for (name, forge) in [
        ("github", Github),
        ("gitlab", Gitlab),
        ("gitea", Gitea),
        ("forgejo", Forgejo),
        ("codeberg", Codeberg),
    ] {
        assert_eq!(ChangeRequestForge::parse(name), Some(forge));
    }
    assert_eq!(ChangeRequestForge::parse("other"), None);
    let mut checkout = ChangeRequestCheckout {
        number: 1,
        forge: None,
        branch_name: "a".repeat(240),
        unique_branch: false,
    };
    assert_eq!(GitService::validate_change_request(&checkout), Ok(()));
    checkout.branch_name.push('b');
    assert_eq!(
        GitService::validate_change_request(&checkout),
        Err(GitError::InvalidInput("invalid local branch name".into()))
    );
}

#[tokio::test]
async fn blank_origin_cannot_leave_a_checkout_or_local_reference() {
    let repo = Repo::new();
    repo.git(["config", "remote.origin.url", "  "]);
    let destination = repo.destination("empty-origin");
    let request = ChangeRequestCheckout {
        number: 1,
        forge: None,
        branch_name: "pr-1".into(),
        unique_branch: false,
    };
    assert_eq!(
        GitService::default()
            .create_change_request_worktree(&repo.path, &destination, request)
            .await,
        Err(GitError::FetchFailed)
    );
    assert!(!destination.try_exists().unwrap());
    assert_eq!(
        git_at_unchecked(
            &repo.path,
            repo.temp.path(),
            ["show-ref", "--verify", "--quiet", "refs/heads/pr-1"]
        )
        .status
        .code(),
        Some(1)
    );
    assert!(repo.git(["for-each-ref", "refs/paseo/"]).stdout.is_empty());
}

#[tokio::test]
async fn failed_alias_lookup_cannot_hide_a_repaired_checkout() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        error_ttl: Duration::from_secs(600),
        ..Default::default()
    })
    .unwrap();
    let head = oid(&repo, "HEAD");
    let alias = repo.destination("alias");
    symlink(&alias, &alias).unwrap();
    assert!(matches!(
        service.status(&alias).await,
        Err(GitError::Io {
            operation: "resolve working directory",
            ..
        })
    ));
    assert_eq!(service.metrics().path_cache_entries, 0);
    assert_eq!(fs::read_link(&alias).unwrap(), alias);
    fs::remove_file(&alias).unwrap();
    symlink(&repo.path, &alias).unwrap();
    let status = service.status(&alias).await.unwrap();
    assert_eq!(status.head.as_ref(), Some(&head));
    assert_eq!(status.branch.as_deref(), Some("main"));
    assert!(!status.is_dirty());
    assert_eq!(service.probe(&alias).await.unwrap().root, repo.path);
    assert_eq!(fs::read_link(&alias).unwrap(), repo.path);
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn bare_marker_and_inaccessible_destinations_fail_before_worktree_mutation() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        error_ttl: Duration::from_secs(600),
        ..Default::default()
    })
    .unwrap();
    let original = oid(&repo, "HEAD");
    let cached = service.list_worktrees(&repo.path).await.unwrap();
    let directory = repo.destination("ordinary");
    fs::create_dir(&directory).unwrap();
    git_at(&directory, repo.temp.path(), ["init", "--bare", ".git"]);
    let check = git_at(
        &directory,
        repo.temp.path(),
        ["rev-parse", "--is-inside-work-tree"],
    );
    assert_eq!(check.stdout, b"false\n");
    assert_eq!(
        service.probe(&directory).await.unwrap_err(),
        GitError::NotWorkingTree(directory)
    );
    let checkout = WorktreeCheckout::Detached { revision: None };
    for (target, op) in [
        (repo.path.join("tracked.txt/nested"), "destination"),
        (repo.destination("not-here/tree"), "destination parent"),
        (repo.destination(&"a".repeat(300)), "destination"),
    ] {
        let err = service
            .create_worktree(&repo.path, &target, checkout.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err,GitError::Io{operation,..} if operation==op),
            "{err:?}"
        );
    }
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;
        let nested = repo.path.join("no-search");
        fs::create_dir(&nested).unwrap();
        fs::set_permissions(&nested, fs::Permissions::from_mode(0o600)).unwrap();
        let err = service.probe(&nested).await.unwrap_err();
        fs::set_permissions(&nested, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            matches!(
                err,
                GitError::Io {
                    operation: "discover working tree",
                    ..
                }
            ),
            "{err:?}"
        );
        assert_eq!(service.probe(&nested).await.unwrap_err(), err);
        service.invalidate(&nested).await.unwrap();
        assert_eq!(service.probe(&nested).await.unwrap().root, repo.path);
    }
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap(), cached);
    assert_eq!(oid(&repo, "HEAD"), original);
    assert_eq!(
        fs::read(repo.path.join("tracked.txt")).unwrap(),
        b"one\ntwo\nthree\n"
    );
    assert!(repo.git(["status", "--porcelain"]).stdout.is_empty());
    assert_eq!(service.metrics().active_commands, 0);
}

#[test]
fn explicit_forge_selection_only_accepts_known_lowercase_names() {
    use ChangeRequestForge::*;
    for (name, expected) in [
        ("github", Github),
        ("gitlab", Gitlab),
        ("gitea", Gitea),
        ("forgejo", Forgejo),
        ("codeberg", Codeberg),
    ] {
        assert_eq!(ChangeRequestForge::parse(name), Some(expected));
        for invalid in [
            name.to_uppercase(),
            format!(" {name}"),
            format!("{name}.com"),
        ] {
            assert_eq!(ChangeRequestForge::parse(&invalid), None);
        }
    }
}

#[cfg(target_os = "linux")]
#[path = "registry_recovery/relocation.rs"]
mod relocation;

#[tokio::test]
async fn broken_linked_head_is_an_error_and_repair_preserves_both_edits() {
    let repo = Repo::new();
    let path = repo.destination("linked");
    repo.git(["worktree", "add", path.to_str().unwrap()]);
    let home = repo.temp.path();
    let service = GitService::default();
    let git_dir = service.probe(&path).await.unwrap().git_dir.clone();
    let head = git_dir.join("HEAD");
    let original = fs::read(&head).unwrap();
    let file = path.join("tracked.txt");
    fs::write(&file, "staged\n").unwrap();
    git_at(&path, home, ["add", "tracked.txt"]);
    fs::write(&file, "working\n").unwrap();
    fs::write(&head, "invalid head\n").unwrap();
    let native = git_at_unchecked(&path, home, ["symbolic-ref", "--quiet", "--short", "HEAD"]);
    assert_eq!(native.status.code(), Some(128));
    assert!(matches!(
        service.current_branch(&path).await,
        Err(GitError::CommandFailed {
            operation: "head branch",
            code: Some(128),
            ..
        })
    ));
    assert_eq!(fs::read(&head).unwrap(), b"invalid head\n");
    fs::write(&head, original).unwrap();
    service.invalidate(&path).await.unwrap();
    assert_eq!(
        service.current_branch(&path).await.unwrap().as_deref(),
        Some("linked")
    );
    assert_eq!(
        git_at(&path, home, ["show", ":tracked.txt"]).stdout,
        b"staged\n"
    );
    assert_eq!(fs::read(&file).unwrap(), b"working\n");
    assert_eq!(
        service.current_branch(&repo.path).await.unwrap().as_deref(),
        Some("main")
    );
    assert_eq!(service.metrics().active_commands, 0);
}
