mod common;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{
    DiffTarget, GitError, GitService, GitServiceOptions, StatusKind, WorktreeCheckout,
};
use std::{path::Path, sync::Arc, time::Duration};

fn cached_service() -> GitService {
    GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(60),
        error_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_branches_and_path_aliases() {
    let repo = Repo::new();
    repo.git(["branch", "feature/中文"]);
    repo.git([
        "remote",
        "add",
        "origin",
        "https://example.invalid/never-fetched.git",
    ]);
    repo.git(["update-ref", "refs/remotes/origin/main", "HEAD"]);
    repo.git(["config", "branch.main.remote", "origin"]);
    repo.git(["config", "branch.main.merge", "refs/heads/main"]);
    let service = cached_service();
    let metadata = service.probe(&repo.path).await.unwrap();
    assert_eq!(metadata.root, repo.path);
    assert_eq!(metadata.git_dir, repo.path.join(".git"));
    assert_eq!(metadata.common_dir, metadata.git_dir);
    assert!(!metadata.is_linked_worktree);
    let branches = service.branches(&repo.path).await.unwrap();
    assert_eq!(branches.len(), 3);
    let current = branches.iter().find(|b| b.is_current).unwrap();
    assert_eq!(current.name, "main");
    assert_eq!(
        current.upstream.as_deref(),
        Some("refs/remotes/origin/main")
    );
    assert!(
        branches
            .iter()
            .any(|b| b.is_remote && b.name == "origin/main")
    );
    assert!(
        branches
            .iter()
            .any(|b| !b.is_remote && b.name == "feature/中文")
    );
    let nested = repo.path.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let from_nested = service.branches(nested).await.unwrap();
    assert!(Arc::ptr_eq(&branches, &from_nested));
    #[cfg(unix)]
    {
        let alias = repo.destination("alias");
        std::os::unix::fs::symlink(&repo.path, &alias).unwrap();
        assert!(Arc::ptr_eq(
            &branches,
            &service.branches(alias).await.unwrap()
        ));
    }
    let serialized = serde_json::to_string(metadata.as_ref()).unwrap();
    let decoded: paseo_git::Repository = serde_json::from_str(&serialized).unwrap();
    assert_eq!(*metadata, decoded);
}

#[tokio::test]
async fn status_and_diff_preserve_unicode_tabs_newlines_renames_and_binary() {
    let repo = Repo::new();
    let old = "旧 文件\t原名\n.txt";
    let new = "新 文件\t改名\n.txt";
    repo.write(old, "unchanged\n".repeat(20));
    repo.write("binary.dat", b"before\0bytes");
    repo.git(["add", "--all"]);
    repo.git(["commit", "-m", "special paths"]);
    repo.git(["mv", "--", old, new]);
    repo.write("暂存 新增\n.txt", "staged\n");
    repo.git(["add", "--", "暂存 新增\n.txt"]);
    repo.write("tracked.txt", "one\ntwo\nthree\nfour\n");
    repo.write("binary.dat", b"after\0bytes");
    repo.write("未跟踪\t换行\n.txt", "untracked\n");
    let service = cached_service();
    let status = service.status(&repo.path).await.unwrap();
    assert!(status.is_dirty());
    assert_eq!(status.branch.as_deref(), Some("main"));
    assert!(status.head.is_some());
    let rename = status
        .entries
        .iter()
        .find(|e| e.kind == StatusKind::Renamed)
        .unwrap();
    assert_eq!(rename.path, Path::new(new));
    assert_eq!(rename.original_path.as_deref(), Some(Path::new(old)));
    assert_eq!(rename.index_status, 'R');
    assert!(
        status
            .entries
            .iter()
            .any(|e| e.path == Path::new("未跟踪\t换行\n.txt") && e.kind == StatusKind::Untracked)
    );
    let working = service
        .diff_summary(&repo.path, DiffTarget::WorkingTree)
        .await
        .unwrap();
    assert_eq!(
        (working.additions, working.deletions, working.binary_files),
        (1, 0, 1)
    );
    assert!(
        working
            .files
            .iter()
            .any(|e| e.path == Path::new("binary.dat") && e.is_binary() && e.deletions.is_none())
    );
    let index = service
        .diff_summary(&repo.path, DiffTarget::Index)
        .await
        .unwrap();
    assert_eq!((index.additions, index.deletions), (1, 0));
    assert_eq!(index.files.len(), 2);
    let renamed = index
        .files
        .iter()
        .find(|e| e.original_path.is_some())
        .unwrap();
    assert_eq!(renamed.original_path.as_deref(), Some(Path::new(old)));
    assert_eq!(renamed.path, Path::new(new));
    let head = service
        .diff_summary(&repo.path, DiffTarget::Head)
        .await
        .unwrap();
    assert_eq!(
        (head.additions, head.deletions, head.binary_files),
        (2, 0, 1)
    );
    assert!(
        !head
            .files
            .iter()
            .any(|e| e.path == Path::new("未跟踪\t换行\n.txt"))
    );
}

#[tokio::test]
async fn unborn_repositories_and_detached_head() {
    let repo = Repo::unborn();
    let service = cached_service();
    let initial = service.status(&repo.path).await.unwrap();
    assert!(!initial.is_dirty());
    assert!(initial.head.is_none());
    assert_eq!(initial.branch.as_deref(), Some("main"));
    assert!(service.branches(&repo.path).await.unwrap().is_empty());
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 1);
    repo.write("first.txt", "first\n");
    repo.git(["add", "."]);
    service.invalidate(&repo.path).await.unwrap();
    assert_eq!(
        service
            .diff_summary(&repo.path, DiffTarget::Index)
            .await
            .unwrap()
            .additions,
        1
    );
    assert!(
        service
            .diff_summary(&repo.path, DiffTarget::Head)
            .await
            .is_err()
    );
    repo.git(["commit", "-m", "first"]);
    repo.git(["checkout", "--detach", "HEAD"]);
    service.invalidate(&repo.path).await.unwrap();
    let detached = service.status(&repo.path).await.unwrap();
    assert!(detached.detached && detached.head.is_some() && detached.branch.is_none());
}

#[tokio::test]
async fn create_archive_invalidates_all_linked_worktree_caches_and_preserves_branches() {
    let repo = Repo::new();
    let service = cached_service();
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 1);
    let one_path = repo.destination("分支 一\nworktree");
    let one = service
        .create_worktree(
            &repo.path,
            &one_path,
            WorktreeCheckout::NewBranch {
                name: "feature/一".into(),
                start_point: Some("HEAD".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(one.branch.as_deref(), Some("refs/heads/feature/一"));
    assert_eq!(one.path, one_path);
    let probe = service.probe(&one.path).await.unwrap();
    assert!(probe.is_linked_worktree);
    assert_eq!(probe.common_dir, repo.path.join(".git"));
    assert_eq!(service.list_worktrees(&one.path).await.unwrap().len(), 2);
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 2);
    let two = service
        .create_worktree(
            &one.path,
            repo.destination("detached"),
            WorktreeCheckout::Detached { revision: None },
        )
        .await
        .unwrap();
    assert!(two.detached && two.branch.is_none());
    assert_eq!(service.list_worktrees(&one.path).await.unwrap().len(), 3);
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 3);
    std::fs::write(one.path.join("脏文件.txt"), "keep me").unwrap();
    service.invalidate(&one.path).await.unwrap();
    assert!(service.status(&one.path).await.unwrap().is_dirty());
    assert!(!service.status(&two.path).await.unwrap().is_dirty());
    assert_eq!(
        service.status(&repo.path).await.unwrap().branch.as_deref(),
        Some("main")
    );
    assert!(
        service
            .archive_worktree(&repo.path, &one.path)
            .await
            .is_err()
    );
    assert!(one.path.join("脏文件.txt").exists());
    std::fs::remove_file(one.path.join("脏文件.txt")).unwrap();
    repo.git(
        common::os(&["worktree", "lock", "--reason", "test lock"])
            .into_iter()
            .chain([one.path.as_os_str().into()]),
    );
    service.invalidate(&repo.path).await.unwrap();
    assert_eq!(
        service
            .list_worktrees(&repo.path)
            .await
            .unwrap()
            .iter()
            .find(|t| t.path == one.path)
            .unwrap()
            .locked
            .as_deref(),
        Some("test lock")
    );
    assert!(
        service
            .archive_worktree(&two.path, &one.path)
            .await
            .is_err()
    );
    repo.git(
        common::os(&["worktree", "unlock"])
            .into_iter()
            .chain([one.path.as_os_str().into()]),
    );
    assert!(
        service
            .archive_worktree(&two.path, &repo.path)
            .await
            .is_err()
    );
    let unrelated = repo.destination("not-registered");
    std::fs::create_dir(&unrelated).unwrap();
    assert!(
        service
            .archive_worktree(&repo.path, &unrelated)
            .await
            .is_err()
    );
    service
        .archive_worktree(&one.path, &one.path)
        .await
        .unwrap();
    assert!(!one.path.exists());
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 2);
    assert_eq!(service.list_worktrees(&two.path).await.unwrap().len(), 2);
    assert!(
        service
            .branches(&repo.path)
            .await
            .unwrap()
            .iter()
            .any(|b| b.name == "feature/一")
    );
    let reused = service
        .create_worktree(
            &repo.path,
            repo.destination("reused"),
            WorktreeCheckout::ExistingBranch {
                name: "feature/一".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(reused.branch.as_deref(), Some("refs/heads/feature/一"));
    service
        .archive_worktree(&repo.path, &reused.path)
        .await
        .unwrap();
    service
        .archive_worktree(&repo.path, &two.path)
        .await
        .unwrap();
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 1);
}

#[tokio::test]
async fn unsafe_checkout_requests_do_not_write_or_overwrite_paths() {
    let repo = Repo::new();
    let service = cached_service();
    for name in [
        "-evil",
        "a..b",
        "a@{b",
        ".hidden",
        "a/.hidden",
        "a.lock",
        "a.lock/b",
        "HEAD",
        "a b",
        "a\nb",
        "a?b",
        "a//b",
        "@",
    ] {
        assert!(matches!(
            service
                .create_worktree(
                    &repo.path,
                    repo.destination("bad"),
                    WorktreeCheckout::NewBranch {
                        name: name.into(),
                        start_point: None
                    }
                )
                .await,
            Err(GitError::InvalidInput(_))
        ));
    }
    assert_eq!(service.metrics().git_commands, 0);
    let existing = repo.destination("existing");
    std::fs::create_dir(&existing).unwrap();
    std::fs::write(existing.join("keep"), "keep").unwrap();
    assert!(
        service
            .create_worktree(
                &repo.path,
                &existing,
                WorktreeCheckout::Detached { revision: None }
            )
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read_to_string(existing.join("keep")).unwrap(),
        "keep"
    );
    assert!(
        service
            .create_worktree(
                &repo.path,
                repo.destination("bad"),
                WorktreeCheckout::Detached {
                    revision: Some("--evil".into())
                }
            )
            .await
            .is_err()
    );
    assert!(
        service
            .create_worktree(
                &repo.path,
                repo.destination("bad"),
                WorktreeCheckout::ExistingBranch {
                    name: "main".into()
                }
            )
            .await
            .is_err()
    );
    assert!(!repo.destination("bad").exists());
}

#[tokio::test]
async fn submodule_status_and_diff_are_reported_without_recursing_or_panicking() {
    let repo = Repo::new();
    let submodule = Repo::new();
    let source = submodule.path.to_str().unwrap();
    repo.git([
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        source,
        "modules/child",
    ]);
    repo.git(["commit", "-m", "add submodule"]);

    let service = cached_service();
    assert!(!service.status(&repo.path).await.unwrap().is_dirty());
    std::fs::write(
        repo.path.join("modules/child/tracked.txt"),
        "one\ntwo\nthree\nchanged\n",
    )
    .unwrap();
    service.invalidate(&repo.path).await.unwrap();
    let status = service.status(&repo.path).await.unwrap();
    let entry = status
        .entries
        .iter()
        .find(|entry| entry.path == Path::new("modules/child"))
        .expect("modified gitlink should be visible in parent status");
    assert!(entry.submodule.starts_with('S'));

    service.invalidate(&repo.path).await.unwrap();
    let diff = service
        .diff_summary(&repo.path, DiffTarget::WorkingTree)
        .await
        .unwrap();
    assert!(
        diff.files
            .iter()
            .any(|entry| entry.path == Path::new("modules/child"))
    );
}

#[tokio::test]
async fn conflicts_are_reported_as_unmerged() {
    let repo = Repo::new();
    repo.git(["checkout", "-b", "other"]);
    repo.write("tracked.txt", "other\n");
    repo.git(["commit", "-am", "other"]);
    repo.git(["checkout", "main"]);
    repo.write("tracked.txt", "main\n");
    repo.git(["commit", "-am", "main"]);
    let output = git_at_unchecked(&repo.path, repo.temp.path(), ["merge", "other"]);
    assert!(!output.status.success());
    let status = cached_service().status(&repo.path).await.unwrap();
    let conflict = status
        .entries
        .iter()
        .find(|e| e.kind == StatusKind::Unmerged)
        .unwrap();
    assert_eq!(
        (conflict.index_status, conflict.worktree_status),
        ('U', 'U')
    );
    assert_eq!(conflict.path, Path::new("tracked.txt"));
}

#[tokio::test]
async fn default_status_cache_expires_after_external_branch_rename() {
    let ttl = GitServiceOptions::default().cache_ttl;
    assert_eq!(ttl, Duration::from_millis(500));
    let repo = Repo::new();
    let service = GitService::default();
    let before = service.status(&repo.path).await.unwrap();
    assert_eq!(before.branch.as_deref(), Some("main"));

    // A foreground read must recover without checkout watchers or explicit invalidation.
    repo.git(["branch", "-m", "renamed"]);
    tokio::time::sleep(ttl).await;
    let after = service.status(&repo.path).await.unwrap();
    assert_eq!(after.branch.as_deref(), Some("renamed"));
}

#[tokio::test]
async fn ttl_and_explicit_invalidation_refresh_external_changes() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_millis(150),
        ..Default::default()
    })
    .unwrap();
    let clean = service.status(&repo.path).await.unwrap();
    repo.write("tracked.txt", "changed\n");
    let cached = service.status(&repo.path).await.unwrap();
    assert!(Arc::ptr_eq(&clean, &cached));
    assert!(!cached.is_dirty());
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert!(service.status(&repo.path).await.unwrap().is_dirty());
    assert_eq!(service.metrics().git_commands, 2);
    repo.git(["checkout", "--", "tracked.txt"]);
    service.invalidate(&repo.path).await.unwrap();
    assert!(!service.status(&repo.path).await.unwrap().is_dirty());
    assert_eq!(service.metrics().git_commands, 3);
}

#[tokio::test]
async fn corrupted_and_non_repositories_fail_closed_and_can_recover() {
    let repo = Repo::new();
    let service = cached_service();
    let index = std::fs::read(repo.path.join(".git/index")).unwrap();
    std::fs::write(repo.path.join(".git/index"), "broken index").unwrap();
    let first = service.status(&repo.path).await.unwrap_err();
    assert!(matches!(first, GitError::CommandFailed { .. }));
    assert_eq!(service.status(&repo.path).await.unwrap_err(), first);
    assert_eq!(service.metrics().git_commands, 1);
    std::fs::write(repo.path.join(".git/index"), index).unwrap();
    assert!(service.status(&repo.path).await.is_err()); // negative cache is intentional
    service.invalidate(&repo.path).await.unwrap();
    assert!(!service.status(&repo.path).await.unwrap().is_dirty());
    let config = std::fs::read(repo.path.join(".git/config")).unwrap();
    std::fs::write(repo.path.join(".git/config"), "[broken").unwrap();
    service.invalidate(&repo.path).await.unwrap();
    assert!(service.probe(&repo.path).await.is_err());
    assert!(service.branches(&repo.path).await.is_err());
    assert!(service.list_worktrees(&repo.path).await.is_err());
    assert!(
        service
            .diff_summary(&repo.path, DiffTarget::WorkingTree)
            .await
            .is_err()
    );
    std::fs::write(repo.path.join(".git/config"), config).unwrap();
    let nonrepo = repo.destination("nonrepo");
    std::fs::create_dir(&nonrepo).unwrap();
    assert!(service.probe(&nonrepo).await.is_err());
    assert!(service.status(&nonrepo).await.is_err());
    let bare = repo.destination("bare.git");
    std::fs::create_dir(&bare).unwrap();
    git_at(&bare, repo.temp.path(), ["init", "--bare"]);
    assert!(matches!(
        service.probe(&bare).await,
        Err(GitError::NotWorkingTree(_))
    ));
    assert!(service.status(&bare).await.is_err());
    assert!(service.branches(&bare).await.is_err());
    assert!(service.list_worktrees(&bare).await.is_err());
    assert!(
        service
            .diff_summary(&bare, DiffTarget::WorkingTree)
            .await
            .is_err()
    );
    let pointer = repo.destination("corrupt-pointer");
    std::fs::create_dir(&pointer).unwrap();
    std::fs::write(pointer.join(".git"), "gitdir: /does/not/exist\n").unwrap();
    assert!(service.status(&pointer).await.is_err());
}

#[tokio::test]
async fn negative_ttl_retries_instead_of_retaining_errors_forever() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        error_ttl: Duration::from_millis(60),
        ..Default::default()
    })
    .unwrap();
    let index = std::fs::read(repo.path.join(".git/index")).unwrap();
    std::fs::write(repo.path.join(".git/index"), "broken").unwrap();
    assert!(service.status(&repo.path).await.is_err());
    std::fs::write(repo.path.join(".git/index"), index).unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!service.status(&repo.path).await.unwrap().is_dirty());
    assert_eq!(service.metrics().git_commands, 2);
}

#[cfg(unix)]
#[tokio::test]
async fn non_utf8_file_names_remain_lossless() {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};
    let repo = Repo::new();
    let name = OsString::from_vec(b"non-utf8-\xff.txt".to_vec());
    repo.write(&name, "text\n");
    let service = cached_service();
    assert_eq!(
        service.status(&repo.path).await.unwrap().entries[0]
            .path
            .as_os_str(),
        name
    );
    repo.git(common::os(&["add", "--"]).into_iter().chain([name.clone()]));
    let diff = service
        .diff_summary(&repo.path, DiffTarget::Index)
        .await
        .unwrap();
    assert_eq!(diff.files[0].path.as_os_str(), name);
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_invalidation_resolves_retargeted_symlinks() {
    let first = Repo::new();
    let second = Repo::new();
    second.write("only-second.txt", "dirty in second repo\n");
    let alias = first.destination("retargetable-alias");
    std::os::unix::fs::symlink(&first.path, &alias).unwrap();
    let service = cached_service();
    assert!(!service.status(&alias).await.unwrap().is_dirty());
    std::fs::remove_file(&alias).unwrap();
    std::os::unix::fs::symlink(&second.path, &alias).unwrap();
    service.invalidate(&alias).await.unwrap();
    let status = service.status(&alias).await.unwrap();
    assert_eq!(status.entries[0].path, Path::new("only-second.txt"));
    assert!(!service.status(&first.path).await.unwrap().is_dirty());
    assert_eq!(service.metrics().git_commands, 2);
}

#[test]
fn invalid_limits_are_rejected() {
    for options in [
        GitServiceOptions {
            max_concurrency: 0,
            ..Default::default()
        },
        GitServiceOptions {
            max_cache_entries: 0,
            ..Default::default()
        },
        GitServiceOptions {
            max_output_bytes: 0,
            ..Default::default()
        },
        GitServiceOptions {
            command_timeout: Duration::ZERO,
            ..Default::default()
        },
        GitServiceOptions {
            cache_ttl: Duration::MAX,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            GitService::new(options),
            Err(GitError::Configuration(_))
        ));
    }
}
