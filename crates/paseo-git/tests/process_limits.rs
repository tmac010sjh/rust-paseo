#![cfg(unix)]
mod common;

use common::{Repo, script};
use paseo_git::{GitError, GitService, GitServiceOptions};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{sync::Barrier, task::JoinSet};

async fn started(service: &GitService) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while service.metrics().active_commands == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn wait_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_leader_does_not_cancel_fifty_followers() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        git_program: script(&repo, "slow-git", "sleep 0.15\nexec git \"$@\""),
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let leader = {
        let service = service.clone();
        let path = repo.path.clone();
        tokio::spawn(async move { service.status(path).await })
    };
    started(&service).await;
    leader.abort();
    assert!(leader.await.unwrap_err().is_cancelled());
    let mut followers = JoinSet::new();
    let barrier = Arc::new(Barrier::new(50));
    for _ in 0..50 {
        let service = service.clone();
        let path = repo.path.clone();
        let barrier = barrier.clone();
        followers.spawn(async move {
            barrier.wait().await;
            service.status(path).await.unwrap()
        });
    }
    while let Some(result) = followers.join_next().await {
        assert!(!result.unwrap().is_dirty());
    }
    let metrics = service.metrics();
    assert_eq!(metrics.git_commands, 1);
    assert_eq!(metrics.read_loads, 1);
    assert_eq!(metrics.active_commands, 0);
    assert!(metrics.singleflight_joins > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_failures_are_shared_and_negative_cached() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        git_program: script(
            &repo,
            "failed-git",
            "sleep 0.08\nprintf 'controlled failure\\n' >&2\nexit 7",
        ),
        error_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let mut readers = JoinSet::new();
    let barrier = Arc::new(Barrier::new(50));
    for _ in 0..50 {
        let service = service.clone();
        let path = repo.path.clone();
        let barrier = barrier.clone();
        readers.spawn(async move {
            barrier.wait().await;
            service.status(path).await.unwrap_err()
        });
    }
    while let Some(error) = readers.join_next().await {
        assert!(matches!(
            error.unwrap(),
            GitError::CommandFailed { code: Some(7), .. }
        ));
    }
    assert_eq!(service.metrics().git_commands, 1);
    assert!(service.status(&repo.path).await.is_err());
    assert_eq!(service.metrics().git_commands, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_kills_process_group_and_releases_permit() {
    let repo = Repo::new();
    let program = script(
        &repo,
        "timeout-git",
        "sleep 30 &\nchild=$!\nprintf '%s' \"$child\" > \"$0.pid\"\nwait",
    );
    let service = GitService::new(GitServiceOptions {
        git_program: program.clone(),
        command_timeout: Duration::from_millis(150),
        max_concurrency: 1,
        ..Default::default()
    })
    .unwrap();
    let error = service.status(&repo.path).await.unwrap_err();
    assert!(matches!(error, GitError::Timeout { .. }));
    assert_eq!(service.metrics().active_commands, 0);
    let child = std::fs::read_to_string(program.with_extension("pid")).unwrap();
    let child: u32 = child.parse().unwrap();
    #[cfg(target_os = "linux")]
    {
        // Delivery of SIGKILL to a descendant is asynchronous; under CPU
        // contention the direct child can be reaped before the descendant gets
        // scheduled to finish exiting. It must become absent/zombie promptly.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match std::fs::read_to_string(format!("/proc/{child}/stat")) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                    Ok(stat) if stat.rsplit_once(") ").unwrap().1.starts_with('Z') => break,
                    _ => tokio::time::sleep(Duration::from_millis(2)).await,
                }
            }
        })
        .await
        .expect("timed-out Git descendant was not killed");
    }
    std::fs::write(
        &program,
        "#!/bin/sh\nprintf '# branch.oid (initial)\\000# branch.head main\\000'\n",
    )
    .unwrap();
    service.invalidate(&repo.path).await.unwrap();
    assert!(!service.status(&repo.path).await.unwrap().is_dirty());
    assert_eq!(service.metrics().git_commands, 2);
}

#[tokio::test]
async fn huge_binary_diff_is_summarized_without_capturing_binary_payload() {
    let repo = Repo::new();
    let mut original = vec![0xA5; 8 * 1024 * 1024];
    original[0] = 0;
    repo.write("large-binary.dat", &original);
    repo.git(["add", "--", "large-binary.dat"]);
    repo.git(["commit", "-m", "add large binary"]);

    let changed_offset = original.len() / 2;
    original[changed_offset] ^= 0xFF;
    repo.write("large-binary.dat", &original);
    let service = GitService::new(GitServiceOptions {
        max_output_bytes: 128,
        ..Default::default()
    })
    .unwrap();
    let diff = service
        .diff_summary(&repo.path, paseo_git::DiffTarget::WorkingTree)
        .await
        .unwrap();
    assert_eq!(diff.binary_files, 1);
    assert_eq!(diff.files.len(), 1);
    assert!(diff.files[0].is_binary());
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn oversized_diff_summary_fails_closed_instead_of_returning_partial_entries() {
    let repo = Repo::new();
    for index in 0..24 {
        repo.write(format!("changed-file-{index:02}.txt"), "before\n");
    }
    repo.git(["add", "--all"]);
    repo.git(["commit", "-m", "add many tracked files"]);
    for index in 0..24 {
        repo.write(format!("changed-file-{index:02}.txt"), "after\n");
    }

    let service = GitService::new(GitServiceOptions {
        max_output_bytes: 128,
        ..Default::default()
    })
    .unwrap();
    assert!(matches!(
        service
            .diff_summary(&repo.path, paseo_git::DiffTarget::WorkingTree)
            .await,
        Err(GitError::OutputLimit { operation: "diff" })
    ));
    assert_eq!(service.metrics().active_commands, 0);
}

#[tokio::test]
async fn real_diff_entry_limit_accepts_exact_boundary_and_recovers_after_overflow() {
    let repo = Repo::new();
    for index in 0..4097 {
        repo.write(format!("entry-{index:04}.txt"), "before\n");
    }
    repo.git(["add", "--all"]);
    repo.git(["commit", "-m", "entry limit fixture"]);
    for index in 0..4096 {
        repo.write(format!("entry-{index:04}.txt"), "after\n");
    }
    let service = GitService::default();
    let exact = service
        .diff_summary(&repo.path, paseo_git::DiffTarget::WorkingTree)
        .await
        .unwrap();
    assert_eq!(exact.files.len(), 4096);
    assert_eq!((exact.additions, exact.deletions), (4096, 4096));

    repo.write("entry-4096.txt", "after\n");
    service.invalidate(&repo.path).await.unwrap();
    assert!(matches!(
        service
            .diff_summary(&repo.path, paseo_git::DiffTarget::WorkingTree)
            .await,
        Err(GitError::OutputLimit { operation: "diff" })
    ));
    assert_eq!(service.metrics().active_commands, 0);

    repo.write("entry-4096.txt", "before\n");
    service.invalidate(&repo.path).await.unwrap();
    let recovered = service
        .diff_summary(&repo.path, paseo_git::DiffTarget::WorkingTree)
        .await
        .unwrap();
    assert_eq!(*exact, *recovered);
    assert!(!std::sync::Arc::ptr_eq(&exact, &recovered));
    assert_eq!(service.metrics().git_commands, 3);
}

#[tokio::test]
async fn oversized_stdout_and_stderr_are_killed_without_caching_partial_success() {
    for (name, body) in [
        ("huge-stdout", "exec yes overflow"),
        ("huge-stderr", "exec yes overflow >&2"),
    ] {
        let repo = Repo::new();
        let service = GitService::new(GitServiceOptions {
            git_program: script(&repo, name, body),
            max_output_bytes: 64,
            max_concurrency: 1,
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            service.status(&repo.path).await,
            Err(GitError::OutputLimit { .. })
        ));
        assert_eq!(service.metrics().active_commands, 0);
    }
}

#[tokio::test]
async fn missing_executable_returns_error_without_leaking_admission() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        git_program: repo.destination("missing-git"),
        ..Default::default()
    })
    .unwrap();
    assert!(matches!(
        service.status(&repo.path).await,
        Err(GitError::Io { .. })
    ));
    assert_eq!(service.metrics().active_commands, 0);
    assert_eq!(service.metrics().git_commands, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalidation_during_a_flight_cannot_repopulate_stale_cache() {
    let repo = Repo::new();
    let program = script(
        &repo,
        "snapshot-git",
        "if [ -f \"$0.first\" ]; then exec git \"$@\"; fi\n: > \"$0.first\"\ngit \"$@\" > \"$0.snapshot\" || exit 1\n: > \"$0.ready\"\nsleep 0.2\ncat \"$0.snapshot\"",
    );
    let service = GitService::new(GitServiceOptions {
        git_program: program.clone(),
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let old = {
        let service = service.clone();
        let path = repo.path.clone();
        tokio::spawn(async move { service.status(path).await.unwrap() })
    };
    wait_file(&program.with_extension("ready")).await;
    repo.write("tracked.txt", "new snapshot\n");
    service.invalidate(&repo.path).await.unwrap();
    let new = service.status(&repo.path).await.unwrap();
    assert!(new.is_dirty());
    assert!(!old.await.unwrap().is_dirty());
    assert!(Arc::ptr_eq(
        &new,
        &service.status(&repo.path).await.unwrap()
    ));
    assert_eq!(service.metrics().git_commands, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_pending_cache_rejects_admission_and_ready_entries_can_be_evicted() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        git_program: script(&repo, "admission-git", "sleep 0.12\nexec git \"$@\""),
        max_cache_entries: 1,
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let first = {
        let service = service.clone();
        let path = repo.path.clone();
        tokio::spawn(async move { service.status(path).await.unwrap() })
    };
    started(&service).await;
    assert!(matches!(
        service.branches(&repo.path).await,
        Err(GitError::Overloaded)
    ));
    assert!(!first.await.unwrap().is_dirty());
    assert_eq!(service.branches(&repo.path).await.unwrap().len(), 1);
    assert_eq!(service.metrics().cache_entries, 1);
    assert_eq!(service.metrics().path_cache_entries, 1);
    assert_eq!(service.metrics().git_commands, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_mutation_still_finishes_and_invalidates_caches() {
    let repo = Repo::new();
    let program = script(
        &repo,
        "write-git",
        "case \"$*\" in *'worktree add'*) : > \"$0.ready\"; sleep 0.15;; esac\nexec git \"$@\"",
    );
    let service = GitService::new(GitServiceOptions {
        git_program: program.clone(),
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 1);
    let destination = repo.destination("finish-after-cancel");
    let request = {
        let service = service.clone();
        let path = repo.path.clone();
        let destination = destination.clone();
        tokio::spawn(async move {
            service
                .create_worktree(
                    path,
                    destination,
                    paseo_git::WorktreeCheckout::Detached { revision: None },
                )
                .await
        })
    };
    wait_file(&program.with_extension("ready")).await;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    // Warm an old snapshot while the write is still in progress. Completion
    // must invalidate it even though there is no longer an initiating caller.
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 1);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if destination.join(".git").exists()
                && service.metrics().active_commands == 0
                && service.list_worktrees(&repo.path).await.unwrap().len() == 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
