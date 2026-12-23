//! RP-5U: all external mutations target a disposable repository, never this checkout.
mod common;
#[path = "worktree_churn/oracle.rs"]
mod oracle;

use common::{Repo, git_at};
use paseo_git::{GitService, GitServiceOptions};
use std::{fs, mem, path::Path, time::Instant};
use tokio::time::sleep;

// A distinct staged file plus an unstaged edit makes both status and HEAD diff
// identify the tree and generation, even when many branches share a commit.
fn mark(repo: &Repo, path: &Path, branch: &str, lines: usize) {
    let file = format!("{branch}.txt");
    fs::write(path.join(&file), "staged\n").unwrap();
    git_at(path, repo.temp.path(), ["add", "--", &file]);
    fs::write(
        path.join(file),
        format!("staged\n{}", "edit\n".repeat(lines)),
    )
    .unwrap();
}

fn add(repo: &Repo, path: &Path, branch: &str, start: &str, lines: usize) {
    repo.git([
        "worktree",
        "add",
        "-b",
        branch,
        path.to_str().unwrap(),
        start,
    ]);
    mark(repo, path, branch, lines);
}

async fn matrix(count: usize) {
    let started = Instant::now();
    let repo = Repo::new();
    let mut options = GitServiceOptions::default();
    if count == 100 {
        // Leave space for the full burst even with skewed shard placement.
        // Exercise the real default process limit and both default TTLs.
        options.max_cache_entries = 8192;
    }
    let service = GitService::new(options.clone()).unwrap();
    let mut paths: Vec<_> = (0..count)
        .map(|i| {
            let path = repo.destination(&format!("tree-{i}"));
            add(&repo, &path, &format!("initial-{i}"), "main", i + 1);
            path
        })
        .collect();
    oracle::checkpoint("initial", &repo, &service, &paths).await;

    // Four equal cohorts: untouched controls, switch, move, remove/recreate.
    let n = count / 4;
    for (i, path) in paths[n..2 * n].iter().enumerate() {
        // Refresh immediately before the external change, even if the native
        // comparisons for a large batch took longer than the positive TTL.
        let before = service.status(path).await.unwrap();
        let branch = format!("switched-{i}");
        git_at(path, repo.temp.path(), ["switch", "-c", &branch]);
        git_at(path, repo.temp.path(), ["commit", "-am", "switch"]);
        mark(&repo, path, &branch, count + i + 1);
        service.invalidate(path).await.unwrap();
        let after = service.status(path).await.unwrap();
        assert_ne!(before.branch, after.branch);
        assert_ne!(before.head, after.head);
        assert_ne!(before.entries, after.entries);
    }
    // The registry is cached under the querying tree, not the changed tree.
    service.invalidate(&repo.path).await.unwrap();
    oracle::checkpoint("switch", &repo, &service, &paths).await;

    let mut moved_from = Vec::new();
    for (i, path) in paths[2 * n..3 * n].iter_mut().enumerate() {
        // Prime the old path right before moving it, not just in the last wave.
        service.status(&*path).await.unwrap();
        let dest = repo.destination(&format!("moved-{i}"));
        repo.git([
            "worktree",
            "move",
            path.to_str().unwrap(),
            dest.to_str().unwrap(),
        ]);
        moved_from.push(mem::replace(path, dest));
    }
    let (live, removed) = paths.split_at(3 * n);
    for path in removed {
        service.status(path).await.unwrap();
        git_at(path, repo.temp.path(), ["commit", "-am", "retire"]);
        repo.git(["worktree", "remove", path.to_str().unwrap()]);
    }
    // No notification for the move/removal, including for the main registry.
    sleep(options.cache_ttl).await;
    oracle::checkpoint("move+remove", &repo, &service, live).await;
    for path in &moved_from {
        oracle::absent(&repo, &service, path).await;
    }

    for (i, path) in removed.iter().enumerate() {
        // Start on the retired tip rather than the old cached HEAD. Do not
        // invalidate this path: recovery must also work after negative caching.
        oracle::absent(&repo, &service, path).await;
        let tip = format!("initial-{}", 3 * n + i);
        add(&repo, path, &format!("reborn-{i}"), &tip, 2 * count + i + 1);
    }
    service.invalidate(&repo.path).await.unwrap();
    sleep(options.error_ttl).await;
    oracle::checkpoint("recreate", &repo, &service, &paths).await;
    for path in &moved_from {
        oracle::absent(&repo, &service, path).await;
    }

    let metrics = service.metrics();
    assert!(metrics.cache_hits > 0);
    assert!(metrics.peak_commands <= options.max_concurrency);
    assert_eq!(metrics.active_commands, 0);
    assert!(metrics.cache_entries <= options.max_cache_entries);
    assert!(metrics.path_cache_entries <= options.max_cache_entries);
    drop(service);
    let home = repo.temp.path().to_owned();
    repo.temp.close().unwrap();
    assert!(!home.try_exists().unwrap());
    println!(
        "linked={count} elapsed={:?} {metrics:?} temp_removed=true",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worktree_churn_small() {
    matrix(8).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual RP-5U matrix: 100 real linked worktrees"]
async fn worktree_churn_hundred() {
    matrix(100).await;
}
