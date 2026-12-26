//! Regression coverage for index state isolation between linked worktrees.
mod common;

use common::{Repo, git_at};
use paseo_git::{GitService, GitServiceOptions};
use std::{fs, path::Path, time::Duration};

const FILE: &str = "shared.txt";

fn native_status(tree: &Path, home: &Path) -> Vec<u8> {
    git_at(
        tree,
        home,
        ["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )
    .stdout
}

async fn assert_status_matches(service: &GitService, tree: &Path, home: &Path, step: &str) {
    let status = service.status(tree).await.unwrap();
    let actual: Vec<u8> = status
        .entries
        .iter()
        .flat_map(|entry| {
            let index = if entry.index_status == '.' {
                ' '
            } else {
                entry.index_status
            };
            let worktree = if entry.worktree_status == '.' {
                ' '
            } else {
                entry.worktree_status
            };
            format!("{index}{worktree} {}\0", entry.path.display()).into_bytes()
        })
        .collect();
    assert_eq!(actual, native_status(tree, home), "{step} at {tree:?}");
}

fn stage_then_edit(tree: &Path, home: &Path, staged: &str, unstaged: &str) {
    fs::write(tree.join(FILE), staged).unwrap();
    git_at(tree, home, ["add", "--", FILE]);
    fs::write(tree.join(FILE), unstaged).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_path_index_and_worktree_states_stay_isolated() {
    let repo = Repo::new();
    let home = repo.temp.path();
    let left = repo.destination("linked-left");
    let right = repo.destination("linked-right");
    repo.git(["worktree", "add", "-b", "left", left.to_str().unwrap()]);
    repo.git(["worktree", "add", "-b", "right", right.to_str().unwrap()]);

    // Both worktrees modify the same tracked relative path, with distinct index
    // blobs and distinct worktree contents. Keep the service cache warm throughout.
    stage_then_edit(&left, home, "left staged\n", "left unstaged\n");
    stage_then_edit(&right, home, "right staged\n", "right unstaged\n");
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        ..Default::default()
    })
    .unwrap();

    assert_status_matches(&service, &left, home, "initial left").await;
    assert_status_matches(&service, &right, home, "initial right").await;
    assert_status_matches(&service, &left, home, "interleaved left").await;
    assert_status_matches(&service, &right, home, "interleaved right").await;

    // Only the left index changes. The right tree must retain its original staged
    // and unstaged state after the left cache entry refreshes.
    fs::write(left.join(FILE), "left restaged\n").unwrap();
    git_at(&left, home, ["add", "--", FILE]);
    fs::write(left.join(FILE), "left after restage\n").unwrap();
    assert_status_matches(&service, &left, home, "left after index update").await;
    assert_status_matches(&service, &right, home, "right after left index update").await;
    assert_status_matches(&service, &left, home, "left repeated after update").await;
}
