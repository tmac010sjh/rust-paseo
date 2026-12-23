//! RP-7E: move dirty linked trees and immediately reuse every cached path.
mod common;

use common::{Repo, git_at};
use paseo_git::{GitService, GitServiceOptions, Status, StatusEntry, StatusKind, Worktree};
use std::{
    fs, mem,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

struct Tree {
    path: PathBuf,
    branch: String,
}

impl Tree {
    fn add(repo: &Repo, path: PathBuf, branch: String) -> Self {
        repo.git([
            "worktree",
            "add",
            "-b",
            &branch,
            path.to_str().unwrap(),
            "main",
        ]);
        // The same relative file has different index and working bytes in each
        // tree. A unique untracked name also makes cross-tree status leaks visible.
        fs::write(path.join("tracked.txt"), format!("index {branch}\n")).unwrap();
        git_at(&path, repo.temp.path(), ["add", "--", "tracked.txt"]);
        fs::write(path.join("tracked.txt"), format!("edit {branch}\n")).unwrap();
        fs::write(path.join(format!("{branch}.dirty")), &branch).unwrap();
        Self { path, branch }
    }

    fn check_dirty(&self, repo: &Repo) {
        let Self { path, branch } = self;
        assert_eq!(
            git_at(path, repo.temp.path(), ["show", ":tracked.txt"]).stdout,
            format!("index {branch}\n").as_bytes(),
            "index at {path:?}"
        );
        assert_eq!(
            fs::read_to_string(path.join("tracked.txt")).unwrap(),
            format!("edit {branch}\n"),
            "edit at {path:?}"
        );
        assert_eq!(
            fs::read_to_string(path.join(format!("{branch}.dirty"))).unwrap(),
            *branch,
            "untracked at {path:?}"
        );
    }

    fn native_status(&self, repo: &Repo, registry: &[Worktree]) -> Status {
        let Self { path, branch } = self;
        let registered = registry.iter().find(|w| w.path == *path).unwrap();
        assert_eq!(registered.branch, Some(format!("refs/heads/{branch}")));
        // Porcelain v1 is independent of the service's v2 parser. This fixture
        // has only MM and ?? records (none for the clean main checkout).
        let output = git_at(
            path,
            repo.temp.path(),
            ["status", "--porcelain=v1", "-b", "-z", "-uall"],
        );
        let text = String::from_utf8(output.stdout).unwrap();
        let mut records = text.split_terminator('\0');
        let current = records.next().unwrap().strip_prefix("## ").unwrap();
        assert_eq!(current, branch, "{path:?}");
        let entries = records
            .map(|record| {
                let (xy, file) = record.split_once(' ').unwrap();
                let kind = match xy {
                    "MM" => StatusKind::Tracked,
                    "??" => StatusKind::Untracked,
                    _ => panic!("unexpected status at {path:?}: {record:?}"),
                };
                StatusEntry {
                    path: file.into(),
                    original_path: None,
                    index_status: char::from(xy.as_bytes()[0]),
                    worktree_status: char::from(xy.as_bytes()[1]),
                    kind,
                    submodule: "N...".into(),
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(
            entries.len(),
            if path == &repo.path { 0 } else { 2 },
            "{path:?}"
        );
        Status {
            branch: Some(current.into()),
            head: registered.head.clone(),
            entries,
            ..Status::default()
        }
    }
}

// The registry is shared and stable throughout a checkpoint. Read it once via
// Git but compare the service's entire result from *each* querying directory.
fn native_registry(repo: &Repo) -> Vec<Worktree> {
    let output = repo.git(["worktree", "list", "--porcelain", "-z"]);
    let text = String::from_utf8(output.stdout).unwrap();
    text.split_terminator("\0\0")
        .map(|record| {
            let mut fields = record.split('\0');
            let mut field = |prefix: &str| fields.next().unwrap().strip_prefix(prefix).unwrap();
            let tree = Worktree {
                path: field("worktree ").into(),
                head: Some(field("HEAD ").into()),
                branch: Some(field("branch ").into()),
                detached: false,
                bare: false,
                locked: None,
                prunable: None,
            };
            assert_eq!(fields.next(), None, "unexpected registration: {record:?}");
            tree
        })
        .collect()
}

async fn checkpoint(phase: &str, repo: &Repo, service: &GitService, trees: &[Tree]) {
    let registry = native_registry(repo);
    assert_eq!(registry.len(), trees.len());
    let expected: Vec<_> = trees
        .iter()
        .map(|tree| tree.native_status(repo, &registry))
        .collect();

    for pass in ["cold", "cached"] {
        let before = service.metrics();
        let barrier = Arc::new(Barrier::new(trees.len()));
        let mut readers = JoinSet::new();
        for (i, tree) in trees.iter().enumerate() {
            let path = tree.path.clone();
            let service = service.clone();
            let barrier = barrier.clone();
            readers.spawn(async move {
                barrier.wait().await;
                let start = Instant::now();
                let result = tokio::join!(
                    service.current_branch(&path),
                    service.status(&path),
                    service.list_worktrees(&path),
                );
                (i, start.elapsed(), result)
            });
        }

        let mut times = Vec::new();
        let mut mismatches = 0;
        while let Some(result) = readers.join_next().await {
            let (i, elapsed, (branch, status, list)) = result.unwrap();
            times.push(elapsed);
            let want = &expected[i];
            let list_ok = list.as_deref() == Ok(&registry);
            if branch.as_ref() != Ok(&want.branch) || status.as_deref() != Ok(want) || !list_ok {
                mismatches += 1;
                eprintln!(
                    "{phase}/{pass} {:?}: expected={want:?} branch={branch:?} status={status:?} list_ok={list_ok} list_error={:?}",
                    trees[i].path,
                    list.err()
                );
            }
        }
        times.sort_unstable();
        let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
        let after = service.metrics();
        let commands = after.git_commands - before.git_commands;
        let hits = after.cache_hits - before.cache_hits;
        println!(
            "{phase}/{pass} trees={} mismatches={mismatches} git_commands={commands} hits={hits} tree_p50={:?} tree_p99={:?}",
            times.len(),
            percentile(50),
            percentile(99)
        );
        assert_eq!(mismatches, 0);
        assert_eq!(after.active_commands, 0);
        let reads = 3 * trees.len() as u64;
        assert_eq!(
            (commands, hits),
            if pass == "cold" {
                (reads, 0)
            } else {
                (0, reads)
            }
        );
    }
}

async fn relocate(count: usize) {
    let repo = Repo::new();
    let mut trees = vec![Tree {
        path: repo.path.clone(),
        branch: "main".into(),
    }];
    for i in 0..count {
        trees.push(Tree::add(
            &repo,
            repo.destination(&format!("slot {i}")),
            format!("original-{i}"),
        ));
    }
    // Give the replacement branches a different HEAD from the moved trees.
    repo.git(["commit", "--allow-empty", "-m", "replacement base"]);
    // Keep pre-move entries live across the whole external mutation batch,
    // even for 100 moves. Preserve the default command concurrency limit.
    let options = GitServiceOptions {
        cache_ttl: Duration::from_secs(3600),
        max_cache_entries: 4096,
        ..GitServiceOptions::default()
    };
    let service = GitService::new(options.clone()).unwrap();
    checkpoint("before", &repo, &service, &trees).await;

    let mut replacements = Vec::new();
    for (i, tree) in trees[1..].iter_mut().enumerate() {
        let dest = repo.destination(&format!("moved {i}"));
        repo.git([
            "worktree",
            "move",
            tree.path.to_str().unwrap(),
            dest.to_str().unwrap(),
        ]);
        let old = mem::replace(&mut tree.path, dest);
        let replacement = Tree::add(&repo, old, format!("replacement-{i}"));
        assert!(
            !replacement
                .path
                .join(format!("{}.dirty", tree.branch))
                .try_exists()
                .unwrap()
        );
        replacements.push(replacement);
    }
    trees.extend(replacements);
    // Invalidate all querying roots, not just the old paths: main also cached
    // the old registry. No service restart or sleep between the two snapshots.
    for tree in &trees {
        service.invalidate(&tree.path).await.unwrap();
    }
    checkpoint("after", &repo, &service, &trees).await;
    for tree in &trees[1..] {
        tree.check_dirty(&repo);
    }
    let metrics = service.metrics();
    println!("moved={count} reused={count} {metrics:?}");
    assert!(metrics.peak_commands <= options.max_concurrency);
    drop(service);
    repo.temp.close().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relocate_small() {
    relocate(4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual RP-7E: 100 moves and 100 replacements"]
async fn relocate_hundred() {
    relocate(100).await;
}
