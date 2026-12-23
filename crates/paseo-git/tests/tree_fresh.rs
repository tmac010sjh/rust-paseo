//! RP-10C: external Git mutations with no invalidation or TTL wait.
mod common;

use common::{Repo, git_at};
use paseo_git::{GitError, GitService, GitServiceOptions, Worktree};
use std::{fmt::Write, fs, path::Path, sync::Arc, time::Duration};
use tokio::{sync::Barrier, task::JoinSet};

const SUB: &str = "代码 子目录";

fn options() -> GitServiceOptions {
    GitServiceOptions {
        cache_ttl: Duration::from_secs(120),
        max_concurrency: 1,
        ..Default::default()
    }
}

fn add(repo: &Repo, path: &Path, branch: &str, start: &str) {
    repo.git([
        "worktree",
        "add",
        "-b",
        branch,
        path.to_str().unwrap(),
        start,
    ]);
}

fn native(repo: &Repo) -> String {
    String::from_utf8(repo.git(["worktree", "list", "--porcelain", "-z"]).stdout).unwrap()
}

// Compare complete records, including order and the newline in Repo's main path.
fn porcelain(trees: &[Worktree]) -> String {
    let mut rows = String::new();
    for tree in trees {
        assert!(!tree.bare && tree.locked.is_none() && tree.prunable.is_none());
        write!(
            rows,
            "worktree {}\0HEAD {}\0",
            tree.path.display(),
            tree.head.as_ref().unwrap()
        )
        .unwrap();
        match (&tree.branch, tree.detached) {
            (Some(branch), false) => write!(rows, "branch {branch}\0\0").unwrap(),
            (None, true) => rows.push_str("detached\0\0"),
            _ => panic!("inconsistent HEAD: {tree:?}"),
        }
    }
    rows
}

#[tokio::test]
async fn external_changes_are_visible_from_every_surviving_root_and_subdirectory() {
    let repo = Repo::new();
    fs::create_dir(repo.path.join(SUB)).unwrap();
    for i in 0..6 {
        repo.write(Path::new(SUB).join("版本.txt"), format!("{i}\n"));
        repo.git(["add", "--all"]);
        repo.git(["commit", "-m", &format!("revision {i}")]);
    }
    let fixed = repo.destination("分离 HEAD");
    let source = repo.destination("功能 工作树");
    let moved = repo.destination("迁移 后");
    repo.git([
        "worktree",
        "add",
        "--detach",
        fixed.to_str().unwrap(),
        "main~5",
    ]);
    add(&repo, &source, "feature/原始", "main~4");
    let service = GitService::new(options()).unwrap();
    let mut stale = Vec::new();
    let mut check = async |phase: &'static str, links: &[&Path]| {
        let mut samples = Vec::new();
        for root in [repo.path.as_path(), fixed.as_path()]
            .into_iter()
            .chain(links.iter().copied())
        {
            for cwd in [root.to_path_buf(), root.join(SUB)] {
                let trees = service.list_worktrees(&cwd).await.unwrap();
                samples.push((cwd, porcelain(&trees)));
            }
        }
        let expected = native(&repo);
        assert_eq!(expected.matches("\0\0").count(), 2 + links.len());
        let misses: Vec<_> = samples
            .iter()
            .filter(|(_, rows)| *rows != expected)
            .collect();
        eprintln!("{phase}: {}/{} stale", misses.len(), samples.len());
        if let Some((cwd, actual)) = misses.first() {
            eprintln!("first mismatch at {cwd:?}: {actual:?} != {expected:?}");
            stale.push((phase, misses.len()));
        }
    };
    check("initial", &[&source]).await;
    repo.git([
        "worktree",
        "move",
        source.to_str().unwrap(),
        moved.to_str().unwrap(),
    ]);
    check("moved", &[&moved]).await;
    add(&repo, &source, "feature/reuse", "main~3");
    check("source reused", &[&source, &moved]).await;
    repo.git(["worktree", "remove", moved.to_str().unwrap()]);
    check("removed", &[&source]).await;
    add(&repo, &moved, "feature/rebuilt", "main~2");
    check("rebuilt", &[&source, &moved]).await;
    // No read while absent. Even the path set stays identical.
    repo.git(["worktree", "remove", moved.to_str().unwrap()]);
    add(&repo, &moved, "feature/replaced", "main~1");
    check("hot replacement", &[&source, &moved]).await;
    // Only the branch ref changes, then only HEAD's symbolic/detached state.
    git_at(
        &moved,
        repo.temp.path(),
        ["commit", "--allow-empty", "-m", "advance"],
    );
    check("branch advanced", &[&source, &moved]).await;
    git_at(&moved, repo.temp.path(), ["switch", "--detach", "HEAD"]);
    check("detached", &[&source, &moved]).await;
    assert!(stale.is_empty(), "stale first reads by phase: {stale:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changed_lists_share_one_load_per_repo_without_evicting_a_neighbor() {
    let service = GitService::new(options()).unwrap();
    let repos = [Repo::new(), Repo::new()];
    let side = Repo::new();
    let control = service.list_worktrees(&side.path).await.unwrap();
    for (i, repo) in repos.iter().enumerate() {
        fs::create_dir(repo.path.join(SUB)).unwrap();
        service.list_worktrees(&repo.path).await.unwrap();
        add(
            repo,
            &repo.destination(&format!("tree {i}")),
            "topic",
            "main",
        );
    }
    let before = service.metrics();
    let barrier = Arc::new(Barrier::new(50));
    let mut readers = JoinSet::new();
    for i in 0..50 {
        let index = i % 2;
        let mut cwd = repos[index].path.clone();
        if i % 4 < 2 {
            cwd.push(SUB);
        }
        let (service, barrier) = (service.clone(), barrier.clone());
        readers.spawn(async move {
            barrier.wait().await;
            (index, service.list_worktrees(cwd).await.unwrap())
        });
    }
    let expected = repos.each_ref().map(native);
    let mut shared = [None, None];
    while let Some(result) = readers.join_next().await {
        let (index, trees) = result.unwrap();
        assert_eq!(porcelain(&trees), expected[index]);
        assert!(Arc::ptr_eq(
            shared[index].get_or_insert_with(|| trees.clone()),
            &trees
        ));
    }
    assert!(Arc::ptr_eq(
        &control,
        &service.list_worktrees(&side.path).await.unwrap()
    ));
    let after = service.metrics();
    assert_eq!(after.git_commands - before.git_commands, 2);
    assert_eq!(after.read_loads - before.read_loads, 2);
    let joins = after.singleflight_joins - before.singleflight_joins;
    let hits = after.cache_hits - before.cache_hits;
    eprintln!(
        "50 readers + control: joins={joins} hits={hits} peak={}",
        after.peak_commands
    );
    assert_eq!(joins + hits, 49);
    assert_eq!(after.peak_commands, 1);
    assert_eq!(after.active_commands, 0);
    assert_eq!(after.cache_entries, before.cache_entries);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_roots_share_only_current_checks_of_identical_lists() {
    let repo = Repo::new();
    let a = repo.destination("first");
    let b = repo.destination("second");
    add(&repo, &a, "first", "main");
    add(&repo, &b, "second", "main");
    let service = GitService::new(options()).unwrap();
    let old = service.list_worktrees(&a).await.unwrap();
    repo.git(["commit", "--allow-empty", "-m", "advance main"]);
    let main = service.list_worktrees(&repo.path).await.unwrap();
    let other = service.list_worktrees(&b).await.unwrap();
    assert_ne!(old[0].head, main[0].head);

    let read_all = async || {
        let (root, first, second) = tokio::join!(
            service.list_worktrees(&repo.path),
            service.list_worktrees(&a),
            service.list_worktrees(&b),
        );
        let rows = [root.unwrap(), first.unwrap(), second.unwrap()];
        let expected = native(&repo);
        for trees in &rows {
            assert_eq!(porcelain(trees), expected);
        }
        rows
    };
    // Same paths, but only a is stale. A verdict for main or b cannot cover a.
    let current = read_all().await;
    assert!(Arc::ptr_eq(&main, &current[0]));
    assert!(Arc::ptr_eq(&other, &current[2]));
    assert!(!Arc::ptr_eq(&old, &current[1]));
    let hot = read_all().await;
    for (prev, now) in current.iter().zip(&hot) {
        assert!(Arc::ptr_eq(prev, now));
    }
    assert_eq!(service.metrics().git_commands, 4);

    // No successful scan from the previous batch may satisfy this batch.
    git_at(&b, repo.temp.path(), ["switch", "--detach", "HEAD"]);
    read_all().await;
    assert_eq!(service.metrics().git_commands, 7);
}

#[tokio::test]
async fn packed_and_overriding_loose_heads_are_checked_from_a_linked_tree_at_capacity() {
    let repo = Repo::new();
    let linked = repo.destination("linked");
    add(&repo, &linked, "topic", "main");
    let service = GitService::new(GitServiceOptions {
        max_cache_entries: 1,
        ..options()
    })
    .unwrap();
    repo.git(["pack-refs", "--all"]);
    let old = service.list_worktrees(&linked).await.unwrap();
    assert!(Arc::ptr_eq(
        &old,
        &service.list_worktrees(&linked).await.unwrap()
    ));
    assert_eq!(service.metrics().git_commands, 1);

    repo.git(["commit", "--allow-empty", "-m", "new main"]);
    repo.git(["pack-refs", "--all"]);
    assert!(!repo.path.join(".git/refs/heads/main").exists());
    let current = service.list_worktrees(&linked).await.unwrap();
    assert_ne!(old[0].head, current[0].head);
    assert_eq!(porcelain(&current), native(&repo));
    assert_eq!(service.metrics().git_commands, 2);

    // The packed topic still names the old commit. The new loose ref must win.
    git_at(
        &linked,
        repo.temp.path(),
        ["commit", "--allow-empty", "-m", "new topic"],
    );
    assert!(repo.path.join(".git/refs/heads/topic").is_file());
    let advanced = service.list_worktrees(&linked).await.unwrap();
    assert_ne!(current[1].head, advanced[1].head);
    assert_eq!(porcelain(&advanced), native(&repo));
    repo.git(["pack-refs", "--all"]);
    assert!(Arc::ptr_eq(
        &advanced,
        &service.list_worktrees(&linked).await.unwrap()
    ));
    assert_eq!(service.metrics().git_commands, 3);
    assert_eq!(service.metrics().cache_entries, 1);
}

#[tokio::test]
async fn refresh_propagates_the_runner_output_limit_instead_of_returning_old_rows() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        max_output_bytes: native(&repo).len(),
        ..options()
    })
    .unwrap();
    assert_eq!(service.list_worktrees(&repo.path).await.unwrap().len(), 1);
    add(&repo, &repo.destination("extra"), "extra", "main");
    assert_eq!(
        service.list_worktrees(&repo.path).await.unwrap_err(),
        GitError::OutputLimit {
            operation: "worktrees"
        }
    );
}
