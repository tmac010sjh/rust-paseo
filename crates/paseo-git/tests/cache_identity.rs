mod common;

use common::{Repo, git_at};
use paseo_git::{DiffTarget, GitMetrics, GitService, GitServiceOptions, Status};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

fn options() -> GitServiceOptions {
    GitServiceOptions {
        cache_ttl: Duration::from_secs(120),
        error_ttl: Duration::from_secs(120),
        ..Default::default()
    }
}

fn native(path: &Path, args: &[&str]) -> String {
    let home = path.parent().unwrap();
    String::from_utf8(git_at(path, home, args).stdout).unwrap()
}

fn head(path: &Path) -> String {
    native(path, &["rev-parse", "HEAD"]).trim_end().to_owned()
}

fn linked(repo: &Repo) -> PathBuf {
    let slot = repo.destination("reused slot");
    repo.git(["worktree", "add", "-b", "topic", slot.to_str().unwrap()]);
    slot
}

fn replace(repo: &Repo, slot: &Path) {
    let fresh = Repo::new();
    fresh.git(["branch", "-m", "topic"]);
    fresh.git(["commit", "--allow-empty", "-m", "independent"]);
    let moved = repo.destination("moved");
    repo.git([
        "worktree",
        "move",
        slot.to_str().unwrap(),
        moved.to_str().unwrap(),
    ]);
    fs::rename(&fresh.path, slot).unwrap();
}

fn dirty(path: &Path, name: &str, lines: usize) {
    fs::write(path.join(name), "index\n".repeat(lines)).unwrap();
    native(path, &["add", "--", name]);
    fs::write(path.join(name), "working\n".repeat(lines + 1)).unwrap();
}

fn check_cost(label: &str, before: GitMetrics, after: GitMetrics, hits: u64, commands: u64) {
    let actual_hits = after.cache_hits - before.cache_hits;
    let actual_commands = after.git_commands - before.git_commands;
    let loads = after.read_loads - before.read_loads;
    eprintln!("{label}: hits={actual_hits} git_commands={actual_commands} loads={loads}");
    assert_eq!(
        (actual_hits, actual_commands, loads),
        (hits, commands, commands),
        "{label}"
    );
}

// Each tree has one text file added to the index and then edited. Compare the
// service's eight views to independent Git invocations, not a second GitService.
async fn check_views(service: &GitService, path: &Path, label: &str, hot: bool) -> Arc<Status> {
    let before = service.metrics();
    let status = service.status(path).await.unwrap(); // deliberately before probe
    let branch = service.current_branch(path).await.unwrap().unwrap();
    assert_eq!(
        branch,
        native(path, &["branch", "--show-current"]).trim_end()
    );
    assert_eq!(status.branch.as_ref(), Some(&branch));
    assert_eq!(status.head.as_deref(), Some(head(path).as_str()), "{label}");
    assert_eq!(status.entries.len(), 1);
    let file = &status.entries[0];
    assert_eq!(
        format!(
            "{}{} {}\0",
            file.index_status,
            file.worktree_status,
            file.path.display()
        ),
        native(path, &["status", "--porcelain=v1", "-z", "-uall"]),
        "status {label}"
    );

    let repo = service.probe(path).await.unwrap();
    assert_eq!(
        format!(
            "{}\n{}\n{}\n",
            repo.root.display(),
            repo.git_dir.display(),
            repo.common_dir.display()
        ),
        native(
            path,
            &[
                "rev-parse",
                "--show-toplevel",
                "--absolute-git-dir",
                "--path-format=absolute",
                "--git-common-dir"
            ]
        ),
        "probe {label}"
    );
    assert_eq!(repo.is_linked_worktree, repo.git_dir != repo.common_dir);

    let branches = service.branches(path).await.unwrap();
    let mut refs = String::new();
    for b in branches.iter() {
        assert_eq!(b.reference, format!("refs/heads/{}", b.name));
        assert_eq!(b.is_current, b.name == branch);
        refs.push_str(&format!("{} {}\n", b.head, b.reference));
    }
    assert_eq!(
        refs,
        native(path, &["show-ref", "--heads"]),
        "branches {label}"
    );

    // Preserve the embedded newline in the source repository's path.
    let trees = service.list_worktrees(path).await.unwrap();
    let mut registry = String::new();
    for tree in trees.iter() {
        registry.push_str(&format!(
            "worktree {}\0HEAD {}\0branch {}\0\0",
            tree.path.display(),
            tree.head.as_ref().unwrap(),
            tree.branch.as_ref().unwrap()
        ));
    }
    assert_eq!(
        registry,
        native(path, &["worktree", "list", "--porcelain", "-z"]),
        "worktrees {label}"
    );

    for (target, args) in [
        (
            DiffTarget::WorkingTree,
            &["diff-files", "--numstat", "-z"][..],
        ),
        (
            DiffTarget::Index,
            &["diff-index", "--cached", "--numstat", "-z", "HEAD"],
        ),
        (DiffTarget::Head, &["diff", "--numstat", "-z", "HEAD"]),
    ] {
        let diff = service.diff_summary(path, target).await.unwrap();
        assert_eq!(diff.files.len(), 1);
        let entry = &diff.files[0];
        assert_eq!(entry.additions, Some(diff.additions));
        assert_eq!(entry.deletions, Some(diff.deletions));
        assert_eq!(
            format!(
                "{}\t{}\t{}\0",
                diff.additions,
                diff.deletions,
                entry.path.display()
            ),
            native(path, args),
            "{target:?} {label}"
        );
    }
    let after = service.metrics();
    let (hits, commands) = if hot { (8, 0) } else { (0, 8) };
    check_cost(label, before, after, hits, commands);
    assert_eq!(
        after.path_resolutions - before.path_resolutions,
        u64::from(!hot),
        "{label}"
    );
    status
}

#[tokio::test]
async fn missing_slot_shares_one_error_until_external_worktree_add() {
    let repo = Repo::new();
    let slot = repo.destination("reused slot");
    let service = GitService::new(options()).unwrap();
    let error = service.probe(&slot).await.unwrap_err();
    assert_eq!(service.status(&slot).await.unwrap_err(), error);
    let missing = service.metrics();
    assert_eq!(missing.path_resolutions, 1);
    assert_eq!(missing.git_commands, 0);
    assert_eq!(missing.path_cache_entries, 1);

    assert_eq!(linked(&repo), slot);
    assert_eq!(
        service.current_branch(&slot).await.unwrap().as_deref(),
        Some("topic")
    );
    assert_eq!(service.metrics().path_resolutions, 2);
    assert_eq!(service.metrics().path_cache_entries, 1);
}

#[tokio::test]
async fn first_read_before_notification_sees_independent_repo_on_same_branch() {
    let repo = Repo::new();
    let slot = linked(&repo);
    let side = Repo::new();
    dirty(&slot, "old.txt", 1);
    dirty(&side.path, "side.txt", 2);
    let service = GitService::new(options()).unwrap();
    let old = check_views(&service, &slot, "linked", false).await;
    let warm = check_views(&service, &slot, "linked repeat", true).await;
    assert!(Arc::ptr_eq(&old, &warm));
    let side_old = check_views(&service, &side.path, "side", false).await;
    let entries = service.metrics().cache_entries;

    replace(&repo, &slot);
    dirty(&slot, "new.txt", 3);
    let first = check_views(&service, &slot, "replacement first", false).await;
    assert_eq!(first.branch, old.branch);
    assert_ne!(first.head, old.head);
    let repeat = check_views(&service, &slot, "replacement repeat", true).await;
    assert!(Arc::ptr_eq(&first, &repeat));
    let side_now = check_views(&service, &side.path, "side after replacement", true).await;
    assert!(Arc::ptr_eq(&side_old, &side_now));
    assert_eq!(service.metrics().cache_entries, entries);
}

#[tokio::test]
async fn replacing_only_the_git_directory_is_visible_through_a_warm_subdirectory() {
    let repo = Repo::new();
    let nested = repo.path.join("nested");
    fs::create_dir(&nested).unwrap();
    let fresh = Repo::new();
    fresh.git(["checkout", "-b", "other"]);
    fresh.git(["commit", "--allow-empty", "-m", "different"]);
    let service = GitService::new(options()).unwrap();
    let old = service.status(&nested).await.unwrap();
    service.current_branch(&nested).await.unwrap();
    let before = service.metrics();
    fs::rename(repo.path.join(".git"), repo.destination("old-git")).unwrap();
    fs::rename(fresh.path.join(".git"), repo.path.join(".git")).unwrap();
    let branch = service.current_branch(&nested).await.unwrap().unwrap();
    let current = service.status(&nested).await.unwrap();
    assert_eq!(
        branch,
        native(&repo.path, &["branch", "--show-current"]).trim_end()
    );
    assert_ne!(old.branch, current.branch);
    assert_ne!(old.head, current.head);
    assert_eq!(current.head.as_deref(), Some(head(&repo.path).as_str()));
    assert!(Arc::ptr_eq(
        &current,
        &service.status(&repo.path).await.unwrap()
    ));
    check_cost("git dir swap", before, service.metrics(), 1, 2);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_old_status_cannot_be_joined_or_refill_the_only_slot() {
    use tokio::time::{sleep, timeout};
    let repo = Repo::new();
    let slot = linked(&repo);
    let original = head(&slot);
    // The first real Git has already emitted the old snapshot. Hold its pipe
    // open until the replacement read completes, independent of scheduling.
    let program = common::script(
        &repo,
        "hold-git",
        r#"
if [ -f "$0.ready" ]; then exec git "$@"; fi
git "$@" || exit $?
: > "$0.ready"
while [ ! -f "$0.release" ]; do sleep 0.02; done
"#,
    );
    let service = GitService::new(GitServiceOptions {
        git_program: program.clone(),
        max_cache_entries: 1,
        ..options()
    })
    .unwrap();
    let before = service.metrics();
    let pending = {
        let service = service.clone();
        let path = slot.clone();
        tokio::spawn(async move { service.status(path).await.unwrap() })
    };
    let deadline = Duration::from_secs(5);
    timeout(deadline, async {
        while !program.with_extension("ready").exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first Git should have emitted status");
    replace(&repo, &slot);
    let expected = head(&slot);
    assert_ne!(original, expected);
    let fresh = timeout(deadline, service.status(&slot)).await;
    fs::write(program.with_extension("release"), b"").unwrap();
    let old = pending.await.unwrap();
    let fresh = fresh.expect("must not join old flight").unwrap();
    assert_eq!(old.head.as_deref(), Some(original.as_str()));
    assert_eq!(fresh.head.as_deref(), Some(expected.as_str()));
    assert!(Arc::ptr_eq(&fresh, &service.status(&slot).await.unwrap()));
    let after = service.metrics();
    check_cost("delayed old flight", before, after, 1, 2);
    assert_eq!(after.singleflight_joins, 0);
    assert_eq!(after.cache_entries, 1);
    assert_eq!(after.active_commands, 0);
}
