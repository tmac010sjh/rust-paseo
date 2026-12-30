mod common;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{GitService, GitServiceOptions};
use std::{fs, path::Path, sync::Barrier, thread, time::Duration};

#[cfg(target_os = "linux")]
fn descriptors() -> std::collections::BTreeMap<i32, std::path::PathBuf> {
    let dir = fs::canonicalize("/proc/self/fd").unwrap();
    fs::read_dir(&dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let fd = entry.file_name().to_str().unwrap().parse().unwrap();
            (fd, fs::read_link(entry.path()).unwrap())
        })
        .filter(|(_, target)| target != &dir)
        .collect()
}

#[tokio::test]
async fn concurrent_switch_preserves_the_rejected_trees_index_and_head() {
    let repo = Repo::new();
    let home = repo.temp.path();
    let clean = repo.destination("clean");
    let dirty = repo.destination("dirty");
    for path in [&clean, &dirty] {
        repo.git(["worktree", "add", path.to_str().unwrap()]);
    }
    repo.write("tracked.txt", "new upstream\n");
    repo.git(["commit", "-am", "advance main"]);
    fs::write(dirty.join("tracked.txt"), "staged\n").unwrap();
    git_at(&dirty, home, ["add", "tracked.txt"]);
    fs::write(dirty.join("tracked.txt"), "unstaged\n").unwrap();

    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    let before = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(before.len(), 3);
    #[cfg(target_os = "linux")]
    let initial = descriptors();
    let start = Barrier::new(2);
    let switch = |path: &Path, branch: &str| {
        start.wait();
        git_at_unchecked(path, home, ["switch", "-c", branch, "main"])
    };
    let (ok, refused) = thread::scope(|scope| {
        let other = scope.spawn(|| switch(&clean, "accepted"));
        let refused = switch(&dirty, "rejected");
        (other.join().unwrap(), refused)
    });
    assert_eq!(ok.status.code(), Some(0), "{ok:?}");
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert!(String::from_utf8_lossy(&refused.stderr).contains("tracked.txt"));
    let missing = git_at_unchecked(
        &repo.path,
        home,
        ["show-ref", "--verify", "--quiet", "refs/heads/rejected"],
    );
    assert_eq!(missing.status.code(), Some(1));

    // No invalidation: list_worktrees must revalidate linked HEADs inside the TTL.
    let after = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(after.len(), 3);
    for (path, branch, rev) in [(&clean, "accepted", "main"), (&dirty, "dirty", "main^")] {
        let expected = repo.git(["rev-parse", rev]).stdout;
        assert_eq!(git_at(path, home, ["rev-parse", "HEAD"]).stdout, expected);
        let tree = after.iter().find(|t| t.path == *path).unwrap();
        assert_eq!(
            tree.head.as_deref(),
            Some(std::str::from_utf8(&expected).unwrap().trim())
        );
        assert_eq!(tree.branch, Some(format!("refs/heads/{branch}")));
        let status = service.status(path).await.unwrap();
        assert_eq!(status.branch.as_deref(), Some(branch));
        assert_eq!(status.head, tree.head);
        assert_eq!(status.is_dirty(), path == &dirty);
    }
    assert_eq!(
        fs::read(clean.join("tracked.txt")).unwrap(),
        b"new upstream\n"
    );
    assert_eq!(
        git_at(&dirty, home, ["show", ":tracked.txt"]).stdout,
        b"staged\n"
    );
    assert_eq!(fs::read(dirty.join("tracked.txt")).unwrap(), b"unstaged\n");
    assert_eq!(service.metrics().active_commands, 0);
    #[cfg(target_os = "linux")]
    assert_eq!(descriptors(), initial);

    // Retry at the original commit. No reset or stash may be needed to keep
    // both versions of the edited file, and the sibling must stay on its accepted branch.
    git_at(&dirty, home, ["switch", "-c", "rejected", "HEAD"]);
    service.invalidate(&dirty).await.unwrap();
    let retried = service.status(&dirty).await.unwrap();
    assert_eq!(retried.branch.as_deref(), Some("rejected"));
    assert!(retried.is_dirty());
    assert_eq!(
        git_at(&dirty, home, ["rev-parse", "HEAD"]).stdout,
        repo.git(["rev-parse", "main^"]).stdout
    );
    assert_eq!(
        git_at(&dirty, home, ["show", ":tracked.txt"]).stdout,
        b"staged\n"
    );
    assert_eq!(fs::read(dirty.join("tracked.txt")).unwrap(), b"unstaged\n");
    let current = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(current.len(), 3);
    for tree in current.iter() {
        if tree.path == dirty {
            assert_eq!(tree.head, retried.head);
            assert_eq!(tree.branch.as_deref(), Some("refs/heads/rejected"));
        } else {
            assert!(after.contains(tree));
        }
    }
    assert_eq!(service.metrics().active_commands, 0);
    #[cfg(target_os = "linux")]
    assert_eq!(descriptors(), initial);
}
