//! RP-8F: merge state belongs to a single linked worktree, not its common dir.
#[path = "unmerged_views/oracle.rs"]
mod oracle;

use oracle::{Git, Snapshot};
use paseo_git::{GitService, GitServiceOptions, StatusKind};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const LIMIT: Duration = Duration::from_secs(10);
const UU: &str = "src/双 改.txt";
const AA: &str = "src/双增\n文件.txt";
const DU: &str = "src/我删\t对方改.txt";
const UD: &str = "src/我改 对方删.txt";
// Expected XY in path order [UU, AA, DU, UD]. A clean path has no record.
const CLEAN: [&str; 4] = [".."; 4];
const CONFLICTS: [&str; 4] = ["UU", "AA", "DU", "UD"];

async fn seed(git: &mut Git, main: &Path) {
    fs::create_dir_all(main.join("src")).unwrap();
    git.run(main, &["init", "--template=", "-b", "main"]).await;
    for path in [UU, DU, UD] {
        fs::write(main.join(path), format!("base {path}\n")).unwrap();
    }
    git.run(main, &["add", "--all"]).await;
    git.run(main, &["commit", "-m", "base"]).await;
    git.run(main, &["branch", "incoming"]).await;
    for (branch, modified, deleted) in [("incoming", DU, UD), ("main", UD, DU)] {
        git.run(main, &["switch", branch]).await;
        for path in [UU, AA, modified] {
            fs::write(main.join(path), format!("{branch} {path}\n")).unwrap();
        }
        fs::remove_file(main.join(deleted)).unwrap();
        git.run(main, &["add", "--all"]).await;
        git.run(main, &["commit", "-m", branch]).await;
    }
}

struct View<'a> {
    service: &'a GitService,
    root: &'a Path,
    merge_head: PathBuf,
    snapshot: Snapshot,
}

impl<'a> View<'a> {
    async fn open(service: &'a GitService, git: &mut Git, root: &'a Path, common: &Path) -> Self {
        let repo = service.probe(root).await.unwrap();
        assert!(repo.is_linked_worktree);
        assert_eq!(repo.common_dir, common);
        let view = Self {
            service,
            root,
            merge_head: repo.git_dir.join("MERGE_HEAD"),
            snapshot: git.snapshot(root).await,
        };
        view.check(CLEAN).await;
        view
    }

    async fn check(&self, codes: [&str; 4]) {
        let before = self.service.metrics().git_commands;
        let status = self.service.status(self.root).await.unwrap();
        assert_eq!(self.service.metrics().git_commands, before + 1);
        assert_eq!(*status, self.snapshot.status, "{:?}", self.root);
        assert_eq!(self.merge_head.try_exists().unwrap(), codes != CLEAN);
        assert_eq!(
            status.entries.len(),
            codes.iter().filter(|&&c| c != "..").count()
        );
        for (path, xy) in [UU, AA, DU, UD].into_iter().zip(codes) {
            let entry = status.entries.iter().find(|e| e.path == Path::new(path));
            if xy == ".." {
                assert!(entry.is_none(), "{path:?}");
                continue;
            }
            let entry = entry.unwrap_or_else(|| panic!("missing {path:?}: {status:?}"));
            assert_eq!(
                format!("{}{}", entry.index_status, entry.worktree_status),
                xy,
                "{path:?}"
            );
            let kind = if xy.ends_with('.') {
                StatusKind::Tracked
            } else {
                StatusKind::Unmerged
            };
            assert_eq!(entry.kind, kind, "{path:?}");
        }
    }

    async fn assert_cached(&self) {
        let before = self.service.metrics().git_commands;
        let status = self.service.status(self.root.join("src")).await.unwrap();
        assert_eq!(*status, self.snapshot.status, "cached {:?}", self.root);
        assert_eq!(self.service.metrics().git_commands, before);
    }

    async fn refresh(&mut self, git: &mut Git, neighbor: &Self, codes: [&str; 4]) {
        // External Git writes don't notify the service. The old root snapshot
        // must survive until invalidation, including through a subdirectory.
        self.assert_cached().await;
        self.service
            .invalidate(self.root.join("src"))
            .await
            .unwrap();
        self.snapshot = git.snapshot(self.root).await;
        self.check(codes).await;

        // A reload returning the same value would hide over-broad eviction.
        // Also check the neighbor's actual index, including its stage OIDs.
        neighbor.assert_cached().await;
        assert_eq!(
            git.snapshot(neighbor.root).await,
            neighbor.snapshot,
            "neighbor {:?}",
            neighbor.root
        );
    }
}

async fn exercise_pair(service: &GitService, git: &mut Git, common: &Path, pair: &[PathBuf; 2]) {
    let mut left = View::open(service, git, &pair[0], common).await;
    let mut right = View::open(service, git, &pair[1], common).await;
    assert_ne!(left.merge_head, right.merge_head);
    assert_ne!(left.snapshot.status.branch, right.snapshot.status.branch);
    assert_eq!(left.snapshot.status.head, right.snapshot.status.head);
    let original = right.snapshot.status.clone();

    git.conflict(left.root).await;
    left.refresh(git, &right, CONFLICTS).await;
    git.conflict(right.root).await;
    right.refresh(git, &left, CONFLICTS).await;

    // Removing markers alone does not resolve an unmerged index entry.
    fs::write(left.root.join(UU), "resolved edits\n").unwrap();
    left.refresh(git, &right, CONFLICTS).await;
    git.run(left.root, &["add", "--", UU]).await;
    left.refresh(git, &right, ["M.", "AA", "DU", "UD"]).await;

    git.run(right.root, &["rm", "--", UD]).await;
    right.refresh(git, &left, ["UU", "AA", "DU", "D."]).await;
    fs::write(left.root.join(AA), "resolved additions\n").unwrap();
    git.run(left.root, &["add", "--", AA]).await;
    left.refresh(git, &right, ["M.", "M.", "DU", "UD"]).await;

    git.run(right.root, &["merge", "--abort"]).await;
    right.refresh(git, &left, CLEAN).await;
    assert_eq!(right.snapshot.status, original);

    // Keep the incoming file where we deleted, accept the deletion where we
    // edited. The last unmerged stage disappears *before* the merge commit.
    git.run(left.root, &["add", "--", DU]).await;
    left.refresh(git, &right, ["M.", "M.", "A.", "UD"]).await;
    git.run(left.root, &["rm", "--", UD]).await;
    left.refresh(git, &right, ["M.", "M.", "A.", "D."]).await;
    git.run(left.root, &["commit", "-m", "resolve merge"]).await;
    left.refresh(git, &right, CLEAN).await;
    assert_ne!(left.snapshot.status.head, original.head);
}

async fn matrix(count: usize) {
    let start = Instant::now();
    let home = tempfile::tempdir().unwrap();
    let main = home.path().join("main");
    let mut git = Git::default();
    seed(&mut git, &main).await;
    let common = main.join(".git").canonicalize().unwrap();
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        command_timeout: LIMIT,
        ..Default::default()
    })
    .unwrap();

    // Keep the entire registry live, but serialize all writes and reads.
    let mut roots = Vec::new();
    for i in 0..count {
        let branch = format!("topic-{i}");
        let root = home.path().join(format!("tree {i}"));
        git.run(
            &main,
            &[
                "worktree",
                "add",
                "-b",
                &branch,
                root.to_str().unwrap(),
                "main",
            ],
        )
        .await;
        roots.push(root);
    }
    let (pairs, remainder) = roots.as_chunks::<2>();
    assert!(remainder.is_empty(), "every linked tree must have a peer");
    for pair in pairs {
        exercise_pair(&service, &mut git, &common, pair).await;
    }
    let metrics = service.metrics();
    assert_eq!(metrics.active_commands, 0);
    assert_eq!(metrics.peak_commands, 1);
    drop(service);
    home.close().unwrap();
    println!(
        "linked={count} elapsed={:?} native_commands={} {metrics:?}",
        start.elapsed(),
        git.commands
    );
}

#[tokio::test]
async fn unmerged_views_small() {
    matrix(2).await;
}

#[tokio::test]
#[ignore = "manual RP-8F matrix: 100 real linked worktrees in serial pairs"]
async fn unmerged_views_hundred() {
    matrix(100).await;
}
