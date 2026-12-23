use crate::common::{Repo, git_at, git_at_unchecked};
use paseo_git::{DiffSummary, DiffTarget, GitError, GitService, Repository, Status};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

struct Snapshot {
    path: PathBuf,
    status: Arc<Status>,
    branch: Option<String>,
    probe: Arc<Repository>,
    diff: Arc<DiffSummary>,
}

impl Snapshot {
    fn check(&self, repo: &Repo) {
        let path = &self.path;
        let native =
            |args: &[&str]| String::from_utf8(git_at(path, repo.temp.path(), args).stdout).unwrap();
        assert!(self.probe.is_linked_worktree);
        assert_eq!(self.probe.root, *path);
        assert_eq!(self.probe.common_dir, repo.path.join(".git"));
        assert_eq!(
            native(&["rev-parse", "--absolute-git-dir", "HEAD"]),
            format!(
                "{}\n{}\n",
                self.probe.git_dir.display(),
                self.status.head.as_ref().unwrap()
            ),
            "{path:?}"
        );
        let branch = native(&["branch", "--show-current"]);
        assert_eq!(self.branch.as_deref(), Some(branch.trim_end()), "{path:?}");
        assert_eq!(self.status.branch, self.branch, "{path:?}");
        assert!(!self.status.detached);

        // This fixture always has exactly one AM file. Use porcelain v1 as an
        // independent oracle for the service's porcelain v2 status parser.
        assert_eq!(self.status.entries.len(), 1, "{path:?}");
        let change = &self.status.entries[0];
        assert_eq!(
            native(&["status", "--porcelain=v1", "-z"]),
            format!(
                "{}{} {}\0",
                change.index_status,
                change.worktree_status,
                change.path.display()
            ),
            "{path:?}"
        );
        assert_eq!(self.diff.files.len(), 1, "{path:?}");
        let file = &self.diff.files[0];
        assert_eq!(file.path, change.path, "{path:?}");
        assert_eq!(
            file.path,
            PathBuf::from(format!("{}.txt", branch.trim_end())),
            "{path:?}"
        );
        assert_eq!(file.additions, Some(self.diff.additions));
        assert_eq!(file.deletions, Some(self.diff.deletions));
        assert_eq!(
            native(&["diff", "--numstat", "-z", "HEAD", "--"]),
            format!(
                "{}\t{}\t{}\0",
                self.diff.additions,
                self.diff.deletions,
                file.path.display()
            ),
            "{path:?}"
        );
    }
}

async fn registry(repo: &Repo, service: &GitService, linked: usize) {
    let trees = service.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(trees.len(), linked + 1);
    // The main path contains an embedded newline. Keep NUL record boundaries.
    let native = repo.git(["worktree", "list", "--porcelain", "-z"]);
    let text = String::from_utf8(native.stdout).unwrap();
    let mut records = text.split_terminator("\0\0");
    for tree in trees.iter() {
        let record = format!(
            "worktree {}\0HEAD {}\0branch {}",
            tree.path.display(),
            tree.head.as_ref().unwrap(),
            tree.branch.as_ref().unwrap()
        );
        assert_eq!(records.next(), Some(record.as_str()));
    }
    assert_eq!(records.next(), None);
}

fn p99(mut times: Vec<Duration>) -> Duration {
    times.sort_unstable();
    times[(times.len() * 99).div_ceil(100) - 1]
}

pub async fn checkpoint(phase: &str, repo: &Repo, service: &GitService, paths: &[PathBuf]) {
    registry(repo, service, paths.len()).await;
    let barrier = Arc::new(Barrier::new(paths.len()));
    let mut readers = JoinSet::new();
    for path in paths {
        let path = path.clone();
        let service = service.clone();
        let barrier = barrier.clone();
        readers.spawn(async move {
            barrier.wait().await;
            let start = Instant::now();
            let status = service.status(&path).await.unwrap();
            let first = start.elapsed();
            let start = Instant::now();
            let again = service.status(&path).await.unwrap();
            let repeat = start.elapsed();
            assert_eq!(status, again, "{path:?}");
            let snapshot = Snapshot {
                probe: service.probe(&path).await.unwrap(),
                branch: service.current_branch(&path).await.unwrap(),
                diff: service.diff_summary(&path, DiffTarget::Head).await.unwrap(),
                path,
                status,
            };
            (snapshot, first, repeat)
        });
    }
    // Join the entire read wave before starting the blocking CLI comparisons.
    let mut snapshots = Vec::new();
    let mut first = Vec::new();
    let mut repeat = Vec::new();
    while let Some(result) = readers.join_next().await {
        let (snapshot, a, b) = result.unwrap();
        snapshots.push(snapshot);
        first.push(a);
        repeat.push(b);
    }
    for snapshot in snapshots {
        snapshot.check(repo);
    }
    println!(
        "{phase} n={} status P99: first={:?} repeat={:?}",
        paths.len(),
        p99(first),
        p99(repeat)
    );
}

pub async fn absent(repo: &Repo, service: &GitService, path: &Path) {
    assert!(!path.try_exists().unwrap());
    let native = git_at_unchecked(
        &repo.path,
        repo.temp.path(),
        ["-C", path.to_str().unwrap(), "rev-parse", "HEAD"],
    );
    assert!(!native.status.success(), "{path:?}");
    for error in [
        service.status(path).await.unwrap_err(),
        service.probe(path).await.unwrap_err(),
        service.current_branch(path).await.unwrap_err(),
        service
            .diff_summary(path, DiffTarget::Head)
            .await
            .unwrap_err(),
    ] {
        assert!(
            matches!(error, GitError::Io { .. } | GitError::NotWorkingTree(_)),
            "{path:?}: {error}"
        );
    }
}
