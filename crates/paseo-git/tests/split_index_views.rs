//! RP-17L: read both the shared index and the changes layered over it.
mod common;
#[path = "split_index_views/oracle.rs"]
mod oracle;

use common::{Repo, git_at, git_at_unchecked};
use oracle::{
    Mode::{self, Full, Split},
    Snapshot,
};
use paseo_git::{DiffSummary, DiffTarget, GitService, GitServiceOptions, Status};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const BOTH: &str = "两次 编辑.txt";
const ADDED: &str = "新增 数据.bin";
const EDITED: &str = "仅工作区 编辑.txt";
const STAGED_DELETE: &str = "暂存 删除.txt";
const LOCAL_DELETE: &str = "工作区 删除.txt";

fn seeded_repo() -> Repo {
    let repo = Repo::new();
    repo.write(BOTH, "keep\nbase\n");
    repo.write(EDITED, "original\n");
    repo.write(STAGED_DELETE, "remove from index\n");
    repo.write(LOCAL_DELETE, "remove from disk\nsecond line\n");
    repo.git(["add", "--", BOTH, EDITED, STAGED_DELETE, LOCAL_DELETE]);
    repo.git(["commit", "-m", "seed shared entries"]);
    repo
}

#[derive(Debug, PartialEq, Eq)]
struct Views {
    status: Arc<Status>,
    index: Arc<DiffSummary>,
    working: Arc<DiffSummary>,
    head: Arc<DiffSummary>,
}

async fn read_views(service: &GitService, root: &Path) -> paseo_git::Result<Views> {
    // Drain every request, even on error, before the owner can release index.lock.
    let (status, index, working, head) = tokio::join!(
        service.status(root),
        service.diff_summary(root, DiffTarget::Index),
        service.diff_summary(root, DiffTarget::WorkingTree),
        service.diff_summary(root, DiffTarget::Head),
    );
    Ok(Views {
        status: status?,
        index: index?,
        working: working?,
        head: head?,
    })
}

async fn check_views(repo: &Repo, service: &GitService, step: &str) -> Arc<Status> {
    let before = oracle::snapshot(&repo.path, Split);
    let actual = read_views(service, &repo.path).await.unwrap();
    assert_eq!(actual, before.views, "{step}");
    assert_eq!(
        oracle::index_entries(&repo.path, Split),
        before.entries,
        "{step}: index changed"
    );
    actual.status
}

#[tokio::test]
async fn split_index_views_match_git_before_and_after_restage() {
    let repo = seeded_repo();
    // Keep Git from folding this small fixture's edits into a new shared base.
    repo.git(["config", "splitIndex.maxPercentChange", "100"]);
    repo.git(["update-index", "--split-index"]);
    oracle::assert_mode(&repo.path, Split);
    repo.git(["update-index", "--assume-unchanged", "--", "tracked.txt"]);
    repo.write(BOTH, "keep\nstaged\nintermediate\n");
    repo.write(ADDED, b"new\0binary\n");
    repo.git(["add", "--", BOTH, ADDED]);
    repo.git(["rm", "--", STAGED_DELETE]);
    repo.write(BOTH, "keep\nfinal edit\n");
    repo.write(EDITED, "original\nextra line\n");
    fs::remove_file(repo.path.join(LOCAL_DELETE)).unwrap();

    let service = GitService::default();
    let mixed = check_views(&repo, &service, "mixed changes").await;
    for (path, x, y) in [
        (BOTH, 'M', 'M'),
        (ADDED, 'A', '.'),
        (EDITED, '.', 'M'),
        (STAGED_DELETE, 'D', '.'),
        (LOCAL_DELETE, '.', 'D'),
    ] {
        assert!(
            mixed.entries.iter().any(|entry| {
                entry.path == Path::new(path)
                    && (entry.index_status, entry.worktree_status) == (x, y)
            }),
            "missing {x}{y} for {path:?}"
        );
    }

    repo.git(["add", "-u", "--"]);
    service.invalidate(&repo.path).await.unwrap();
    let staged = check_views(&repo, &service, "all staged").await;
    assert_eq!(staged.entries.len(), mixed.entries.len());
    assert!(
        staged
            .entries
            .iter()
            .all(|entry| entry.worktree_status == '.')
    );
}

struct Linked {
    root: PathBuf,
    dir: PathBuf,
    baseline: Snapshot,
}

impl Linked {
    fn new(repo: &Repo, branch: &str, staged: &str, edited: &str) -> Self {
        let root = repo.destination(branch);
        repo.git([
            "worktree",
            "add",
            "-b",
            branch,
            root.to_str().unwrap(),
            "HEAD",
        ]);
        let dir = oracle::git_dir(&root);
        let private = repo.path.join(".git/worktrees").canonicalize().unwrap();
        assert_eq!(dir.parent(), Some(private.as_path()));

        fs::write(root.join(BOTH), staged).unwrap();
        git_at(&root, repo.temp.path(), ["add", "--", BOTH]);
        fs::write(root.join(BOTH), edited).unwrap();
        git_at(
            &root,
            repo.temp.path(),
            ["update-index", "--assume-unchanged", "--", "tracked.txt"],
        );
        let baseline = oracle::snapshot(&root, Full);
        git_at(&root, repo.temp.path(), ["update-index", "--split-index"]);
        assert_eq!(oracle::index_entries(&root, Split), baseline.entries);
        Self {
            root,
            dir,
            baseline,
        }
    }

    fn update(&self, args: &[&str]) {
        git_at(&self.root, self.root.parent().unwrap(), args);
        assert!(!self.dir.join("index.lock").try_exists().unwrap());
    }

    fn reject(&self, args: &[&str], reason: &str) {
        let output = git_at_unchecked(&self.root, self.root.parent().unwrap(), args);
        let error = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(128), "git {args:?}: {error}");
        assert!(error.contains(reason), "git {args:?}: {error}");
    }
}

async fn check_pair(service: &GitService, left: &Linked, mode: Mode, right: &Linked) -> Views {
    for (tree, expected) in [(left, mode), (right, Split)] {
        assert_eq!(
            oracle::snapshot(&tree.root, expected),
            tree.baseline,
            "before read: {:?}",
            tree.root
        );
    }
    service.invalidate(&left.root).await.unwrap();
    let (fresh, sibling) = tokio::join!(
        read_views(service, &left.root),
        read_views(service, &right.root),
    );
    assert_eq!(service.metrics().active_commands, 0);
    let sibling = sibling.unwrap();
    assert_eq!(fresh.unwrap(), left.baseline.views, "left {mode:?}");
    assert_eq!(sibling, right.baseline.views, "right split index");
    for (tree, expected) in [(left, mode), (right, Split)] {
        assert_eq!(
            oracle::index_entries(&tree.root, expected),
            tree.baseline.entries
        );
        assert_eq!(
            fs::read(tree.root.join(BOTH)).unwrap(),
            tree.baseline.contents
        );
    }
    sibling
}

#[tokio::test]
async fn linked_split_conversions_preserve_views_and_roll_back_failed_updates() {
    let repo = seeded_repo();
    let mut left = Linked::new(&repo, "left", "left staged\n", "left edited\nsecond\n");
    let right = Linked::new(
        &repo,
        "right",
        "right staged\ntwo\nthree\n",
        "right edited\n",
    );
    assert_ne!(left.dir, right.dir);
    assert_ne!(left.baseline.views.index, right.baseline.views.index);
    assert_ne!(left.baseline.views.working, right.baseline.views.working);
    assert_ne!(left.baseline.views.head, right.baseline.views.head);
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        ..Default::default()
    })
    .unwrap();

    // Exclusive creation, cleanup on unwind, no removal of another owner's lock.
    let mut lock = tempfile::Builder::new()
        .prefix("index.lock")
        .rand_bytes(0)
        .tempfile_in(&left.dir)
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            lock.as_file().metadata().unwrap().permissions().mode() & 0o077,
            0
        );
    }
    lock.write_all(b"held").unwrap();
    let disable = ["update-index", "--no-split-index"];
    left.reject(&disable, "index.lock");
    let cached = check_pair(&service, &left, Split, &right).await;
    assert_eq!(fs::read(lock.path()).unwrap(), b"held");
    lock.close().unwrap();
    left.update(&disable);
    check_pair(&service, &left, Full, &right).await;
    left.update(&["update-index", "--split-index"]);
    check_pair(&service, &left, Split, &right).await;

    // A later bad path must abort both the earlier staging and the format change.
    left.reject(
        &[
            "update-index",
            "--no-split-index",
            "--",
            BOTH,
            "missing.txt",
        ],
        "missing.txt",
    );
    assert!(!left.dir.join("index.lock").try_exists().unwrap());
    check_pair(&service, &left, Split, &right).await;
    left.update(&["update-index", "--no-split-index", "--", BOTH]);
    let restaged = oracle::snapshot(&left.root, Full);
    assert_ne!(restaged.entries, left.baseline.entries);
    assert_eq!(restaged.contents, left.baseline.contents);
    assert!(restaged.views.working.files.is_empty());
    assert_eq!(restaged.views.index, left.baseline.views.head);
    left.baseline = restaged;
    let sibling = check_pair(&service, &left, Full, &right).await;
    assert!(Arc::ptr_eq(&cached.status, &sibling.status));
    assert!(Arc::ptr_eq(&cached.index, &sibling.index));
    assert!(Arc::ptr_eq(&cached.working, &sibling.working));
    assert!(Arc::ptr_eq(&cached.head, &sibling.head));
}
