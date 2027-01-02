//! Independent Git observations for tracked files without renames or submodules.
use super::{Fixture, common::git_at};
use paseo_git::{DiffEntry, DiffSummary, DiffTarget, GitService, Status, StatusEntry, StatusKind};
use std::{fs, path::Path, sync::Arc};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Views {
    status: Arc<Status>,
    pub staged: Arc<DiffSummary>,
    pub unstaged: Arc<DiffSummary>,
    pub head: Arc<DiffSummary>,
}

impl Views {
    async fn read(service: &GitService, root: &Path) -> paseo_git::Result<Self> {
        // Drain every read even when one fails. A dropped caller can leave its
        // shared Git worker running past the lifetime of an index lock.
        let (status, staged, unstaged, head) = tokio::join!(
            service.status(root),
            service.diff_summary(root, DiffTarget::Index),
            service.diff_summary(root, DiffTarget::WorkingTree),
            service.diff_summary(root, DiffTarget::Head),
        );
        Ok(Self {
            status: status?,
            staged: staged?,
            unstaged: unstaged?,
            head: head?,
        })
    }

    pub fn assert_cached(&self, previous: &Self) {
        assert!(Arc::ptr_eq(&self.status, &previous.status));
        assert!(Arc::ptr_eq(&self.staged, &previous.staged));
        assert!(Arc::ptr_eq(&self.unstaged, &previous.unstaged));
        assert!(Arc::ptr_eq(&self.head, &previous.head));
    }

    pub fn assert_clean(&self) {
        assert!(
            !self.status.is_dirty(),
            "unexpected status: {:?}",
            self.status.entries
        );
        self.assert_empty_diffs();
    }

    pub fn assert_empty_diffs(&self) {
        for diff in [&self.staged, &self.unstaged, &self.head] {
            assert_eq!(diff.as_ref(), &DiffSummary::default());
        }
    }

    pub fn assert_xy(&self, path: &str, expected: &str) {
        let xy = self
            .status
            .entries
            .iter()
            .find(|e| e.path == Path::new(path))
            .map(|e| format!("{}{}", e.index_status, e.worktree_status));
        assert_eq!(xy.as_deref(), Some(expected), "{path:?}");
    }
}

fn status(raw: &str, revision: &str) -> Status {
    let mut records = raw.split_terminator('\0');
    let branch = records.next().unwrap().strip_prefix("## ").unwrap();
    let entries = records
        .map(|record| {
            // Porcelain v1 represents unchanged sides with a space instead of a dot.
            let (xy, path) = record.split_at(2);
            let code = |c| if c == b' ' { '.' } else { char::from(c) };
            StatusEntry {
                path: path.strip_prefix(' ').unwrap().into(),
                original_path: None,
                index_status: code(xy.as_bytes()[0]),
                worktree_status: code(xy.as_bytes()[1]),
                kind: StatusKind::Tracked,
                submodule: "N...".into(),
            }
        })
        .collect();
    Status {
        branch: Some(branch.into()),
        head: Some(revision.trim_end().into()),
        entries,
        ..Status::default()
    }
}

fn numstat(raw: &str) -> DiffSummary {
    let mut summary = DiffSummary::default();
    for record in raw.split_terminator('\0') {
        let (added, rest) = record.split_once('\t').unwrap();
        let (deleted, path) = rest.split_once('\t').unwrap();
        let (additions, deletions) = if (added, deleted) == ("-", "-") {
            summary.binary_files += 1;
            (None, None)
        } else {
            let (a, d) = (
                added.parse::<u64>().unwrap(),
                deleted.parse::<u64>().unwrap(),
            );
            summary.additions += a;
            summary.deletions += d;
            (Some(a), Some(d))
        };
        summary.files.push(DiffEntry {
            path: path.into(),
            original_path: None,
            additions,
            deletions,
        });
    }
    summary
}

// Both the seed and linked roots are direct children of the temporary HOME.
fn native(root: &Path, args: &[&str]) -> String {
    let args = std::iter::once("--no-optional-locks").chain(args.iter().copied());
    String::from_utf8(git_at(root, root.parent().unwrap(), args).stdout).unwrap()
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot {
    pub views: Views,
    index: String,
    files: Vec<(String, Vec<u8>)>,
}

struct Oracle<'a> {
    root: &'a Path,
    index: String,
    status: Status,
    staged: DiffSummary,
    unstaged: DiffSummary,
    head: DiffSummary,
}

impl<'a> Oracle<'a> {
    fn new(root: &'a Path) -> Self {
        let git = |args: &[&str]| native(root, args);
        let revision = git(&["rev-parse", "HEAD"]);
        let raw = git(&["status", "--porcelain=v1", "-b", "-z", "-uall"]);
        Self {
            root,
            index: git(&["ls-files", "--stage", "-z"]),
            status: status(&raw, &revision),
            staged: numstat(&git(&["diff", "--cached", "--numstat", "-z", "--"])),
            unstaged: numstat(&git(&["diff", "--numstat", "-z", "--"])),
            head: numstat(&git(&["diff", "--numstat", "-z", "HEAD", "--"])),
        }
    }

    // Freeze the tracked paths, including .gitattributes, across both samples.
    fn files(&self) -> Vec<(String, Vec<u8>)> {
        self.index
            .split_terminator('\0')
            .map(|entry| {
                let (_, path) = entry.split_once('\t').unwrap();
                (path.into(), fs::read(self.root.join(path)).unwrap())
            })
            .collect()
    }

    fn verify(self, views: Views, files: Vec<(String, Vec<u8>)>, step: &str) -> Snapshot {
        let root = self.root;
        let git = |args: &[&str]| native(root, args);
        assert_eq!(
            git(&["ls-files", "--stage", "-z"]),
            self.index,
            "{step}: index in {root:?}"
        );
        let revision = git(&["rev-parse", "HEAD"]);
        assert_eq!(
            Some(revision.trim_end()),
            self.status.head.as_deref(),
            "{step}: HEAD in {root:?}"
        );
        assert_eq!(*views.status, self.status, "{step}: status in {root:?}");
        for (target, actual, expected) in [
            (DiffTarget::Index, &views.staged, self.staged),
            (DiffTarget::WorkingTree, &views.unstaged, self.unstaged),
            (DiffTarget::Head, &views.head, self.head),
        ] {
            assert_eq!(actual.as_ref(), &expected, "{step}: {target:?} in {root:?}");
        }
        Snapshot {
            views,
            files,
            index: self.index,
        }
    }
}

impl Fixture {
    pub(super) async fn check(&self, step: &str) -> Views {
        let root = &self.repo.path;
        self.service.invalidate(root).await.unwrap();
        let oracle = Oracle::new(root);
        let before = oracle.files();
        let views = Views::read(&self.service, root).await;
        assert_eq!(oracle.files(), before, "{step}: worktree bytes");
        oracle.verify(views.unwrap(), before, step).views
    }

    pub(super) async fn check_pair(
        &self,
        changed: &Path,
        sibling: &Path,
        step: &str,
    ) -> (Snapshot, Snapshot) {
        self.service.invalidate(changed).await.unwrap();
        let target = Oracle::new(changed);
        let neighbor = Oracle::new(sibling);
        let (before, other) = (target.files(), neighbor.files());
        let (fresh, peer) = tokio::join!(
            Views::read(&self.service, changed),
            Views::read(&self.service, sibling),
        );
        assert_eq!(self.service.metrics().active_commands, 0, "{step}");
        assert_eq!(target.files(), before, "{step}: bytes in {changed:?}");
        assert_eq!(neighbor.files(), other, "{step}: bytes in {sibling:?}");
        (
            target.verify(fresh.unwrap(), before, step),
            neighbor.verify(peer.unwrap(), other, step),
        )
    }
}
