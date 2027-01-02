//! Native Git observations for the two text files in this fixture.
use super::{NEW, TRACKED, common::git_at_unchecked};
use paseo_git::{DiffEntry, DiffSummary, DiffTarget, GitService, Status, StatusEntry, StatusKind};
use std::{fs, path::Path, process::Output};

fn run(root: &Path, args: &[&str]) -> Output {
    // The seed and both linked roots are siblings under common::Repo's HOME.
    git_at_unchecked(
        root,
        root.parent().unwrap(),
        std::iter::once("--no-optional-locks").chain(args.iter().copied()),
    )
}

pub(super) fn git(root: &Path, args: &[&str]) -> String {
    let output = run(root, args);
    assert!(
        output.status.success(),
        "git {args:?} in {root:?}: {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

pub(super) fn expect_fatal(root: &Path, args: &[&str], reason: &str) {
    let output = run(root, args);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.code() == Some(128) && stderr.contains(reason),
        "git {args:?} in {root:?}: expected exit 128 mentioning {reason:?}, got {}: {stderr}",
        output.status
    );
}

// Porcelain v1 uses spaces where the service's v2 XY uses dots.
fn status(root: &Path) -> Vec<StatusEntry> {
    git(root, &["status", "--porcelain=v1", "-z", "-uall"])
        .split_terminator('\0')
        .map(|record| {
            let (xy, path) = record.split_at(2);
            let code = |c: u8| if c == b' ' { '.' } else { char::from(c) };
            StatusEntry {
                path: path.strip_prefix(' ').unwrap().into(),
                original_path: None,
                index_status: code(xy.as_bytes()[0]),
                worktree_status: code(xy.as_bytes()[1]),
                kind: if xy == "??" {
                    StatusKind::Untracked
                } else {
                    StatusKind::Tracked
                },
                submodule: "N...".into(),
            }
        })
        .collect()
}

fn numstat(output: &str) -> DiffSummary {
    let mut summary = DiffSummary::default();
    for record in output.split_terminator('\0') {
        let (added, rest) = record.split_once('\t').unwrap();
        let (removed, path) = rest.split_once('\t').unwrap();
        let additions = added.parse::<u64>().unwrap();
        let deletions = removed.parse::<u64>().unwrap();
        summary.additions += additions;
        summary.deletions += deletions;
        summary.files.push(DiffEntry {
            path: path.into(),
            original_path: None,
            additions: Some(additions),
            deletions: Some(deletions),
        });
    }
    summary
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot {
    contents: [Vec<u8>; 2],
    index: String,
    status: Vec<StatusEntry>,
    pub staged: DiffSummary,
    pub unstaged: DiffSummary,
    pub head: DiffSummary,
}

impl Snapshot {
    pub fn native(root: &Path) -> Self {
        Self {
            contents: [NEW, TRACKED].map(|file| fs::read(root.join(file)).unwrap()),
            // Mode, object, stage and assume-unchanged tag survive a stat refresh.
            // XY and the cached diff distinguish intent from a staged empty blob.
            index: git(root, &["ls-files", "--stage", "-v", "-z"]),
            status: status(root),
            staged: numstat(&git(root, &["diff", "--cached", "--numstat", "-z", "--"])),
            unstaged: numstat(&git(root, &["diff", "--numstat", "-z", "--"])),
            head: numstat(&git(root, &["diff", "--numstat", "-z", "HEAD", "--"])),
        }
    }

    pub fn xy(&self, path: &str) -> Option<(char, char)> {
        self.status
            .iter()
            .find(|entry| entry.path == Path::new(path))
            .map(|entry| (entry.index_status, entry.worktree_status))
    }

    pub fn tracked_tag(&self) -> char {
        self.index
            .split_terminator('\0')
            .find(|row| row.split_once('\t').unwrap().1 == TRACKED)
            .unwrap()
            .chars()
            .next()
            .unwrap()
    }

    pub async fn check(&self, service: &GitService, root: &Path, actual: &Status, step: &str) {
        // Each linked root is named after its branch, even when both XYs match.
        assert_eq!(
            actual.branch.as_deref(),
            root.file_name().unwrap().to_str(),
            "{step}: branch"
        );
        assert_eq!(actual.entries, self.status, "{step}: status in {root:?}");
        for (target, expected) in [
            (DiffTarget::Index, &self.staged),
            (DiffTarget::WorkingTree, &self.unstaged),
            (DiffTarget::Head, &self.head),
        ] {
            let actual = service.diff_summary(root, target).await.unwrap();
            assert_eq!(actual.as_ref(), expected, "{step}: {target:?} in {root:?}");
        }
    }
}
