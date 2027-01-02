//! Independent Git projections for this fixture's tracked, non-renamed paths.
use super::git;
use paseo_git::{DiffEntry, DiffSummary, DiffTarget, Status, StatusEntry, StatusKind};
use std::path::Path;

pub(super) fn status(root: &Path) -> Status {
    let output = git(
        root,
        &["status", "--porcelain=v2", "--branch", "-z", "-uall"],
    );
    let mut status = Status::default();
    for record in output.split_terminator('\0') {
        if let Some(oid) = record.strip_prefix("# branch.oid ") {
            status.head = Some(oid.into());
        } else if let Some(branch) = record.strip_prefix("# branch.head ") {
            status.branch = Some(branch.into());
        } else {
            // Keep the entire path, including any tabs, spaces and newlines.
            let fields: Vec<_> = record.splitn(9, ' ').collect();
            let ["1", xy, sub, _, _, _, _, _, path] = fields.as_slice() else {
                panic!("unexpected status record in {root:?}: {record:?}");
            };
            let [index, worktree] = xy.as_bytes() else {
                panic!("invalid status code: {xy:?}");
            };
            status.entries.push(StatusEntry {
                path: (*path).into(),
                original_path: None,
                index_status: char::from(*index),
                worktree_status: char::from(*worktree),
                kind: StatusKind::Tracked,
                submodule: (*sub).into(),
            });
        }
    }
    assert!(status.head.is_some() && status.branch.is_some());
    status
}

pub(super) fn diff(root: &Path, target: DiffTarget) -> DiffSummary {
    let output = match target {
        DiffTarget::WorkingTree => git(root, &["diff", "--numstat", "-z", "--"]),
        DiffTarget::Index => git(root, &["diff", "--numstat", "-z", "--cached", "--"]),
        DiffTarget::Head => git(root, &["diff", "--numstat", "-z", "HEAD", "--"]),
    };
    let mut summary = DiffSummary::default();
    for record in output.split_terminator('\0') {
        let (added, rest) = record.split_once('\t').unwrap();
        let (deleted, path) = rest.split_once('\t').unwrap();
        assert!(!path.is_empty(), "unexpected rename in {root:?}");
        // Retain every record, including mode-only 0/0 and repeated paths.
        let (additions, deletions) = match (added, deleted) {
            ("-", "-") => {
                summary.binary_files += 1;
                (None, None)
            }
            _ => {
                let additions = added.parse::<u64>().unwrap();
                let deletions = deleted.parse::<u64>().unwrap();
                summary.additions += additions;
                summary.deletions += deletions;
                (Some(additions), Some(deletions))
            }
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
