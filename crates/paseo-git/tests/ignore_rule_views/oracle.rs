//! Native Git projections for this fixture's UTF-8 text paths without renames.
use super::common::git_at;
use paseo_git::{DiffEntry, DiffSummary, DiffTarget, Status, StatusEntry, StatusKind};
use std::path::Path;

fn native(root: &Path, args: &[&str]) -> String {
    let args = std::iter::once("--no-optional-locks").chain(args.iter().copied());
    // Both linked trees are direct children of the isolated HOME.
    String::from_utf8(git_at(root, root.parent().unwrap(), args).stdout).unwrap()
}

pub(super) fn rule_after_rejection(root: &Path, ignored: &str) -> String {
    assert_eq!(native(root, &["ls-files", "-z", "--", ignored]), "");
    native(root, &["cat-file", "blob", ":.gitignore"])
}

pub(super) fn status(root: &Path) -> Status {
    let raw = native(root, &["status", "--porcelain=v1", "-b", "-z", "-uall"]);
    let mut records = raw.split_terminator('\0');
    let branch = records.next().unwrap().strip_prefix("## ").unwrap();
    let entries = records
        .map(|record| {
            let (xy, path) = record.split_at(2);
            let kind = match xy {
                "??" => StatusKind::Untracked,
                " M" | "M " | "MM" | " D" | "MD" => StatusKind::Tracked,
                _ => panic!("unexpected status in {root:?}: {record:?}"),
            };
            // v1 uses a space for an unchanged side, v2 uses a dot.
            let code = |c| if c == b' ' { '.' } else { char::from(c) };
            StatusEntry {
                path: path.strip_prefix(' ').unwrap().into(),
                original_path: None,
                index_status: code(xy.as_bytes()[0]),
                worktree_status: code(xy.as_bytes()[1]),
                kind,
                submodule: "N...".into(),
            }
        })
        .collect();
    Status {
        branch: Some(branch.into()),
        head: Some(native(root, &["rev-parse", "HEAD"]).trim_end().into()),
        entries,
        ..Status::default()
    }
}

pub(super) fn diff(root: &Path, target: DiffTarget) -> DiffSummary {
    let raw = match target {
        DiffTarget::WorkingTree => native(root, &["diff", "--numstat", "-z", "--"]),
        DiffTarget::Index => native(root, &["diff", "--cached", "--numstat", "-z", "--"]),
        DiffTarget::Head => native(root, &["diff", "--numstat", "-z", "HEAD", "--"]),
    };
    let mut summary = DiffSummary::default();
    for record in raw.split_terminator('\0') {
        let (added, rest) = record.split_once('\t').unwrap();
        let (deleted, path) = rest.split_once('\t').unwrap();
        let additions = added.parse::<u64>().unwrap();
        let deletions = deleted.parse::<u64>().unwrap();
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
