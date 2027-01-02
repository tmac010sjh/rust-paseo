//! Read native Git output independently for this fixture of tracked, non-renamed paths.
use super::{BOTH, Views, common::git_at};
use paseo_git::{DiffEntry, DiffSummary, Status, StatusEntry, StatusKind};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug)]
pub(super) enum Mode {
    Full,
    Split,
}

fn git(root: &Path, args: &[&str]) -> String {
    // The main and linked roots are siblings under common::Repo's isolated HOME.
    let output = git_at(
        root,
        root.parent().unwrap(),
        std::iter::once("--no-optional-locks").chain(args.iter().copied()),
    );
    String::from_utf8(output.stdout).unwrap()
}

pub(super) fn git_dir(root: &Path) -> PathBuf {
    let output = git(root, &["rev-parse", "--absolute-git-dir"]);
    fs::canonicalize(output.trim_end_matches('\n')).unwrap()
}

pub(super) fn assert_mode(root: &Path, mode: Mode) {
    let output = git(root, &["rev-parse", "--shared-index-path"]);
    // Git can retain an unused sharedindex.* after --no-split-index.
    let reference = output.trim_end_matches('\n');
    match mode {
        Mode::Full => assert!(reference.is_empty(), "{root:?}: still using {reference:?}"),
        Mode::Split => {
            assert!(!reference.is_empty(), "{root:?}: expected a split index");
            let path = root.join(reference);
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(name.starts_with("sharedindex."), "{path:?}");
            assert_eq!(
                path.parent().unwrap().canonicalize().unwrap(),
                git_dir(root)
            );
            let meta = path.symlink_metadata().unwrap();
            assert!(
                meta.is_file() && meta.len() > 0,
                "missing or empty {path:?}"
            );
        }
    }
}

pub(super) fn index_entries(root: &Path, mode: Mode) -> String {
    assert_mode(root, mode);
    // Ignore stat refreshes, but retain modes, object IDs, stages and flag tags.
    let entries = git(root, &["ls-files", "--stage", "-v", "-z"]);
    assert!(
        entries
            .split_terminator('\0')
            .any(|row| row.starts_with("h ") && row.ends_with("\ttracked.txt")),
        "lost assume-unchanged flag: {entries:?}"
    );
    entries
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot {
    pub entries: String,
    pub contents: Vec<u8>,
    pub views: Views,
}

pub(super) fn snapshot(root: &Path, mode: Mode) -> Snapshot {
    Snapshot {
        entries: index_entries(root, mode),
        contents: fs::read(root.join(BOTH)).unwrap(),
        views: Views {
            status: status(root).into(),
            index: diff(root, &["--cached"]).into(),
            working: diff(root, &[]).into(),
            head: diff(root, &["HEAD"]).into(),
        },
    }
}

fn status(root: &Path) -> Status {
    let output = git(root, &["status", "--porcelain=v1", "-b", "-z", "-uall"]);
    let mut rows = output.split_terminator('\0');
    let branch = rows.next().unwrap().strip_prefix("## ").unwrap();
    let head = git(root, &["rev-parse", "HEAD"]);
    // Porcelain v1 uses a space for the unchanged side of XY.
    let code = |c: u8| if c == b' ' { '.' } else { char::from(c) };
    let entries = rows
        .map(|row| {
            let (xy, path) = row.split_at(2);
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
        head: Some(head.trim_end().into()),
        entries,
        ..Status::default()
    }
}

fn diff(root: &Path, target: &[&str]) -> DiffSummary {
    let mut args = vec!["diff", "--numstat", "-z"];
    args.extend_from_slice(target);
    args.push("--");
    let mut expected = DiffSummary::default();
    for row in git(root, &args).split_terminator('\0') {
        let (added, rest) = row.split_once('\t').unwrap();
        let (removed, path) = rest.split_once('\t').unwrap();
        let (additions, deletions) = if (added, removed) == ("-", "-") {
            expected.binary_files += 1;
            (None, None)
        } else {
            let added = added.parse::<u64>().unwrap();
            let removed = removed.parse::<u64>().unwrap();
            expected.additions += added;
            expected.deletions += removed;
            (Some(added), Some(removed))
        };
        expected.files.push(DiffEntry {
            path: path.into(),
            original_path: None,
            additions,
            deletions,
        });
    }
    expected
}
