//! Independent native Git observations for the fixture's tracked, non-renamed files.
use super::{ATTRS, BINARY, PLAIN, SHARED, Views, common::git_at};
use paseo_git::{DiffEntry, DiffSummary, Status, StatusEntry, StatusKind};
use std::{fs, io::ErrorKind, path::Path};

fn git(root: &Path, args: &[&str]) -> String {
    // Both roots are immediate children of the temporary HOME.
    let args = std::iter::once("--no-optional-locks").chain(args.iter().copied());
    String::from_utf8(git_at(root, root.parent().unwrap(), args).stdout).unwrap()
}

pub(super) fn contents(root: &Path) -> (String, [Option<Vec<u8>>; 4]) {
    let index = git(root, &["ls-files", "--stage", "-z"]);
    // Keep checking absent paths even after a deletion removes their index entries.
    let files = [ATTRS, PLAIN, SHARED, BINARY].map(|path| match fs::read(root.join(path)) {
        Ok(bytes) => Some(bytes),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => panic!("cannot snapshot {path:?} in {root:?}: {e}"),
    });
    (index, files)
}

pub(super) fn assert_drivers(root: &Path, working: &str, cached: &str) {
    for (args, expected) in [
        (&["check-attr", "-z", "diff", "--", SHARED][..], working),
        (
            &["check-attr", "--cached", "-z", "diff", "--", SHARED][..],
            cached,
        ),
    ] {
        assert_eq!(
            git(root, args),
            format!("{SHARED}\0diff\0{expected}\0"),
            "{args:?}"
        );
    }
}

fn status(root: &Path) -> Status {
    let raw = git(root, &["status", "--porcelain=v1", "-b", "-z", "-uall"]);
    let mut rows = raw.split_terminator('\0');
    let branch = rows.next().unwrap().strip_prefix("## ").unwrap();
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
        head: Some(git(root, &["rev-parse", "HEAD"]).trim_end().into()),
        branch: Some(branch.into()),
        entries,
        ..Status::default()
    }
}

fn numstat(root: &Path, target: &[&str]) -> DiffSummary {
    let mut args = vec!["diff", "--no-ext-diff", "--no-textconv", "--numstat", "-z"];
    args.extend_from_slice(target);
    args.push("--");
    let mut summary = DiffSummary::default();
    for row in git(root, &args).split_terminator('\0') {
        let (added, rest) = row.split_once('\t').unwrap();
        let (deleted, path) = rest.split_once('\t').unwrap();
        let (additions, deletions) = match (added, deleted) {
            ("-", "-") => {
                summary.binary_files += 1;
                (None, None)
            }
            (a, d) => {
                let a = a.parse::<u64>().unwrap();
                let d = d.parse::<u64>().unwrap();
                summary.additions += a;
                summary.deletions += d;
                (Some(a), Some(d))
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

pub(super) fn views(root: &Path) -> Views {
    Views {
        status: status(root).into(),
        index: numstat(root, &["--cached"]).into(),
        working: numstat(root, &[]).into(),
        head: numstat(root, &["HEAD"]).into(),
    }
}
