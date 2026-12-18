use std::path::PathBuf;

use crate::{
    Branch, DiffEntry, DiffSummary, GitError, Result, Status, StatusEntry, StatusKind, Worktree,
};

fn invalid(operation: &'static str, message: &str) -> GitError {
    GitError::Parse {
        operation,
        message: message.into(),
    }
}

fn text<'a>(operation: &'static str, bytes: &'a [u8]) -> Result<&'a str> {
    std::str::from_utf8(bytes).map_err(|_| invalid(operation, "non-UTF-8 metadata"))
}

fn records<'a>(operation: &'static str, bytes: &'a [u8]) -> Result<Vec<&'a [u8]>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.last() != Some(&0) {
        return Err(invalid(operation, "unterminated NUL record"));
    }
    Ok(bytes[..bytes.len() - 1].split(|b| *b == 0).collect())
}

pub(crate) fn path(operation: &'static str, bytes: &[u8]) -> Result<PathBuf> {
    if bytes.is_empty() || bytes.contains(&0) {
        return Err(invalid(operation, "empty path or embedded NUL"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        Ok(std::ffi::OsString::from_vec(bytes.to_vec()).into())
    }
    #[cfg(not(unix))]
    {
        Ok(PathBuf::from(text(operation, bytes)?))
    }
}

pub(crate) fn line_path(operation: &'static str, bytes: &[u8]) -> Result<PathBuf> {
    let bytes = bytes
        .strip_suffix(b"\n")
        .ok_or_else(|| invalid(operation, "missing final newline"))?;
    path(operation, bytes)
}

pub(crate) fn head_branch(bytes: &[u8]) -> Result<String> {
    let bytes = bytes
        .strip_suffix(b"\n")
        .ok_or_else(|| invalid("head branch", "missing final newline"))?;
    let branch = text("head branch", bytes)?;
    if branch.is_empty() || branch.contains('\n') || branch.contains('\0') {
        return Err(invalid("head branch", "invalid branch name"));
    }
    Ok(branch.into())
}

fn number(operation: &'static str, bytes: &[u8]) -> Result<u64> {
    let s = text(operation, bytes)?;
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid(operation, "invalid unsigned number"));
    }
    s.parse().map_err(|_| invalid(operation, "number overflow"))
}

pub(crate) fn branches(bytes: &[u8]) -> Result<Vec<Branch>> {
    let mut branches = Vec::new();
    if bytes.is_empty() {
        return Ok(branches);
    }
    if bytes.last() != Some(&b'\n') {
        return Err(invalid("branches", "unterminated branch record"));
    }
    for line in bytes[..bytes.len() - 1].split(|b| *b == b'\n') {
        let fields: Vec<_> = line.split(|b| *b == 0).collect();
        if fields.len() != 4 {
            return Err(invalid("branches", "expected four branch fields"));
        }
        let reference = text("branches", fields[0])?;
        let (name, remote) = if let Some(name) = reference.strip_prefix("refs/heads/") {
            (name, false)
        } else if let Some(name) = reference.strip_prefix("refs/remotes/") {
            (name, true)
        } else {
            return Err(invalid("branches", "unexpected ref namespace"));
        };
        let head = text("branches", fields[1])?;
        if name.is_empty() || head.is_empty() || !matches!(fields[2], b"*" | b" ") {
            return Err(invalid("branches", "invalid branch fields"));
        }
        branches.push(Branch {
            name: name.into(),
            reference: reference.into(),
            head: head.into(),
            is_remote: remote,
            is_current: fields[2] == b"*",
            upstream: (!fields[3].is_empty())
                .then(|| text("branches", fields[3]).map(String::from))
                .transpose()?,
        });
    }
    Ok(branches)
}

pub(crate) fn worktrees(bytes: &[u8]) -> Result<Vec<Worktree>> {
    let mut trees = Vec::new();
    let mut current: Option<Worktree> = None;
    for record in records("worktrees", bytes)? {
        if let Some(p) = record.strip_prefix(b"worktree ") {
            if current.is_some() {
                return Err(invalid("worktrees", "missing worktree separator"));
            }
            current = Some(Worktree {
                path: path("worktrees", p)?,
                head: None,
                branch: None,
                detached: false,
                bare: false,
                locked: None,
                prunable: None,
            });
        } else if record.is_empty() {
            let tree = current
                .take()
                .ok_or_else(|| invalid("worktrees", "unexpected separator"))?;
            if !tree.bare && (tree.head.is_none() || (tree.branch.is_none() && !tree.detached)) {
                return Err(invalid("worktrees", "incomplete worktree"));
            }
            trees.push(tree);
        } else {
            let tree = current
                .as_mut()
                .ok_or_else(|| invalid("worktrees", "missing worktree path"))?;
            if let Some(head) = record.strip_prefix(b"HEAD ") {
                tree.head = Some(text("worktrees", head)?.into());
            } else if let Some(branch) = record.strip_prefix(b"branch ") {
                tree.branch = Some(text("worktrees", branch)?.into());
            } else if record == b"detached" {
                tree.detached = true;
            } else if record == b"bare" {
                tree.bare = true;
            } else if record == b"locked" || record.starts_with(b"locked ") {
                tree.locked = Some(text("worktrees", record.get(7..).unwrap_or_default())?.into());
            } else if record == b"prunable" || record.starts_with(b"prunable ") {
                tree.prunable =
                    Some(text("worktrees", record.get(9..).unwrap_or_default())?.into());
            } else {
                return Err(invalid("worktrees", "unknown field"));
            }
        }
    }
    if current.is_some() || trees.is_empty() {
        return Err(invalid("worktrees", "incomplete or empty worktree list"));
    }
    Ok(trees)
}

pub(crate) fn status(bytes: &[u8]) -> Result<Status> {
    let records = records("status", bytes)?;
    let mut records = records.into_iter();
    let mut status = Status::default();
    let (mut saw_oid, mut saw_head) = (false, false);
    while let Some(record) = records.next() {
        if let Some(oid) = record.strip_prefix(b"# branch.oid ") {
            saw_oid = true;
            status.head = if oid == b"(initial)" {
                None
            } else {
                Some(text("status", oid)?.into())
            };
        } else if let Some(head) = record.strip_prefix(b"# branch.head ") {
            saw_head = true;
            status.detached = head == b"(detached)";
            if !status.detached {
                status.branch = Some(text("status", head)?.into());
            }
        } else if let Some(upstream) = record.strip_prefix(b"# branch.upstream ") {
            status.upstream = Some(text("status", upstream)?.into());
        } else if let Some(ab) = record.strip_prefix(b"# branch.ab ") {
            let (ahead, behind) = ab
                .split_once_byte(b' ')
                .ok_or_else(|| invalid("status", "invalid ahead/behind"))?;
            status.ahead = number(
                "status",
                ahead
                    .strip_prefix(b"+")
                    .ok_or_else(|| invalid("status", "missing +"))?,
            )?;
            status.behind = number(
                "status",
                behind
                    .strip_prefix(b"-")
                    .ok_or_else(|| invalid("status", "missing -"))?,
            )?;
        } else if record.starts_with(b"# ") {
            // New optional headers do not change the meaning of existing records.
        } else if let Some(p) = record.strip_prefix(b"? ") {
            status.entries.push(StatusEntry {
                path: path("status", p)?,
                original_path: None,
                index_status: '?',
                worktree_status: '?',
                kind: StatusKind::Untracked,
                submodule: "N...".into(),
            });
        } else {
            let (kind, count) = match record.first() {
                Some(b'1') => (StatusKind::Tracked, 9),
                Some(b'2') => (StatusKind::Renamed, 10),
                Some(b'u') => (StatusKind::Unmerged, 11),
                _ => return Err(invalid("status", "unknown record")),
            };
            let fields: Vec<_> = record.splitn(count, |b| *b == b' ').collect();
            if fields.len() != count
                || fields[0].len() != 1
                || fields[1].len() != 2
                || fields[2].len() != 4
            {
                return Err(invalid("status", "incomplete tracked record"));
            }
            let xy = fields[1];
            if !xy.iter().all(|b| b".MADRCUT".contains(b)) {
                return Err(invalid("status", "invalid change code"));
            }
            let original_path = if kind == StatusKind::Renamed {
                Some(path(
                    "status",
                    records
                        .next()
                        .ok_or_else(|| invalid("status", "missing rename source"))?,
                )?)
            } else {
                None
            };
            status.entries.push(StatusEntry {
                path: path("status", fields[count - 1])?,
                original_path,
                index_status: char::from(xy[0]),
                worktree_status: char::from(xy[1]),
                kind,
                submodule: text("status", fields[2])?.into(),
            });
        }
    }
    if !saw_oid || !saw_head {
        return Err(invalid("status", "missing branch identity"));
    }
    Ok(status)
}

// Kept local so the crate does not depend on an unstable slice split_once API.
trait SplitOnceByte {
    fn split_once_byte(&self, separator: u8) -> Option<(&[u8], &[u8])>;
}
impl SplitOnceByte for [u8] {
    fn split_once_byte(&self, separator: u8) -> Option<(&[u8], &[u8])> {
        let i = self.iter().position(|b| *b == separator)?;
        Some((&self[..i], &self[i + 1..]))
    }
}

pub(crate) fn diff(bytes: &[u8]) -> Result<DiffSummary> {
    let mut summary = DiffSummary::default();
    let mut records = records("diff", bytes)?.into_iter();
    while let Some(record) = records.next() {
        let fields: Vec<_> = record.splitn(3, |b| *b == b'\t').collect();
        if fields.len() != 3 {
            return Err(invalid("diff", "expected numstat fields"));
        }
        let binary = fields[0] == b"-" && fields[1] == b"-";
        let (additions, deletions) = if binary {
            summary.binary_files += 1;
            (None, None)
        } else {
            let (a, d) = (number("diff", fields[0])?, number("diff", fields[1])?);
            summary.additions = summary
                .additions
                .checked_add(a)
                .ok_or_else(|| invalid("diff", "total overflow"))?;
            summary.deletions = summary
                .deletions
                .checked_add(d)
                .ok_or_else(|| invalid("diff", "total overflow"))?;
            (Some(a), Some(d))
        };
        let (original_path, destination) = if fields[2].is_empty() {
            let source = records
                .next()
                .ok_or_else(|| invalid("diff", "missing rename source"))?;
            let dest = records
                .next()
                .ok_or_else(|| invalid("diff", "missing rename destination"))?;
            (Some(path("diff", source)?), path("diff", dest)?)
        } else {
            (None, path("diff", fields[2])?)
        };
        summary.files.push(DiffEntry {
            path: destination,
            original_path,
            additions,
            deletions,
        });
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_output_fails_closed() {
        for input in [
            b"".as_slice(),
            b"# branch.oid abc\0",
            b"? incomplete",
            b"garbage\0",
            b"1 M.\0",
        ] {
            assert!(status(input).is_err());
        }
        for input in [
            b"".as_slice(),
            b"worktree /tmp\0",
            b"worktree /tmp\0\0",
            b"HEAD x\0\0",
        ] {
            assert!(worktrees(input).is_err());
        }
        for input in [
            b"x\t1\tp\0".as_slice(),
            b"1\t-\tp\0",
            b"0\t0\t\0old\0",
            b"1\t2\tp",
        ] {
            assert!(diff(input).is_err());
        }
        assert!(branches(b"refs/heads/main\0abc\0*\0\n").is_ok());
        assert!(branches(b"malformed\n").is_err());
    }
}
