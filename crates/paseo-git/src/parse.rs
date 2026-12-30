use std::path::PathBuf;

use crate::{
    Branch, BranchRef, DiffEntry, DiffSummary, GitError, Result, Status, StatusEntry, StatusKind,
    Worktree,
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

pub(crate) fn branch_refs(bytes: &[u8]) -> Result<Vec<BranchRef>> {
    let malformed = || invalid("branch refs", "invalid suggestion record");
    text("branch refs", bytes)?
        .lines()
        .map(|line| {
            let (reference, rest) = line.split_once('\0').ok_or_else(malformed)?;
            let (date, head) = rest.split_once('\0').ok_or_else(malformed)?;
            if head.is_empty()
                || head.contains('\0')
                || !(reference.starts_with("refs/heads/") || reference.starts_with("refs/remotes/"))
            {
                return Err(malformed());
            }
            Ok(BranchRef {
                reference: reference.into(),
                committer_date: if date.is_empty() {
                    0
                } else {
                    date.parse().map_err(|_| malformed())?
                },
                head: head.into(),
            })
        })
        .collect()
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

pub(crate) const MAX_DIFF_ENTRIES: usize = 4096;
const MAX_DIFF_RECORD_BYTES: usize = 64 * 1024;

/// Incremental `git diff --numstat -z` decoder. Only a record split across reads
/// is copied; complete records are parsed directly out of the runner's chunk.
pub(crate) struct DiffParser {
    summary: DiffSummary,
    record: Vec<u8>,
    rename: Option<DiffEntry>,
    max_entries: usize,
}

impl DiffParser {
    pub fn new(max_entries: usize) -> Self {
        Self {
            summary: DiffSummary::default(),
            record: Vec::new(),
            rename: None,
            max_entries,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<()> {
        for part in bytes.split_inclusive(|b| *b == 0) {
            if self.rename.is_none() && self.summary.files.len() == self.max_entries {
                return Err(GitError::OutputLimit { operation: "diff" });
            }
            let complete = part.last() == Some(&0);
            let part = if complete {
                &part[..part.len() - 1]
            } else {
                part
            };
            if part.len() > MAX_DIFF_RECORD_BYTES - self.record.len() {
                return Err(GitError::OutputLimit { operation: "diff" });
            }
            if self.record.is_empty() && complete {
                self.record(part)?;
            } else {
                // Exact growth avoids a near-limit record doubling its backing
                // allocation beyond the explicit record budget.
                self.record.reserve_exact(part.len());
                self.record.extend_from_slice(part);
                if complete {
                    let mut record = std::mem::take(&mut self.record);
                    self.record(&record)?;
                    record.clear();
                    self.record = record;
                }
            }
        }
        Ok(())
    }

    fn record(&mut self, record: &[u8]) -> Result<()> {
        if let Some(mut rename) = self.rename.take() {
            if rename.original_path.is_none() {
                rename.original_path = Some(path("diff", record)?);
                self.rename = Some(rename);
                return Ok(());
            }
            rename.path = path("diff", record)?;
            return self.entry(rename);
        }
        let mut fields = record.splitn(3, |b| *b == b'\t');
        let (Some(additions), Some(deletions), Some(destination)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return Err(invalid("diff", "expected numstat fields"));
        };
        let (additions, deletions) = if additions == b"-" && deletions == b"-" {
            (None, None)
        } else {
            (
                Some(number("diff", additions)?),
                Some(number("diff", deletions)?),
            )
        };
        let mut entry = DiffEntry {
            path: PathBuf::new(),
            original_path: None,
            additions,
            deletions,
        };
        if destination.is_empty() {
            self.rename = Some(entry);
            Ok(())
        } else {
            entry.path = path("diff", destination)?;
            self.entry(entry)
        }
    }

    fn entry(&mut self, entry: DiffEntry) -> Result<()> {
        if let (Some(additions), Some(deletions)) = (entry.additions, entry.deletions) {
            self.summary.additions = self
                .summary
                .additions
                .checked_add(additions)
                .ok_or_else(|| invalid("diff", "total overflow"))?;
            self.summary.deletions = self
                .summary
                .deletions
                .checked_add(deletions)
                .ok_or_else(|| invalid("diff", "total overflow"))?;
        } else {
            self.summary.binary_files += 1;
        }
        self.summary.files.push(entry);
        Ok(())
    }

    pub fn finish(self) -> Result<DiffSummary> {
        if !self.record.is_empty() || self.rename.is_some() {
            return Err(invalid("diff", "unterminated NUL record or rename"));
        }
        Ok(self.summary)
    }
}

#[cfg(test)]
fn diff(bytes: &[u8], max_entries: usize) -> Result<DiffSummary> {
    let mut parser = DiffParser::new(max_entries);
    parser.push(bytes)?;
    parser.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_diff_handles_every_chunk_boundary_and_rename() {
        let input = concat!(
            "12\t3\t中文\tline\n.txt\0",
            "-\t-\timage.bin\0",
            "0\t1\t\0old\t名\n\0new\n名\t\0",
        )
        .as_bytes();
        let expected = diff(input, 3).unwrap();
        assert_eq!(
            (
                expected.additions,
                expected.deletions,
                expected.binary_files
            ),
            (12, 4, 1)
        );
        assert_eq!(
            expected.files[2].original_path.as_deref(),
            Some(std::path::Path::new("old\t名\n"))
        );
        assert_eq!(expected.files[2].path, PathBuf::from("new\n名\t"));
        for size in 1..=input.len() {
            let mut parser = DiffParser::new(3);
            for chunk in input.chunks(size) {
                parser.push(chunk).unwrap();
            }
            assert_eq!(parser.finish().unwrap(), expected, "chunk size {size}");
        }
    }

    #[test]
    fn streaming_diff_record_and_entry_budgets_include_partial_records() {
        let mut input = b"1\t0\t".to_vec();
        input.resize(MAX_DIFF_RECORD_BYTES, b'p');
        input.push(0);
        let mut parser = DiffParser::new(1);
        for chunk in input.chunks(8191) {
            parser.push(chunk).unwrap();
            assert!(parser.record.capacity() <= MAX_DIFF_RECORD_BYTES);
        }
        assert_eq!(parser.finish().unwrap().files.len(), 1);
        input.insert(input.len() - 1, b'p');
        let mut parser = DiffParser::new(1);
        assert!(matches!(
            parser.push(&input),
            Err(GitError::OutputLimit { .. })
        ));
        let mut parser = DiffParser::new(1);
        parser.push(b"1\t0\tfirst\0").unwrap();
        // Reject even an incomplete extra record, before allocating its path.
        assert!(matches!(
            parser.push(b"1"),
            Err(GitError::OutputLimit { .. })
        ));
        assert!(diff(b"", 0).unwrap().files.is_empty());
        assert!(matches!(
            diff(b"1\t0\tp\0", 0),
            Err(GitError::OutputLimit { .. })
        ));
    }

    #[test]
    fn streaming_diff_rejects_incomplete_renames_and_overflow_at_all_splits() {
        for input in [
            b"0\t0\t\0".as_slice(),
            b"0\t0\t\0old",
            b"0\t0\t\0old\0",
            b"0\t0\t\0old\0new",
            b"0\t0\t\0\0new\0",
            b"18446744073709551615\t0\ta\x001\t0\tb\0",
        ] {
            for split in 0..=input.len() {
                let mut parser = DiffParser::new(2);
                let result = parser
                    .push(&input[..split])
                    .and_then(|()| parser.push(&input[split..]))
                    .and_then(|()| parser.finish());
                assert!(result.is_err(), "split {split} of {input:?}");
            }
        }
    }

    #[test]
    fn diff_summary_stops_before_exceeding_the_entry_budget() {
        assert!(matches!(
            diff(b"1\t0\tfirst\0\x31\t0\tsecond\0", 1),
            Err(GitError::OutputLimit { operation: "diff" })
        ));
    }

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
            assert!(diff(input, 5).is_err());
        }
        assert!(branches(b"refs/heads/main\0abc\0*\0\n").is_ok());
        assert!(branches(b"malformed\n").is_err());
    }
}

#[cfg(test)]
#[path = "parse_boundary_tests.rs"]
mod boundary_tests;
