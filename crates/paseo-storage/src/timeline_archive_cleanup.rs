//! Explicit, bounded sweeps of *redundant* cold data. Neither an old mtime nor
//! a digest-shaped filename alone establishes that a file is disposable.
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufReader, ErrorKind},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use fs2::FileExt;
use sha2::{Digest, Sha256};

use super::{
    MAX_SEQ, TimelineArchiveChain, index, manifest::valid_digest, open_regular_nofollow,
    scan_prefix, trim, verify,
};
use crate::{
    Result, StorageError, TimelineStore, blocking, component,
    timeline::{history_stamp, metadata_stamp},
};

#[cfg(test)]
#[path = "timeline_archive_cleanup_tests.rs"]
mod tests;

#[derive(Clone, Copy, Debug)]
pub struct ArchiveTtlPolicy {
    /// Minimum age since file modification, inclusive. Future times never expire.
    pub ttl: Duration,
    /// Directory entries per call, including unrelated files. Not a byte limit.
    pub scan_budget: usize,
}

impl Default for ArchiveTtlPolicy {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(7 * 24 * 3600),
            scan_budget: 256,
        }
    }
}

#[derive(Debug, Default)]
pub struct ArchiveCleanupReport {
    pub scanned: usize,
    pub removed_segments: usize,
    pub removed_indexes: usize,
    /// Logical lengths unlinked. Pinned snapshots may still own these bytes.
    pub unlinked_bytes: u64,
    /// Number of busy locks, not the number of protected directory entries.
    pub skipped_active: usize,
    /// Entry or Agent failures. Other Agents in this batch still make progress.
    pub errors: usize,
    pub cycle_complete: bool,
}

impl TimelineStore {
    /// Sweep one batch. No background deletion is enabled by opening a Store.
    pub async fn cleanup_archives(&self, policy: ArchiveTtlPolicy) -> Result<ArchiveCleanupReport> {
        self.cleanup_archives_at(policy, SystemTime::now()).await
    }

    /// Explicit clock for administrative sweeps. Clones share one directory
    /// cursor, but independent stores coordinate only via per-Agent file locks.
    pub async fn cleanup_archives_at(
        &self,
        policy: ArchiveTtlPolicy,
        now: SystemTime,
    ) -> Result<ArchiveCleanupReport> {
        if policy.scan_budget == 0 {
            return Err(StorageError::Invalid(
                "archive scan budget must be positive",
            ));
        }
        let store = self.clone();
        blocking(move || {
            let mut report = ArchiveCleanupReport::default();
            let groups = store.expired_batch(policy, now, &mut report)?;
            for (id, entries) in groups {
                let result = plan(&store.directory, &id, entries, &mut report).and_then(|plan| {
                    if let Some(plan) = plan {
                        plan.commit(&store.directory, &id, &mut report)?;
                    }
                    Ok(())
                });
                if result.is_err() {
                    report.errors += 1;
                }
            }
            Ok(report)
        })
        .await
    }

    fn expired_batch(
        &self,
        policy: ArchiveTtlPolicy,
        now: SystemTime,
        report: &mut ArchiveCleanupReport,
    ) -> Result<BTreeMap<String, Vec<Candidate>>> {
        let mut groups = BTreeMap::<String, Vec<Candidate>>::new();
        let mut cursor = self
            .archive_cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if cursor.is_none() {
            match fs::read_dir(&self.directory) {
                Ok(entries) => *cursor = Some(entries),
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    report.cycle_complete = true;
                    return Ok(groups);
                }
                Err(error) => return Err(error.into()),
            }
        }
        while report.scanned < policy.scan_budget {
            let Some(entry) = cursor.as_mut().unwrap().next() else {
                *cursor = None;
                report.cycle_complete = true;
                break;
            };
            report.scanned += 1;
            match entry.and_then(|e| candidate(e, policy.ttl, now)) {
                Ok(Some((id, entry))) => groups.entry(id).or_default().push(entry),
                Ok(None) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(_) => report.errors += 1,
            }
        }
        Ok(groups)
    }
}

struct Candidate {
    path: PathBuf,
    version: String,
    bytes: u64,
    index: bool,
    hash: String,
}

fn candidate(
    entry: fs::DirEntry,
    ttl: Duration,
    now: SystemTime,
) -> std::io::Result<Option<(String, Candidate)>> {
    let name = entry.file_name();
    let Some((stem, ext @ ("cold" | "zarc" | "cidx"))) =
        name.to_str().and_then(|s| s.rsplit_once('.'))
    else {
        return Ok(None);
    };
    // Never touch `.jsonl`, even with a valid archive hash: it could be a
    // different Agent's live timeline. IDs themselves may contain `.archive-`.
    let Some((id, hash)) = stem.rsplit_once(".archive-") else {
        return Ok(None);
    };
    if component(id).is_err() || !valid_digest(hash) {
        return Ok(None);
    }
    let meta = entry.metadata()?; // DirEntry::metadata does not follow symlinks.
    if !meta.is_file()
        || meta.nlink() != 1
        || !now
            .duration_since(meta.modified()?)
            .is_ok_and(|age| age >= ttl)
    {
        return Ok(None);
    }
    Ok(Some((
        id.to_owned(),
        Candidate {
            path: entry.path(),
            version: metadata_stamp(&meta),
            bytes: meta.len(),
            index: ext == "cidx",
            hash: hash.to_owned(),
        },
    )))
}

/// Never create a transaction lock based on an untrusted directory entry.
/// The stamp includes inode, length, mtime (TTL), and ctime (including links).
fn try_lock(
    path: &Path,
    version: Option<&str>,
    report: &mut ArchiveCleanupReport,
) -> Result<Option<File>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !meta.is_file() || meta.nlink() != 1 {
        return Ok(None);
    }
    let observed = metadata_stamp(&meta);
    if version.is_some_and(|v| v != observed) {
        return Ok(None);
    }
    let file = open_regular_nofollow(path)?;
    match FileExt::try_lock_exclusive(&file) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::WouldBlock => {
            report.skipped_active += 1;
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    }
    if history_stamp(&file)? != observed || metadata_stamp(&fs::symlink_metadata(path)?) != observed
    {
        return Ok(None);
    }
    Ok(Some(file))
}

struct Span {
    first: u64,
    last: u64,
    hash: Sha256,
    raw_digest: [u8; 32],
    entry: Candidate,
}

struct Plan {
    root: TimelineArchiveChain,
    versions: Vec<String>,
    obsolete: Vec<Candidate>,
}

/// A packed filename commits to the directory, not to the original JSONL.
/// Only the digest of a completely verified stream can prove redundancy.
fn candidate_span(
    directory: &Path,
    id: &str,
    root: &TimelineArchiveChain,
    entry: Candidate,
    file: &File,
) -> Result<Option<Span>> {
    let (first, last, raw_digest) = if entry.path.extension().is_some_and(|e| e == "zarc") {
        let packed = super::blocks::DurableArchive::open(file, &entry.hash)?;
        if packed.raw_bytes > root.bytes || packed.last_seq > root.last_seq {
            return Ok(None);
        }
        (
            packed.first_seq,
            packed.last_seq,
            packed.verify_all(file, |_, _| Ok(()))?,
        )
    } else {
        if entry.bytes > root.bytes || entry.bytes == 0 {
            return Ok(None);
        }
        let (span, digest) = scan_prefix(
            directory,
            id,
            &mut BufReader::new(file),
            MAX_SEQ,
            u64::MAX,
            |_, _| Ok(()),
        )?;
        if span.archive_path != entry.path || span.last_seq > root.last_seq {
            return Ok(None);
        }
        (span.first_seq, span.last_seq, digest)
    };
    Ok(Some(Span {
        first,
        last,
        raw_digest,
        hash: Sha256::new(),
        entry,
    }))
}

fn plan(
    directory: &Path,
    id: &str,
    entries: Vec<Candidate>,
    report: &mut ArchiveCleanupReport,
) -> Result<Option<Plan>> {
    let root = {
        let Some(_txn) = try_lock(&directory.join(format!("{id}.txn.lock")), None, report)? else {
            return Ok(None);
        };
        let path = directory.join(format!("{id}.jsonl"));
        if trim::pending(&path)? {
            return Ok(None); // Neither side of a prepared cut may be collected.
        }
        let Some(root) = trim::layout(&path)?.0 else {
            return Ok(None);
        };
        // Legacy .jsonl members can be written through a *different*
        // Agent's transaction lock and cannot anchor a deletion proof.
        if root.rows == 0
            || root.last_seq != root.sealed_high_seq
            || root
                .segments
                .iter()
                .any(|segment| !segment.is_cold_path() && !segment.is_packed())
        {
            return Ok(None);
        }
        root
    };
    // No transaction lock across hashing or JSON parsing. The plan is only
    // actionable after rechecking the root AND every proof input at commit.
    let mut pending = Vec::new();
    let mut obsolete = Vec::new();
    for entry in entries {
        if root.segments.iter().any(|segment| {
            if entry.index {
                segment.index_sha256.as_ref() == Some(&entry.hash)
            } else {
                segment.archive_path == entry.path
            }
        }) {
            continue;
        }
        let Some(file) = try_lock(&entry.path, Some(&entry.version), report)? else {
            continue;
        };
        if entry.index {
            if index::valid_orphan(&file, &entry.hash)? {
                obsolete.push(entry);
            }
            continue;
        }
        match candidate_span(directory, id, &root, entry, &file) {
            Ok(Some(span)) => pending.push(span),
            Ok(None) | Err(StorageError::Invalid(_)) => continue,
            Err(error) => return Err(error),
        }
    }
    if pending.is_empty() && obsolete.is_empty() {
        return Ok(None);
    }

    // Verify the live chain once per Agent per batch. A matching sequence
    // interval is insufficient: rehash its exact lines, including across seams.
    pending.sort_unstable_by_key(|s| std::cmp::Reverse(s.first));
    let mut active = Vec::<Span>::new();
    let mut versions = Vec::new();
    for segment in &root.segments {
        let file = open_regular_nofollow(&segment.archive_path)?;
        let meta = file.metadata()?;
        if meta.nlink() != 1 {
            return Ok(None); // Another alias might be mutable outside this transaction.
        }
        versions.push(metadata_stamp(&meta));
        verify(segment, &file, |row, line| {
            while pending.last().is_some_and(|s| s.first <= row.seq) {
                let span = pending.pop().unwrap();
                if span.first == row.seq {
                    active.push(span);
                }
            }
            for span in active.extract_if(.., |s| {
                s.hash.update(line);
                s.last <= row.seq
            }) {
                if span.last == row.seq && span.hash.finalize()[..] == span.raw_digest {
                    obsolete.push(span.entry);
                }
            }
            Ok(())
        })?;
    }
    Ok((!obsolete.is_empty()).then_some(Plan {
        root,
        versions,
        obsolete,
    }))
}

impl Plan {
    fn commit(self, directory: &Path, id: &str, report: &mut ArchiveCleanupReport) -> Result<()> {
        let Some(_txn) = try_lock(&directory.join(format!("{id}.txn.lock")), None, report)? else {
            return Ok(());
        };
        let path = directory.join(format!("{id}.jsonl"));
        if trim::pending(&path)? || trim::layout(&path)?.0.as_ref() != Some(&self.root) {
            return Ok(());
        }
        for (segment, version) in self.root.segments.iter().zip(self.versions) {
            if metadata_stamp(&fs::symlink_metadata(&segment.archive_path)?) != version {
                return Ok(());
            }
        }
        // A failed post-rename directory sync can leave a visible but not yet
        // durable new root. Never unlink any rollback generation before this.
        let dir = File::open(directory)?;
        storage_io!("cleanup.protect", dir.sync_all())?;
        for entry in self.obsolete {
            match try_lock(&entry.path, Some(&entry.version), report) {
                Ok(Some(_guard)) => {
                    if storage_io!("cleanup.unlink", fs::remove_file(&entry.path)).is_err() {
                        report.errors += 1;
                        continue;
                    }
                    #[cfg(test)]
                    super::segments_tests::checkpoint(directory, "after-unlink");
                    if entry.index {
                        report.removed_indexes += 1;
                    } else {
                        report.removed_segments += 1;
                    }
                    report.unlinked_bytes = report.unlinked_bytes.saturating_add(entry.bytes);
                }
                Ok(None) => {}
                Err(_) => report.errors += 1,
            }
        }
        storage_io!("cleanup.sync", dir.sync_all())?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "timeline_archive_cleanup_boundary_tests.rs"]
mod boundary_tests;
