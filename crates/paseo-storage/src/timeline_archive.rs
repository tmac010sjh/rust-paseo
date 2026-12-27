//! Publish and verify immutable physical JSONL prefixes. Ordinary publication
//! commits at manifest rename; a re-trim uses the hot rename and a redo WAL.
//! Never discover segments by scanning the directory.
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Seek},
    path::{Path, PathBuf},
    sync::Arc,
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Result, StorageError, TailPage, TimelineRow, TimelineStore, blocking, component,
    timeline::read_history_line,
};

const MAX_MANIFEST: usize = 4096;
#[path = "timeline_archive_blocks.rs"]
mod blocks;
pub use blocks::TimelineArchiveBlocks;
#[path = "timeline_archive_cleanup.rs"]
mod cleanup;
pub use cleanup::{ArchiveCleanupReport, ArchiveTtlPolicy};
#[path = "timeline_archive_index.rs"]
mod index;
pub(crate) use index::ArchiveCache;
use index::Query;
#[path = "timeline_archive_manifest.rs"]
mod manifest;
#[path = "timeline_archive_publish.rs"]
mod publish;
#[path = "timeline_archive_trim.rs"]
pub(crate) mod trim;
pub use manifest::TimelineArchiveChain;
use manifest::{MAX_SEGMENTS, load_manifest};
#[cfg(test)]
#[path = "timeline_archive_segments_tests.rs"]
mod segments_tests;

const VERSION: u32 = 1;
const INDEXED_VERSION: u32 = 2;
const PACKED_VERSION: u32 = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Publication {
    Compact,
    Compress,
    Extend,
}
const MAX_SEQ: u64 = 9_007_199_254_740_991;

/// Result of a durable cold-prefix archive operation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TimelineArchiveReport {
    #[serde(default)]
    pub version: u32,
    pub agent_id: String,
    pub first_seq: u64,
    pub last_seq: u64,
    pub rows: u64,
    /// Original JSONL bytes, including line endings, even for a packed segment.
    pub bytes: u64,
    pub archive_path: PathBuf,
    /// v2: SHA-256 of the optional acceleration table, never a source of rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_sha256: Option<String>,
}

impl TimelineArchiveReport {
    fn is_packed(&self) -> bool {
        self.version == PACKED_VERSION
    }

    fn is_cold_path(&self) -> bool {
        self.archive_path
            .extension()
            .is_some_and(|ext| ext == "cold")
    }
}

impl TimelineStore {
    /// Explicitly reseal the whole prefix as one immutable file. This also
    /// resets the segment budget. A shorter prefix retains the old write floor.
    pub async fn compact_archive(
        &self,
        agent_id: &str,
        through_seq: u64,
    ) -> Result<TimelineArchiveReport> {
        let mut chain = self
            .publish_archive(agent_id, through_seq, Publication::Compact)
            .await?;
        Ok(chain.segments.remove(0))
    }

    /// Atomically reseal a nonempty prefix as independent, seekable frames.
    /// Retains the full hot history and any outstanding prior seal.
    pub async fn compact_compressed_archive(
        &self,
        agent_id: &str,
        through_seq: u64,
    ) -> Result<TimelineArchiveReport> {
        let mut chain = self
            .publish_archive(agent_id, through_seq, Publication::Compress)
            .await?;
        Ok(chain.segments.remove(0))
    }

    /// Extend a nonempty prefix, reusing its immutable segments while they fit.
    /// At capacity, merge an adjacent run with the lowest old bytes per slot
    /// freed. If even rechunking cannot fit, the previous root stays published.
    pub async fn extend_archive(
        &self,
        agent_id: &str,
        through_seq: u64,
    ) -> Result<TimelineArchiveChain> {
        self.publish_archive(agent_id, through_seq, Publication::Extend)
            .await
    }

    async fn publish_archive(
        &self,
        agent_id: &str,
        through_seq: u64,
        publication: Publication,
    ) -> Result<TimelineArchiveChain> {
        component(agent_id)?;
        let extend = publication == Publication::Extend;
        if through_seq == 0 {
            return Err(StorageError::Invalid("archive sequence starts at one"));
        }
        let directory = self.directory.clone();
        let id = agent_id.to_owned();
        let guard = self.locks.get(agent_id).lock_owned().await;
        #[cfg(test)]
        let counters = self.archives.clone();
        blocking(move || {
            let _guard = guard;
            let path = directory.join(format!("{id}.jsonl"));
            let _transaction = crate::timeline_control::transaction_lock(&path, true)?;
            let (prior, cut) = trim::layout(&path)?;
            if cut.is_some() {
                return Err(StorageError::Invalid("cannot reseal a trimmed timeline"));
            }
            if extend && prior.as_ref().is_none_or(|chain| chain.rows == 0) {
                return Err(StorageError::Invalid(
                    "archive extension requires a nonempty base",
                ));
            }
            // No recovery (not even marker redo) before the entire previous
            // generation and any outstanding reseal debt have been checked.
            if let Some(chain) = &prior {
                let hot = open_regular_nofollow(&path)?;
                if verify_overlap(chain, Some(&hot), |_| {})?.detached() {
                    return Err(StorageError::Invalid(
                        "archive extension requires full history",
                    ));
                }
            }
            crate::timeline::recover_history(&path)?;
            crate::timeline_control::recover(&path)?;
            let file = open_regular_nofollow(&path)?;
            FileExt::lock_shared(&file)?;
            let version = crate::timeline::history_stamp(&file)?;
            let high = prior.as_ref().map_or(0, |c| c.sealed_high_seq);
            let writer = publish::Publisher {
                directory: &directory,
                id: &id,
                hot: &file,
                #[cfg(test)]
                counters: &counters,
            };
            let segments = match publication {
                Publication::Extend => writer.extend(prior.as_ref().unwrap(), through_seq)?,
                Publication::Compact => writer.compact(through_seq)?,
                Publication::Compress => vec![writer.compress(through_seq)?],
            };
            if version != crate::timeline::history_stamp(&file)? {
                return Err(StorageError::Invalid(
                    "timeline changed during archive publication",
                ));
            }
            let chain = TimelineArchiveChain::new(segments, high)?;
            if extend && prior.as_ref() == Some(&chain) {
                return Ok(chain);
            }
            let bytes = chain.encode()?;
            storage_io!("archive.dir", File::open(&directory)?.sync_all())?;
            #[cfg(test)]
            segments_tests::checkpoint(&directory, "synced");
            crate::write_file_atomic(&path.with_extension("archive.json"), &bytes)?;
            Ok(chain)
        })
        .await
    }

    /// Read rows from the last atomically published archive after validating its
    /// manifest, filename digest, byte count, and sequence bounds. Corrupt or
    /// misplaced archives fail closed; the hot timeline is never modified.
    /// A missing manifest means no published rows, even if orphan files exist.
    /// Indexed segments verify each selected batch; stale tables fall back to a full scan.
    pub async fn read_archive_range(
        &self,
        agent_id: &str,
        start_seq: u64,
        limit: usize,
    ) -> Result<Vec<TimelineRow>> {
        component(agent_id)?;
        if start_seq == 0 {
            return Err(StorageError::Invalid("timeline range starts at one"));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let directory = self.directory.clone();
        let id = agent_id.to_owned();
        let guard = self.locks.get(agent_id).lock_owned().await;
        let cache = self.archives.clone();
        blocking(move || {
            let _guard = guard;
            // The root rename is atomic, but opening all referenced files is
            // not. Keep a cross-Store transaction until the last cold read so
            // old-generation cleanup cannot unlink a segment mid-page.
            let path = directory.join(format!("{id}.jsonl"));
            let _transaction =
                if let Some(lock) = open_optional_regular(&path.with_extension("txn.lock"))? {
                    FileExt::lock_shared(&lock)?;
                    if trim::pending(&path)? {
                        // Recheck under an exclusive lock. Another reader may
                        // complete recovery between unlock and acquisition.
                        FileExt::unlock(&lock)?;
                        FileExt::lock_exclusive(&lock)?;
                        trim::recover(&path)?;
                    }
                    lock
                } else if !trim::pending(&path)?
                    && open_optional_regular(&path.with_extension("archive.json"))?.is_none()
                {
                    // An unarchived imported hot file does not need a new lock
                    // just because someone queried the independent cold view.
                    return Ok(Vec::new());
                } else if let Some(lock) = crate::timeline_control::read_lock(&path)? {
                    lock // First access to an imported archive creates the lock.
                } else {
                    return Ok(Vec::new());
                };
            read_rows(&cache, &directory, &id, start_seq, limit, None).map(|page| page.rows)
        })
        .await
    }
}

/// The writer and verifier must agree on exact bytes (including line endings),
/// not just parsed JSON. Do not publish or return a partial scan on parse errors.
fn scan_prefix(
    directory: &Path,
    id: &str,
    reader: &mut impl BufRead,
    through_seq: u64,
    max_rows: u64,
    mut visit: impl FnMut(TimelineRow, &[u8]) -> Result<()>,
) -> Result<(TimelineArchiveReport, [u8; 32])> {
    let mut line = Vec::new();
    let mut hasher = Sha256::new();
    let mut report = TimelineArchiveReport {
        version: VERSION,
        agent_id: id.to_owned(),
        first_seq: 0,
        last_seq: 0,
        rows: 0,
        bytes: 0,
        archive_path: PathBuf::new(),
        index_sha256: None,
    };
    while report.rows < max_rows
        && let Some(complete) = read_history_line(reader, &mut line)?
    {
        if !complete {
            return Err(StorageError::Invalid(
                "invalid timeline archive line length or terminator",
            ));
        }
        let row: TimelineRow = serde_json::from_slice(&line)
            .map_err(|_| StorageError::Invalid("invalid timeline archive row"))?;
        if row.seq <= report.last_seq || row.seq > MAX_SEQ {
            return Err(StorageError::Invalid("timeline archive sequence"));
        }
        if row.seq > through_seq {
            break;
        }
        if report.rows == 0 {
            report.first_seq = row.seq;
        }
        report.last_seq = row.seq;
        report.rows += 1;
        report.bytes += line.len() as u64;
        hasher.update(&line);
        visit(row, &line)?;
    }
    let digest = hasher.finalize();
    // `.jsonl` belongs to the hot namespace, including IDs ending in
    // `.archive-<digest>`. Only legacy manifests may select that suffix.
    report.archive_path = directory.join(format!("{id}.archive-{digest:x}.cold"));
    Ok((report, digest.into()))
}

fn manifest_for(path: &Path) -> Result<Option<TimelineArchiveChain>> {
    let directory = path
        .parent()
        .ok_or(StorageError::Invalid("invalid timeline directory"))?;
    let id = path
        .file_stem()
        .and_then(|id| id.to_str())
        .ok_or(StorageError::Invalid("invalid timeline path"))?;
    load_manifest(directory, id)
}

/// Only a verified, explicitly trimmed suffix can replace the full hot file.
pub(super) fn append_base(
    path: &Path,
    cache: &ArchiveCache,
) -> Result<(u64, Option<Arc<PinnedArchive>>)> {
    let (root, cut) = trim::layout(path)?;
    let Some(root) = root else {
        return Ok((0, None));
    };
    if let Some(cut) = cut {
        let pinned = cache.trimmed(path, &root, &cut, &open_regular_nofollow(path)?)?;
        return Ok((pinned.last_seq, Some(pinned)));
    }
    Ok((append_floor(path, &root)?, None))
}

/// A manually detached or archive-only timeline is not writable. On
/// writer reload reject these before recovery or open_history can change bytes.
/// The physical tail is compared separately under the history lock, before
/// allowing a damaged suffix to be quarantined and its sequence numbers reused.
fn append_floor(path: &Path, report: &TimelineArchiveChain) -> Result<u64> {
    if report.sealed_high_seq == 0 {
        return Ok(0);
    }
    let hot = open_regular_nofollow(path)?;
    // A shorter publication does not turn a truncated source into a new
    // history. Require the actual old frontier, not just a larger next ID.
    if report.sealed_high_seq > report.last_seq {
        if verify_overlap(report, Some(&hot), |_| {})?.detached() {
            return Err(StorageError::Invalid(
                "missing archive prefix before append",
            ));
        }
        return Ok(report.sealed_high_seq);
    }
    let mut line = Vec::new();
    if hot.metadata()?.len() < report.bytes
        || read_history_line(&mut BufReader::new(hot), &mut line)? != Some(true)
        || !serde_json::from_slice::<TimelineRow>(&line)
            .is_ok_and(|row| row.seq == report.first_seq)
    {
        return Err(StorageError::Invalid(
            "timeline archive prefix missing before append",
        ));
    }
    Ok(report.last_seq)
}

/// Pin the *verified* descriptor, not the manifest path. Old snapshots remain
/// readable after a manifest swap and unlink of a now-unreferenced segment.
#[derive(Debug)]
pub(super) struct PinnedArchive {
    pub segments: Vec<PinnedSegment>,
    pub bytes: u64,
    pub last_seq: u64,
    pub hot_offset: u64,
    trim: Option<trim::Witness>,
}

#[derive(Debug)]
pub(super) struct PinnedSegment {
    pub file: File,
    pub bytes: u64,
    pub digest: [u8; 32],
    packed: Option<String>,
}

pub(super) use blocks::PackedReader;

impl PinnedSegment {
    pub fn packed_reader(&self) -> std::io::Result<Option<PackedReader<'_>>> {
        self.packed
            .as_deref()
            .map(|hash| PackedReader::new(&self.file, hash))
            .transpose()
    }
}

impl PinnedArchive {
    pub fn sources_unchanged(&self) -> bool {
        self.trim.as_ref().is_none_or(trim::Witness::unchanged)
    }

    pub fn read_only(&self) -> bool {
        self.detached() && self.trim.is_none()
    }

    pub fn detached(&self) -> bool {
        self.hot_offset != self.bytes
    }
}

fn verify(
    report: &TimelineArchiveReport,
    mut file: &File,
    visit: impl FnMut(TimelineRow, &[u8]) -> Result<()>,
) -> Result<[u8; 32]> {
    let before = crate::timeline::history_stamp(file)?;
    if report.is_packed() {
        let directory =
            blocks::DurableArchive::for_report(file, manifest::digest(report)?, report)?;
        let digest = directory.verify_all(file, visit)?;
        if crate::timeline::history_stamp(file)? != before {
            return Err(blocks::INVALID);
        }
        return Ok(digest);
    }
    if file.metadata()?.len() != report.bytes {
        return Err(StorageError::Invalid("timeline archive byte count"));
    }
    file.rewind()?;
    let (mut actual, digest) = scan_prefix(
        report.archive_path.parent().unwrap(),
        &report.agent_id,
        &mut BufReader::new(file),
        MAX_SEQ,
        u64::MAX,
        visit,
    )?;
    if !report.is_cold_path() {
        actual.archive_path.set_extension("jsonl");
    }
    actual.version = report.version;
    actual.index_sha256.clone_from(&report.index_sha256);
    if &actual != report || crate::timeline::history_stamp(file)? != before {
        return Err(StorageError::Invalid(
            "timeline archive digest or bounds mismatch",
        ));
    }
    Ok(digest)
}

fn open_optional_regular(path: &Path) -> Result<Option<File>> {
    match open_regular_nofollow(path) {
        Ok(file) => Ok(Some(file)),
        Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Pin both sides of the seam under txn.lock, before any repair or redo.
pub(super) fn pin(path: &Path) -> Result<Option<(PinnedArchive, Option<File>)>> {
    let (report, cut) = trim::layout(path)?;
    let Some(report) = report else {
        return Ok(None);
    };
    let hot = open_optional_regular(path)?;
    let pinned = if let Some(cut) = cut {
        let file = hot
            .as_ref()
            .ok_or(StorageError::Invalid("missing trimmed timeline"))?;
        cut.verify(path, file)?;
        pin_trimmed(path, &report, file)?
    } else {
        verify_overlap(&report, hot.as_ref(), |_| {})?
    };
    Ok((pinned.bytes != 0).then_some((pinned, hot)))
}

fn pin_trimmed(path: &Path, report: &TimelineArchiveChain, hot: &File) -> Result<PinnedArchive> {
    let witness = trim::Witness::capture(path, report)?;
    let mut pinned = verify_overlap(report, Some(hot), |_| {})?;
    if !pinned.detached() || !witness.unchanged() {
        return Err(StorageError::Invalid("trimmed timeline archive changed"));
    }
    pinned.trim = Some(witness);
    Ok(pinned)
}

/// Verify the full source or controlled seam before any repair or redo.
pub(super) fn require_writable(path: &Path) -> Result<()> {
    if pin(path)?.is_some_and(|(archive, _)| archive.read_only()) {
        return Err(StorageError::Invalid(
            "timeline archive requires complete hot source",
        ));
    }
    Ok(())
}

/// Prefer the ordinary bounded reverse read. A complete hot history is the
/// authority for tail: consult the cold *data* only to fill a short suffix.
/// No recovery of torn history or index maintenance on this path.
pub(super) fn tail(cache: &ArchiveCache, path: &Path, limit: usize) -> Result<TailPage> {
    let (report, _) = trim::layout(path)?;
    crate::timeline_control::recover(path)?;
    let mut hot = open_optional_regular(path)?;
    let mut page = if let Some(file) = hot.as_mut() {
        FileExt::lock_shared(&*file)?;
        crate::timeline::read_tail(file, limit)?
    } else {
        TailPage::default()
    };
    let Some(report) = report.filter(|r| r.rows != 0) else {
        return Ok(page);
    };
    if hot.is_some() {
        let rows = &page.rows;
        if rows
            .last()
            .is_none_or(|r| r.seq < report.sealed_high_seq || r.seq > MAX_SEQ)
            || rows.windows(2).any(|pair| pair[0].seq >= pair[1].seq)
        {
            return Err(StorageError::Invalid("invalid timeline tail frontier"));
        }
        let overlap = rows.partition_point(|row| row.seq <= report.last_seq);
        if overlap != 0 {
            // A short page includes the very first hot row. Partial overlap
            // must not be mistaken for either a full source or a clean seam.
            if rows[overlap - 1].seq != report.last_seq
                || page.complete_len < report.bytes
                || rows[0].seq < report.first_seq
                || overlap as u64 > report.rows
                || (rows.len() < limit
                    && (rows[0].seq != report.first_seq || overlap as u64 != report.rows))
            {
                return Err(StorageError::Invalid("incomplete timeline tail overlap"));
            }
            return Ok(page);
        }
        if rows.len() == limit {
            return Ok(page);
        }
    }
    let need = limit - page.rows.len();
    let skip = report.rows.saturating_sub(need as u64);
    let mut cold = cache.page(&report, None, Query::Tail { skip, limit: need })?;
    cold.rows.append(&mut page.rows);
    page.rows = cold.rows;
    page.bytes_read += cold.bytes;
    Ok(page)
}

pub(super) struct ArchivePage {
    pub rows: Vec<TimelineRow>,
    /// Only full or explicitly trimmed histories may use the hot index.
    pub hot_start: Option<u64>,
}

/// An overlapping source must match the *entire* prefix, even for a page
/// that ends earlier. This prevents a stale archive hiding reused hot sequences.
pub(super) fn read_rows(
    cache: &ArchiveCache,
    directory: &Path,
    id: &str,
    start_seq: u64,
    limit: usize,
    hot_path: Option<&Path>,
) -> Result<ArchivePage> {
    let (report, cut) = match hot_path {
        Some(path) => trim::layout(path)?,
        None => (load_manifest(directory, id)?, None),
    };
    let hot = hot_path.map(open_optional_regular).transpose()?.flatten();
    let mut page = ArchivePage {
        rows: Vec::new(),
        hot_start: hot.as_ref().map(|_| start_seq),
    };
    let Some(report) = report else {
        return Ok(page);
    };
    let overlap = if let (Some(cut), Some(path)) = (&cut, hot_path) {
        let file = hot
            .as_ref()
            .ok_or(StorageError::Invalid("missing trimmed timeline"))?;
        cache.trimmed(path, &report, cut, file)?;
        None // The receipt already proves the exact, non-overlapping seam.
    } else {
        hot.as_ref()
    };
    let cold = cache.page(
        &report,
        overlap,
        Query::Range {
            start: start_seq,
            limit,
        },
    )?;
    page.rows = cold.rows;
    if let Some((mut file, path)) = hot.zip(hot_path) {
        if cold.detached && cut.is_none() {
            // Never repair or replace the full-history sidecar with suffix
            // offsets. Even a short page cannot authorize a marker at an old offset.
            crate::timeline_control::read_detached(path)?;
            file.rewind()?;
            read_suffix(file, report.last_seq, start_seq, limit, &mut page.rows)?;
            page.hot_start = None;
        } else {
            page.hot_start = Some(start_seq.max(report.last_seq + 1));
        }
    }
    Ok(page)
}

fn read_suffix(
    file: File,
    mut previous: u64,
    start_seq: u64,
    limit: usize,
    rows: &mut Vec<TimelineRow>,
) -> Result<()> {
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    while let Some(complete) = read_history_line(&mut reader, &mut line)? {
        if !complete {
            if reader.fill_buf()?.is_empty() {
                break; // Torn final record, not a complete malformed line.
            }
            return Err(StorageError::Invalid("oversized detached timeline row"));
        }
        let row: TimelineRow = serde_json::from_slice(&line)
            .map_err(|_| StorageError::Invalid("invalid detached timeline row"))?;
        if row.seq <= previous || row.seq > MAX_SEQ {
            return Err(StorageError::Invalid("invalid detached timeline sequence"));
        }
        previous = row.seq;
        if row.seq >= start_seq && rows.len() < limit {
            rows.push(row);
        }
    }
    Ok(())
}

fn verify_overlap(
    chain: &TimelineArchiveChain,
    hot: Option<&File>,
    mut visit: impl FnMut(TimelineRow),
) -> Result<PinnedArchive> {
    let mut hot = hot.map(BufReader::new);
    let mut hot_line = Vec::new();
    let mut segments = Vec::with_capacity(chain.segments.len());
    for report in &chain.segments {
        let file = open_regular_nofollow(&report.archive_path)?;
        let digest = verify(report, &file, |row, line| {
            if let Some(reader) = &mut hot {
                if read_history_line(reader, &mut hot_line)? != Some(true) {
                    return Err(StorageError::Invalid("truncated timeline archive overlap"));
                }
                if hot_line != line {
                    // Only a suffix beyond the *whole* chain can be detached.
                    if row.seq == chain.first_seq
                        && serde_json::from_slice::<TimelineRow>(&hot_line)
                            .is_ok_and(|first| first.seq > chain.last_seq && first.seq <= MAX_SEQ)
                    {
                        hot = None;
                    } else {
                        return Err(StorageError::Invalid("timeline archive overlap mismatch"));
                    }
                }
            }
            visit(row);
            Ok(())
        })?;
        segments.push(PinnedSegment {
            file,
            digest,
            packed: report
                .is_packed()
                .then(|| manifest::digest(report).map(str::to_owned))
                .transpose()?,
            bytes: report.bytes,
        });
    }
    if let Some(reader) = &mut hot {
        let mut previous = chain.last_seq;
        while previous < chain.sealed_high_seq {
            if read_history_line(reader, &mut hot_line)? != Some(true) {
                return Err(StorageError::Invalid("timeline below prior seal"));
            }
            let row: TimelineRow = serde_json::from_slice(&hot_line)
                .map_err(|_| StorageError::Invalid("invalid history below prior seal"))?;
            if row.seq <= previous || row.seq > chain.sealed_high_seq {
                return Err(StorageError::Invalid("missing prior timeline seal"));
            }
            previous = row.seq;
        }
    } else if chain.rows == 0 && chain.sealed_high_seq != 0 {
        return Err(StorageError::Invalid("missing history below prior seal"));
    }
    Ok(PinnedArchive {
        trim: None,
        segments,
        bytes: chain.bytes,
        last_seq: chain.last_seq,
        hot_offset: if hot.is_some() { chain.bytes } else { 0 },
    })
}

fn open_regular_nofollow(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(StorageError::Invalid(
            "timeline archive is not a regular file",
        ));
    }
    Ok(file)
}

#[cfg(test)]
#[path = "timeline_archive_seam_tests.rs"]
mod boundary_tests;
