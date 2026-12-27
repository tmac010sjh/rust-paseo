//! Disposable sparse offsets for immutable cold JSONL. The manifest commits
//! the SHA-256 of the entire index; the index never authorizes a new source.
use std::{
    collections::VecDeque,
    fs::{File, Metadata},
    hash::{BuildHasher, RandomState},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use sha2::{Digest, Sha256};

use super::{
    TimelineArchiveChain as Chain, TimelineArchiveReport as Report, blocks::DurableArchive,
    open_regular_nofollow, verify_overlap,
};
use crate::{
    Result, StorageError, TimelineRow,
    timeline::{metadata_stamp, read_history_line},
};

const MAGIC: &[u8; 8] = b"PSCOLD01";
pub(super) const BATCH: u64 = 128;
const MAX_BATCHES: usize = 8192;
pub(super) const MAX_ROWS: u64 = BATCH * MAX_BATCHES as u64;
const WINDOW: usize = 128;
const WINDOWS_PER_SHARD: usize = 56;
const HEADER: usize = 8 + 32 + 32;
const RECORD: usize = 8 + 8 + 32;
const SHARDS: usize = 8;
const _: () = assert!(SHARDS >= super::MAX_SEGMENTS);
type Tag = [u8; 32];

fn stamp(file: &File) -> Result<Tag> {
    Ok(tag(&file.metadata()?))
}

fn tag(metadata: &Metadata) -> Tag {
    Sha256::digest(metadata_stamp(metadata).as_bytes()).into()
}

// Bind every field used for selection, including the archive content digest
// in the validated filename. Exclude the index hash to avoid a circular hash.
fn source_tag(report: &Report, version: Tag) -> Tag {
    Sha256::new()
        .chain_update(version)
        .chain_update(report.first_seq.to_le_bytes())
        .chain_update(report.last_seq.to_le_bytes())
        .chain_update(report.rows.to_le_bytes())
        .chain_update(report.bytes.to_le_bytes())
        .chain_update(report.archive_path.as_os_str().as_encoded_bytes())
        .finalize()
        .into()
}

fn path(report: &Report, hash: &str) -> PathBuf {
    report
        .archive_path
        .with_file_name(format!("{}.archive-{hash}.cidx", report.agent_id))
}

/// A detached index has no report left to supply the expected row count or
/// source tag. Require the exact content address and the bounded table format.
pub(super) fn valid_orphan(file: &File, hash: &str) -> Result<bool> {
    let max = HEADER + MAX_BATCHES * RECORD;
    let mut bytes = Vec::new();
    file.take(max as u64 + 1).read_to_end(&mut bytes)?;
    if !(HEADER + 2 * RECORD..=max).contains(&bytes.len())
        || !bytes.starts_with(MAGIC)
        || !(bytes.len() - HEADER).is_multiple_of(RECORD)
        || format!("{:x}", Sha256::digest(&bytes)) != hash
    {
        return Ok(false);
    }
    let records = bytes[HEADER..].as_chunks::<RECORD>().0;
    let (mut previous, mut offset) = (0, 0);
    for (i, record) in records.iter().enumerate() {
        let Batch { last, end, .. } = Batch::parse(record);
        let min_rows = if i + 1 == records.len() { 1 } else { BATCH };
        if last < previous + min_rows
            || last > super::MAX_SEQ
            || end.checked_sub(offset).is_none_or(|n| n < min_rows)
        {
            return Ok(false);
        }
        previous = last;
        offset = end;
    }
    Ok(true)
}

#[derive(Default)]
pub(super) struct Builder {
    records: Vec<u8>,
    hasher: Sha256,
    rows: u64,
    end: u64,
}

impl Builder {
    pub(super) fn push(&mut self, seq: u64, line: &[u8]) {
        if self.records.len() >= MAX_BATCHES * RECORD {
            return;
        }
        self.hasher.update(line);
        self.rows += 1;
        self.end += line.len() as u64;
        if self.rows.is_multiple_of(BATCH) {
            self.flush(seq);
        }
    }

    fn flush(&mut self, seq: u64) {
        self.records.extend_from_slice(&seq.to_le_bytes());
        self.records.extend_from_slice(&self.end.to_le_bytes());
        self.records
            .extend_from_slice(&self.hasher.finalize_reset());
    }

    pub(super) fn publish(
        mut self,
        directory: &Path,
        report: &mut Report,
        cold: &File,
        hot: &File,
    ) -> Result<()> {
        if report.rows <= BATCH || report.rows != self.rows {
            return Ok(()); // Tiny or beyond the bounded table: keep the v1 path.
        }
        if !self.rows.is_multiple_of(BATCH) {
            self.flush(report.last_seq);
        }
        let mut bytes = Vec::with_capacity(HEADER + self.records.len());
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&source_tag(report, stamp(cold)?));
        bytes.extend_from_slice(&stamp(hot)?);
        bytes.extend_from_slice(&self.records);
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let dest = path(report, &hash);
        let mut temp = tempfile::Builder::new()
            .prefix(".archive-index-")
            .tempfile_in(directory)?;
        storage_write!("cold_index.write", temp, &bytes)?;
        storage_io!("cold_index.sync", temp.as_file().sync_all())?;
        match storage_publish!("cold_index.rename", temp, &dest) {
            Ok(_) => {}
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                let mut stored = Vec::new();
                open_regular_nofollow(&dest)?
                    .take(bytes.len() as u64 + 1)
                    .read_to_end(&mut stored)?;
                if stored != bytes {
                    return Err(StorageError::Invalid("timeline archive index collision"));
                }
            }
            Err(e) => return Err(e.error.into()),
        }
        report.version = super::INDEXED_VERSION;
        report.index_sha256 = Some(hash);
        #[cfg(test)]
        tests::crash_after_index_if_requested(directory);
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Batch {
    last: u64,
    end: u64,
    digest: Tag,
}

impl Batch {
    fn parse(record: &[u8; RECORD]) -> Self {
        Self {
            last: u64::from_le_bytes(record[..8].try_into().unwrap()),
            end: u64::from_le_bytes(record[8..16].try_into().unwrap()),
            digest: record[16..].try_into().unwrap(),
        }
    }
}

struct Overlap {
    chain: Chain,
    version: Tag,
    detached: bool,
}

struct Index {
    hash: String,
    source: Tag,
    sidecar: Tag,
    published_hot: Tag,
    // Same layout as a batch: last seq/offset plus the digest of the window
    // of index records, so refills never have to trust an unchecked offset.
    directory: Vec<Batch>,
}

#[derive(Default)]
struct Shard {
    tables: VecDeque<Arc<Index>>,
    windows: VecDeque<(Tag, Arc<[Batch]>)>,
    // One packed directory per shard, at most 8192 × 56 B. No frame data.
    packed: Option<(Tag, Arc<DurableArchive>)>,
    hot: Option<Overlap>,
    trimmed: Option<TrimProof>,
}

#[derive(Clone)]
struct TrimProof {
    id: String,
    token: String,
    version: Tag,
    archive: Arc<super::PinnedArchive>,
}

/// Eight directories of at most 64 fences and 56 windows per shard. Locks
/// cover only short lookups and LRU operations; no file I/O or JSON parsing.
#[derive(Default)]
pub(crate) struct ArchiveCache {
    shards: [Mutex<Shard>; SHARDS],
    hasher: RandomState,
    #[cfg(test)]
    pub(super) body_bytes: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub(super) cold_written: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    packed_loads: std::sync::atomic::AtomicUsize,
}

impl ArchiveCache {
    fn slot(&self, id: &str) -> std::sync::MutexGuard<'_, Shard> {
        self.segment_slot(id, 0)
    }

    // Every page checks every packed directory, even for a one-row query.
    // Spread one chain across the existing slots instead of evicting the
    // previous segment on each iteration. Position is NOT a validation key.
    fn segment_slot(&self, id: &str, position: usize) -> std::sync::MutexGuard<'_, Shard> {
        let start = self.hasher.hash_one(id) as usize % SHARDS;
        self.shards[(start + position) % SHARDS]
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn note_append(&self, path: &Path, before: &Metadata, after: &Metadata) {
        let Some(id) = path.file_stem().and_then(|name| name.to_str()) else {
            return;
        };
        let mut shard = self.slot(id);
        if let Some(hot) = &mut shard.hot
            && hot.chain.segments[0].agent_id == id
            && !hot.detached
            && hot.version == tag(before)
        {
            hot.version = tag(after);
        }
        if let Some(cut) = &mut shard.trimmed
            && cut.id == id
            && cut.version == tag(before)
        {
            cut.version = tag(after);
        }
    }

    /// Share one pinned cold chain per shard, even for short-lived writers.
    /// An external append invalidates the hot baseline proof, not immutable
    /// cold files. Never do I/O (including closing evicted FDs) under a lock.
    pub(super) fn trimmed(
        &self,
        path: &Path,
        chain: &Chain,
        cut: &super::trim::Receipt,
        hot: &File,
    ) -> Result<Arc<super::PinnedArchive>> {
        let id = &chain.segments[0].agent_id;
        let version = stamp(hot)?;
        let prior = self.slot(id).trimmed.clone();
        let archive = if let Some(proof) = prior
            && proof.id == *id
            && proof.token == cut.token
            && proof.archive.sources_unchanged()
        {
            if proof.version == version {
                crate::timeline_control::validate_trim_control(path)?;
                return Ok(proof.archive);
            }
            cut.verify(path, hot)?;
            proof.archive
        } else {
            cut.verify(path, hot)?;
            Arc::new(super::pin_trimmed(path, chain, hot)?)
        };
        if stamp(hot)? != version || !archive.sources_unchanged() {
            return Err(StorageError::Invalid(
                "trimmed sources changed during validation",
            ));
        }
        let proof = TrimProof {
            id: id.clone(),
            version,
            token: cut.token.clone(),
            archive: archive.clone(),
        };
        let evicted = self.slot(id).trimmed.replace(proof);
        drop(evicted);
        Ok(archive)
    }

    // Both the initial streaming validation and a single-window refill go
    // through this boundary. Exclude the 72-byte header from body accounting.
    fn read_records(&self, file: &mut impl Read, mut dst: &mut [u8]) -> std::io::Result<()> {
        while !dst.is_empty() {
            let n = file.read(dst)?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            #[cfg(test)]
            self.body_bytes
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
            dst = &mut dst[n..];
        }
        Ok(())
    }

    /// Bind the authenticated directory to the manifest bounds, path (including
    /// its digest), and the opened inode version. The caller rechecks this FD
    /// after reading the selected frames, which always verify their own bytes.
    fn packed_directory(
        &self,
        position: usize,
        report: &Report,
        file: &File,
        version: Tag,
    ) -> Result<Arc<DurableArchive>> {
        let key = source_tag(report, version);
        if let Some((_, hit)) = self
            .segment_slot(&report.agent_id, position)
            .packed
            .as_ref()
            .filter(|(tag, _)| *tag == key)
        {
            return Ok(Arc::clone(hit));
        }
        #[cfg(test)]
        self.packed_loads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let directory = Arc::new(DurableArchive::for_report(
            file,
            super::manifest::digest(report)?,
            report,
        )?);
        if stamp(file)? != version {
            return Err(StorageError::Invalid(
                "packed directory changed during lookup",
            ));
        }
        let old = self
            .segment_slot(&report.agent_id, position)
            .packed
            .replace((key, Arc::clone(&directory)));
        drop(old); // Release a potentially large directory outside the shard lock.
        Ok(directory)
    }

    fn load(&self, report: &Report, cold: &File) -> Option<(Arc<Index>, File)> {
        let hash = report.index_sha256.as_ref()?;
        let count = usize::try_from(report.rows.div_ceil(BATCH)).ok()?;
        if !(2..=MAX_BATCHES).contains(&count) {
            return None;
        }
        let mut file = open_regular_nofollow(&path(report, hash)).ok()?;
        let len = HEADER + count * RECORD;
        if file.metadata().ok()?.len() != len as u64 || cold.metadata().ok()?.len() != report.bytes
        {
            return None;
        }
        let source = source_tag(report, stamp(cold).ok()?);
        let sidecar = stamp(&file).ok()?;
        {
            let mut slot = self.slot(&report.agent_id);
            if let Some(n) = slot
                .tables
                .iter()
                .position(|hit| hit.hash == *hash && hit.source == source && hit.sidecar == sidecar)
            {
                let hit = slot.tables.remove(n).unwrap();
                slot.tables.push_front(hit.clone());
                return Some((hit, file));
            }
        }
        let mut header = [0; HEADER];
        file.read_exact(&mut header).ok()?;
        if &header[..8] != MAGIC || header[8..40] != source {
            return None;
        }
        let mut hasher = Sha256::new().chain_update(header);
        let mut directory = Vec::with_capacity(count.div_ceil(WINDOW));
        let (mut previous, mut offset) = (report.first_seq - 1, 0);
        let mut buffer = [0; WINDOW * RECORD];
        for first in (0..count).step_by(WINDOW) {
            let bytes = &mut buffer[..(count - first).min(WINDOW) * RECORD];
            self.read_records(&mut file, bytes).ok()?;
            hasher.update(&*bytes);
            for (i, record) in bytes.as_chunks::<RECORD>().0.iter().enumerate() {
                let Batch { last, end, .. } = Batch::parse(record);
                let rows = BATCH.min(report.rows - (first + i) as u64 * BATCH);
                if last < previous + rows
                    || last > report.last_seq
                    || end.checked_sub(offset).is_none_or(|len| len < rows)
                    || end > report.bytes
                {
                    return None;
                }
                previous = last;
                offset = end;
            }
            directory.push(Batch {
                last: previous,
                end: offset,
                digest: Sha256::digest(&*bytes).into(),
            });
        }
        if (previous, offset) != (report.last_seq, report.bytes)
            || format!("{:x}", hasher.finalize()) != *hash
            || stamp(&file).ok()? != sidecar
        {
            return None;
        }
        let index = Arc::new(Index {
            hash: hash.clone(),
            source,
            sidecar,
            directory,
            published_hot: header[40..HEADER].try_into().unwrap(),
        });
        let mut slot = self.slot(&report.agent_id);
        slot.tables.push_front(index.clone());
        slot.tables.truncate(super::MAX_SEGMENTS);
        Some((index, file))
    }

    fn window(
        &self,
        report: &Report,
        mut file: &File,
        index: &Index,
        n: usize,
    ) -> Result<Arc<[Batch]>> {
        let digest = index.directory[n].digest;
        {
            let mut slot = self.slot(&report.agent_id);
            if let Some(i) = slot.windows.iter().position(|(key, _)| key == &digest) {
                let hit = slot.windows.remove(i).unwrap();
                let records = hit.1.clone();
                slot.windows.push_front(hit);
                return Ok(records);
            }
        }
        let first = n * WINDOW;
        let count = (report.rows.div_ceil(BATCH) as usize - first).min(WINDOW);
        let mut buffer = [0; WINDOW * RECORD];
        let bytes = &mut buffer[..count * RECORD];
        file.seek(SeekFrom::Start((HEADER + first * RECORD) as u64))?;
        self.read_records(&mut file, bytes)?;
        if Sha256::digest(&*bytes)[..] != digest || stamp(file)? != index.sidecar {
            return Err(StorageError::Invalid(
                "invalid timeline archive index window",
            ));
        }
        let records: Arc<[Batch]> = bytes
            .as_chunks::<RECORD>()
            .0
            .iter()
            .map(Batch::parse)
            .collect();
        let mut slot = self.slot(&report.agent_id);
        slot.windows.push_front((digest, records.clone()));
        slot.windows.truncate(WINDOWS_PER_SHARD);
        Ok(records)
    }

    pub(super) fn page(&self, chain: &Chain, hot: Option<&File>, query: Query) -> Result<Page> {
        let id = &chain.segments[0].agent_id;
        let hot_stamp = hot.map(stamp).transpose()?;
        let mut page = Page::default();
        let mut sources = Vec::with_capacity(chain.segments.len());
        // Proof is generation-wide, selection is not. Check every file even
        // when the first segment alone can fill the page.
        for report in &chain.segments {
            let cold = open_regular_nofollow(&report.archive_path)?;
            let before = stamp(&cold)?;
            let table = self.load(report, &cold);
            sources.push((cold, before, table));
        }
        let mut verified_all = false;
        if let Some(version) = hot_stamp {
            let cached = self
                .slot(id)
                .hot
                .as_ref()
                .filter(|hit| hit.version == version && hit.chain == *chain)
                .map(|hit| hit.detached);
            if let Some(detached) = cached {
                page.detached = detached;
            } else if chain.version > super::INDEXED_VERSION
                || !sources[0]
                    .2
                    .as_ref()
                    .is_some_and(|(index, _)| index.published_hot == version)
            {
                // Index headers witness a single original prefix, never the
                // placement of independently produced segments in a new root.
                let mut ordinal = 0;
                let pinned = verify_overlap(chain, hot, |row| {
                    query.collect(&mut page.rows, row, ordinal);
                    ordinal += 1;
                })?;
                page.detached = pinned.detached();
                page.bytes = chain.bytes;
                verified_all = true;
            }
        }
        if !verified_all {
            let mut base = 0;
            for (position, (report, (cold, version, table))) in
                chain.segments.iter().zip(&sources).enumerate()
            {
                let request = query.for_segment(report, base, page.rows.len());
                base += report.rows;
                if report.is_packed() {
                    // The directory is mandatory, even if this segment does not
                    // contribute rows. Never fall back to treating frames as JSONL.
                    let directory = self.packed_directory(position, report, cold, *version)?;
                    if let Some(local) = request {
                        directory.page(cold, local, &mut page)?;
                    }
                    continue;
                }
                if let Some((index, sidecar)) = table {
                    let Some(local) = request else {
                        continue;
                    };
                    let checkpoint = page.rows.len();
                    if index
                        .select(self, report, cold, sidecar, local, &mut page)
                        .is_ok()
                    {
                        continue;
                    }
                    // A bad batch may already have yielded rows. Roll those
                    // back, but keep all failed-attempt physical read bytes.
                    page.rows.truncate(checkpoint);
                    let mut slot = self.slot(id);
                    slot.tables.retain(|item| !Arc::ptr_eq(item, index));
                    slot.windows
                        .retain(|(key, _)| !index.directory.iter().any(|d| d.digest == *key));
                }
                let mut ordinal = 0;
                super::verify(report, cold, |row, _| {
                    if let Some(local) = request {
                        local.collect(&mut page.rows, row, ordinal);
                    }
                    ordinal += 1;
                    Ok(())
                })?;
                page.bytes += report.bytes;
            }
        }
        for (cold, before, _) in sources {
            if stamp(&cold)? != before {
                return Err(StorageError::Invalid(
                    "timeline archive changed during lookup",
                ));
            }
        }
        if let Some(version) = hot_stamp {
            if hot.map(stamp).transpose()? != hot_stamp {
                return Err(StorageError::Invalid(
                    "timeline changed during archive lookup",
                ));
            }
            self.slot(id).hot = Some(Overlap {
                chain: chain.clone(),
                version,
                detached: page.detached,
            });
        }
        Ok(page)
    }
}

#[derive(Default)]
pub(super) struct Page {
    pub rows: Vec<TimelineRow>,
    pub bytes: u64,
    pub detached: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Query {
    Range { start: u64, limit: usize },
    Tail { skip: u64, limit: usize },
}

impl Query {
    fn for_segment(self, report: &Report, base: u64, collected: usize) -> Option<Self> {
        if collected >= self.limit() {
            return None;
        }
        match self {
            Self::Range { start, .. } => (start <= report.last_seq).then_some(self),
            Self::Tail { skip, limit } => (skip < base + report.rows).then_some(Self::Tail {
                skip: skip.saturating_sub(base),
                limit,
            }),
        }
    }

    pub(super) fn limit(self) -> usize {
        match self {
            Self::Range { limit, .. } | Self::Tail { limit, .. } => limit,
        }
    }
    pub(super) fn collect(self, rows: &mut Vec<TimelineRow>, row: TimelineRow, ordinal: u64) {
        let matches = match self {
            Self::Range { start, .. } => row.seq >= start,
            Self::Tail { skip, .. } => ordinal >= skip,
        };
        if matches && rows.len() < self.limit() {
            rows.push(row);
        }
    }
}

/// Count physical reads below buffering, including a failed batch's read-ahead.
struct Counted<'a> {
    file: &'a File,
    bytes: &'a mut u64,
}

impl Read for Counted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.file.read(buf)?;
        *self.bytes += n as u64;
        Ok(n)
    }
}

impl Index {
    fn select(
        &self,
        cache: &ArchiveCache,
        report: &Report,
        mut file: &File,
        sidecar: &File,
        query: Query,
        page: &mut Page,
    ) -> Result<()> {
        let start_window = match query {
            Query::Range { start, .. } => {
                self.directory.partition_point(|fence| fence.last < start)
            }
            Query::Tail { skip, .. } => (skip / BATCH) as usize / WINDOW,
        };
        let invalid = || StorageError::Invalid("invalid timeline archive batch");
        let mut line = Vec::new();
        for w in start_window..self.directory.len() {
            let batches = cache.window(report, sidecar, self, w)?;
            let first = match query {
                Query::Range { start, .. } => batches.partition_point(|batch| batch.last < start),
                Query::Tail { skip, .. } => ((skip / BATCH) as usize).saturating_sub(w * WINDOW),
            };
            // The previous window's terminal pair is already in the directory.
            let prev = if first != 0 {
                Some(&batches[first - 1])
            } else if w != 0 {
                Some(&self.directory[w - 1])
            } else {
                None
            };
            let (mut previous, mut offset) =
                prev.map_or((report.first_seq - 1, 0), |p| (p.last, p.end));
            let mut ordinal = (w * WINDOW + first) as u64 * BATCH;
            file.seek(SeekFrom::Start(offset))?;
            let mut input = Counted {
                file,
                bytes: &mut page.bytes,
            };
            for batch in &batches[first..] {
                let mut reader = BufReader::new((&mut input).take(batch.end - offset));
                let mut hasher = Sha256::new();
                for _ in 0..BATCH.min(report.rows - ordinal) {
                    if read_history_line(&mut reader, &mut line)? != Some(true) {
                        return Err(invalid());
                    }
                    let row: TimelineRow = serde_json::from_slice(&line).map_err(|_| invalid())?;
                    if row.seq <= previous || (ordinal == 0 && row.seq != report.first_seq) {
                        return Err(invalid());
                    }
                    previous = row.seq;
                    offset += line.len() as u64;
                    hasher.update(&line);
                    query.collect(&mut page.rows, row, ordinal);
                    ordinal += 1;
                }
                if offset != batch.end
                    || previous != batch.last
                    || hasher.finalize()[..] != batch.digest
                {
                    return Err(invalid());
                }
                if page.rows.len() == query.limit() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, io::Write};

    use crate::{TimelineArchiveReport, TimelineStore};

    fn fixture() -> (tempfile::TempDir, std::path::PathBuf, TimelineStore) {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("agent.jsonl");
        let mut hot = fs::File::create(&path).unwrap();
        for seq in 1..=257 {
            writeln!(hot, r#"{{"seq":{seq},"timestamp":"x","item":null}}"#).unwrap();
        }
        let store = TimelineStore::new(home.path());
        (home, path, store)
    }

    #[tokio::test]
    async fn trim_proof_survives_writer_drop_and_pages_but_not_cold_edits() {
        use std::sync::Arc;
        let (home, path, store) = fixture();
        let report = store
            .compact_compressed_archive("agent", 250)
            .await
            .unwrap();
        store.trim_archive_prefix("agent", 250).await.unwrap();
        let proof = || store.archives.slot("agent").trimmed.clone().unwrap();
        let entry = store
            .tail("agent", 1)
            .await
            .unwrap()
            .rows
            .pop()
            .unwrap()
            .entry;
        store.append("agent", entry.clone()).await.unwrap();
        let first = proof();
        assert_eq!(first.version, super::tag(&path.metadata().unwrap()));
        let rows = store.read_range("agent", 249, 10).await.unwrap();
        assert_eq!(rows.len(), 10);
        assert!(Arc::ptr_eq(&first.archive, &proof().archive));
        store.append("agent", entry.clone()).await.unwrap();
        let next = proof();
        assert_ne!(first.version, next.version);
        assert_eq!(next.version, super::tag(&path.metadata().unwrap()));
        assert!(Arc::ptr_eq(&first.archive, &next.archive));
        TimelineStore::new(home.path())
            .append("agent", entry.clone())
            .await
            .unwrap();
        store.append("agent", entry.clone()).await.unwrap();
        assert!(Arc::ptr_eq(&first.archive, &proof().archive));
        let content = fs::read(&report.archive_path).unwrap();
        let replacement = home.path().join("replacement");
        fs::write(&replacement, content).unwrap();
        fs::rename(replacement, &report.archive_path).unwrap();
        store.append("agent", entry.clone()).await.unwrap();
        assert!(!Arc::ptr_eq(&first.archive, &proof().archive));
        let mut hot = fs::read(&path).unwrap();
        let at = hot.iter().position(|&b| b == b'x').unwrap();
        hot[at] = b'y';
        fs::write(&path, &hot).unwrap();
        // A same-length edit in the same clock tick can retain the cached tag.
        fs::File::open(&path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH)
            .unwrap();
        assert_ne!(proof().version, super::tag(&path.metadata().unwrap()));
        assert!(store.read_range("agent", 249, 10).await.is_err());
        assert!(store.append("agent", entry).await.is_err());
        assert_eq!(fs::read(path).unwrap(), hot);
    }

    #[tokio::test]
    async fn packed_pages_reuse_the_first_directory_across_an_external_advance() {
        use std::sync::atomic::Ordering;
        let (home, _, reader) = fixture();
        let publisher = TimelineStore::new(home.path());
        publisher
            .compact_compressed_archive("agent", 128)
            .await
            .unwrap();
        publisher.trim_archive_prefix("agent", 128).await.unwrap();
        let loads = || reader.archives.packed_loads.load(Ordering::Relaxed);
        let rows = reader.read_range("agent", 127, 4).await.unwrap();
        assert!(rows.iter().map(|r| r.seq).eq(127..=130));
        assert_eq!(loads(), 1);

        // The old cold/hot seam becomes a cold/cold seam. The trim proof
        // must change, but the first directory still names the same bytes.
        publisher
            .advance_trimmed_archive("agent", 240)
            .await
            .unwrap();
        let page = reader.read_archive_range("agent", 127, 4).await.unwrap();
        assert!(page.iter().map(|r| r.seq).eq(127..=130));
        assert_eq!(loads(), 2);
        for start in [1, 200, 127, 239, 128, 240] {
            let rows = reader.read_range("agent", start, 4).await.unwrap();
            assert!(rows.iter().map(|r| r.seq).eq(start..start + 4));
        }
        let tail = reader.tail("agent", 132).await.unwrap();
        assert!(tail.rows.iter().map(|r| r.seq).eq(126..=257));
        assert_eq!(loads(), 2);
    }

    #[tokio::test]
    async fn packed_chain_reuses_all_eight_directories_and_rechecks_unselected_segments() {
        use std::sync::atomic::Ordering;
        let (home, hot, store) = fixture();
        let other = home.path().join("other.jsonl");
        fs::copy(&hot, &other).unwrap();
        let mut last = None;
        for id in ["agent", "other"] {
            store.compact_compressed_archive(id, 32).await.unwrap();
            store.trim_archive_prefix(id, 32).await.unwrap();
            for end in (64..=256).step_by(32) {
                let chain = store.advance_trimmed_archive(id, end).await.unwrap();
                if id == "agent" && end == 256 {
                    assert_eq!(chain.segments.len(), 8);
                    last = Some(chain.segments[7].archive_path.clone());
                }
            }
        }
        let loads = || store.archives.packed_loads.load(Ordering::Relaxed);
        let first = async |id: &str| {
            let page = store.read_archive_range(id, 1, 1).await.unwrap();
            assert_eq!(page[0].seq, 1);
        };
        first("agent").await;
        assert_eq!(loads(), 8);
        for start in [1, 31, 63, 127, 191, 255] {
            let rows = store.read_range("agent", start, 3).await.unwrap();
            assert!(rows.iter().map(|r| r.seq).eq(start..start + 3));
        }
        assert_eq!(loads(), 8);
        let path = last.unwrap();
        let replacement = home.path().join("replacement");
        fs::copy(&path, &replacement).unwrap();
        fs::rename(&replacement, &path).unwrap();
        first("agent").await;
        assert_eq!(loads(), 9);
        first("other").await; // Another eight-slot chain evicts every slot.
        first("agent").await;
        assert_eq!(loads(), 25);
        let mut bytes = fs::read(&path).unwrap();
        let offset = bytes.len() - 65;
        bytes[offset] ^= 1;
        fs::write(&replacement, bytes).unwrap();
        fs::rename(replacement, path).unwrap();
        assert!(store.read_archive_range("agent", 1, 1).await.is_err());
        assert_eq!(loads(), 26);
    }

    #[tokio::test]
    async fn packed_cache_reuses_only_the_same_bounds_and_file_version() {
        use std::sync::Arc;
        let (home, _, store) = fixture();
        let mut report = store
            .compact_compressed_archive("agent", 257)
            .await
            .unwrap();
        let current = || {
            store
                .archives
                .slot("agent")
                .packed
                .as_ref()
                .unwrap()
                .1
                .clone()
        };
        store.read_archive_range("agent", 128, 3).await.unwrap();
        let initial = current();
        store.read_archive_range("agent", 1, 1).await.unwrap();
        assert!(Arc::ptr_eq(&initial, &current()));
        let path = &report.archive_path;
        let file = fs::File::open(path).unwrap();
        let version = super::stamp(&file).unwrap();
        report.bytes -= 1;
        assert!(
            store
                .archives
                .packed_directory(0, &report, &file, version)
                .is_err()
        );
        let replacement = home.path().join("replacement");
        fs::copy(path, &replacement).unwrap();
        fs::rename(replacement, path).unwrap();
        store.read_archive_range("agent", 257, 1).await.unwrap();
        assert!(!Arc::ptr_eq(&initial, &current()));
        // Same size and mtime, different inode, invalid directory checksum.
        let mut changed = fs::read(path).unwrap();
        let index = changed.len() - 64 - 1;
        changed[index] ^= 1;
        let replacement = home.path().join("changed");
        fs::write(&replacement, changed).unwrap();
        fs::File::open(&replacement)
            .unwrap()
            .set_modified(fs::metadata(path).unwrap().modified().unwrap())
            .unwrap();
        fs::rename(replacement, path).unwrap();
        assert!(store.read_archive_range("agent", 1, 1).await.is_err());
    }

    #[tokio::test]
    async fn only_a_durable_local_append_advances_the_proven_hot_version() {
        let (home, path, store) = fixture();
        store.compact_archive("agent", 257).await.unwrap();
        store.read_range("agent", 2, 1).await.unwrap();
        let current = || {
            let slot = store.archives.slot("agent");
            let proof = slot.hot.as_ref().unwrap();
            !proof.detached && proof.version == super::tag(&fs::metadata(&path).unwrap())
        };
        let next = store
            .read_range("agent", 1, 1)
            .await
            .unwrap()
            .remove(0)
            .entry;
        let writer = store.clone().writer("agent").unwrap();
        assert!(current());
        writer
            .append_batch_if_head(vec![next.clone(); 2], 257)
            .await
            .unwrap();
        assert!(current());
        let other = TimelineStore::new(home.path());
        other.append("agent", next.clone()).await.unwrap();
        assert!(!current());
        writer
            .append_batch_if_head(vec![next.clone()], 260)
            .await
            .unwrap();
        assert!(
            !current(),
            "a local write cannot certify an external change"
        );
        assert_eq!(store.read_range("agent", 257, 10).await.unwrap().len(), 5);
        assert!(current());
        // A synced JSONL append followed by an acknowledgement failure must
        // not advance the proof, even if the new row survives reopening.
        let fault = path.with_extension("atomic-fault");
        fs::write(&fault, "before-rename").unwrap();
        assert!(writer.append_batch_if_head(vec![next], 261).await.is_err());
        fs::remove_file(fault).unwrap();
        assert!(!current());
        assert_eq!(store.read_range("agent", 257, 10).await.unwrap().len(), 6);
        assert!(current());
    }

    const CRASH_HOME: &str = "RP5C_INDEX_PUBLICATION_CHILD_HOME";

    pub(super) fn crash_after_index_if_requested(directory: &std::path::Path) {
        if std::env::var_os(CRASH_HOME).as_deref() == Some(directory.as_os_str()) {
            // SAFETY: SIGKILL targets only the test child publishing into its
            // parent-provided temporary directory. No unwinding or descriptor cleanup.
            unsafe { libc::raise(libc::SIGKILL) };
            panic!("SIGKILL returned");
        }
    }

    #[tokio::test]
    async fn sigkill_after_index_leaves_reusable_orphans_and_old_manifest() {
        use std::{
            collections::BTreeMap,
            os::unix::{fs::MetadataExt, process::ExitStatusExt},
            process::Command,
        };
        if let Some(home) = std::env::var_os(CRASH_HOME) {
            TimelineStore::new(home)
                .compact_archive("agent", 257)
                .await
                .unwrap();
            panic!("child published the manifest before crashing");
        }
        let (home, path, store) = fixture();
        store.compact_archive("agent", 129).await.unwrap();
        let old = fs::read(path.with_extension("archive.json")).unwrap();
        let hot = fs::read(&path).unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "timeline_archive::index::tests::sigkill_after_index_leaves_reusable_orphans_and_old_manifest"])
            .env(CRASH_HOME, home.path())
            .stdout(std::process::Stdio::null())
            .status().unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert_eq!(fs::read(path.with_extension("archive.json")).unwrap(), old);
        let files = || {
            fs::read_dir(home.path())
                .unwrap()
                .map(|e| e.unwrap())
                .filter(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .starts_with("agent.archive-")
                })
                .map(|e| (e.file_name(), e.metadata().unwrap().ino()))
                .collect::<BTreeMap<_, _>>()
        };
        let orphans = files();
        assert_eq!(orphans.len(), 4);
        let reopened = TimelineStore::new(home.path());
        assert_eq!(
            reopened
                .read_archive_range("agent", 129, 2)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(reopened.read_range("agent", 129, 2).await.unwrap().len(), 2);
        assert_eq!(
            reopened.compact_archive("agent", 257).await.unwrap().rows,
            257
        );
        assert_eq!(files(), orphans, "retry must not overwrite existing files");
        assert_eq!(fs::read(path).unwrap(), hot);
        assert_eq!(
            reopened.read_archive_range("agent", 257, 1).await.unwrap()[0].seq,
            257
        );
    }

    #[tokio::test]
    async fn indexed_publication_faults_leave_only_the_manifest_version_visible() {
        let (home, path, store) = fixture();
        let original = fs::read(&path).unwrap();
        let first = store.compact_archive("agent", 129).await.unwrap();
        let manifest = path.with_extension("archive.json");
        let fault = manifest.with_extension("atomic-fault");
        for phase in ["before-temp", "before-rename", "after-rename"] {
            fs::write(&fault, phase).unwrap();
            assert!(store.compact_archive("agent", 257).await.is_err());
            fs::remove_file(&fault).unwrap();
            let report: TimelineArchiveReport =
                serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
            if phase == "after-rename" {
                assert_eq!(report.rows, 257);
                assert_ne!(report.index_sha256, first.index_sha256);
            } else {
                assert_eq!(report, first);
            }
            assert!(super::path(&report, report.index_sha256.as_ref().unwrap()).is_file());
            let reader = TimelineStore::new(home.path());
            let rows = reader.read_archive_range("agent", 128, 200).await.unwrap();
            assert_eq!(rows.len() as u64, report.rows - 127);
            assert_eq!(rows.last().unwrap().seq, report.last_seq);
            assert_eq!(
                reader.read_range("agent", 128, 200).await.unwrap().len(),
                130
            );
            assert_eq!(fs::read(&path).unwrap(), original);
        }
        // A retry reuses the orphaned files, without depending on the previous cache.
        let retry = store.compact_archive("agent", 257).await.unwrap();
        fs::remove_file(path).unwrap();
        let tail = TimelineStore::new(home.path())
            .tail("agent", 1)
            .await
            .unwrap();
        assert_eq!(tail.rows[0].seq, 257);
        assert!(tail.bytes_read < retry.bytes);
    }
}

#[cfg(test)]
#[path = "timeline_archive_index_recovery_tests.rs"]
mod recovery_tests;
