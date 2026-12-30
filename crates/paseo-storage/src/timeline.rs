use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Result, StorageError, blocking, component, index::KeyedLocks};

const CHUNK: usize = 8192;
pub(super) const MAX_ROW: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TimelineEntry {
    pub timestamp: String,
    pub item: Value,
    /// e.g. turnId, providerMessageId. Unknown protocol fields survive round trips.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TimelineRow {
    pub seq: u64,
    #[serde(flatten)]
    pub entry: TimelineEntry,
}

#[derive(Debug, Default)]
pub struct TailPage {
    /// Oldest to newest, matching the CLI's display order.
    pub rows: Vec<TimelineRow>,
    /// History bytes read, including cold verification when the hot suffix is short.
    pub bytes_read: u64,
    /// Complete hot-file byte boundary, excluding any partial suffix; zero if absent.
    pub complete_len: u64,
}

#[derive(Clone)]
pub struct TimelineStore {
    pub(super) directory: PathBuf,
    pub(super) archives: Arc<crate::timeline_archive::ArchiveCache>,
    pub(super) readers: Arc<crate::timeline_retirement::HotReaders>,
    pub(super) archive_cursor: Arc<std::sync::Mutex<Option<fs::ReadDir>>>,
    pub(super) locks: Arc<KeyedLocks>,
    pub(super) writers: Arc<KeyedLocks<Option<crate::timeline_writer::WriterFiles>>>,
}

impl TimelineStore {
    pub fn new(directory: impl AsRef<Path>) -> Self {
        Self {
            directory: directory.as_ref().to_path_buf(),
            archives: Arc::default(),
            readers: Arc::default(),
            archive_cursor: Arc::default(),
            locks: Arc::new(KeyedLocks::default()),
            writers: Arc::new(KeyedLocks::default()),
        }
    }

    pub async fn tail(&self, agent_id: &str, limit: usize) -> Result<TailPage> {
        component(agent_id)?;
        if limit == 0 {
            return Ok(TailPage::default());
        }
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        let guard = self.locks.get(agent_id).lock_owned().await;
        let cache = self.archives.clone();
        blocking(move || {
            let _guard = guard;
            let Some(_transaction) = crate::timeline_control::read_lock(&path)? else {
                return Ok(TailPage::default());
            };
            crate::timeline_archive::tail(&cache, &path, limit)
        })
        .await
    }

    pub async fn append(&self, agent_id: &str, entry: TimelineEntry) -> Result<TimelineRow> {
        self.append_inner(agent_id, entry, None).await
    }

    /// Return validated index coverage without retaining historical rows in
    /// memory. The first call may build the sidecar; later unchanged calls
    /// reuse its source-version stamp and offset batches without rescanning rows.
    pub async fn index_stats(&self, agent_id: &str) -> Result<crate::TimelineIndexStats> {
        component(agent_id)?;
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        if !path.exists() {
            return Ok(crate::TimelineIndexStats::default());
        }
        let guard = self.locks.get(agent_id).lock_owned().await;
        blocking(move || {
            let _guard = guard;
            let _transaction = crate::timeline_control::transaction_lock(&path, true)?;
            crate::timeline_archive::require_writable(&path)?;
            crate::timeline::recover_history(&path)?;
            crate::timeline_control::recover(&path)?;
            let file = File::open(&path)?;
            FileExt::lock_shared(&file)?;
            let (_, stats) = crate::timeline_index::ensure(&path, &file)?;
            Ok(stats)
        })
        .await
    }

    /// Read a physical sequence range using the validated offset sidecar and,
    /// when present, a verified archived cold prefix. The archive replaces the
    /// overlapping hot prefix; the hot suffix is read after its manifest bound.
    /// A legal retirement gap simply produces no row for the missing sequence.
    pub async fn read_range(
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
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        let directory = self.directory.clone();
        let id = agent_id.to_owned();
        let guard = self.locks.get(agent_id).lock_owned().await;
        let cache = self.archives.clone();
        blocking(move || {
            let _guard = guard;
            let Some(_transaction) = crate::timeline_control::read_lock(&path)? else {
                return Ok(Vec::new());
            };
            // The lock may have been held by a writer creating the first row.
            let page = crate::timeline_archive::read_rows(
                &cache,
                &directory,
                &id,
                start_seq,
                limit,
                Some(&path),
            )?;
            let mut rows = page.rows;
            let Some(hot_start) = page.hot_start.filter(|_| rows.len() < limit) else {
                return Ok(rows);
            };
            crate::timeline::recover_history(&path)?;
            crate::timeline_control::recover(&path)?;
            let file = File::open(&path)?;
            FileExt::lock_shared(&file)?;
            let (index, _) = crate::timeline_index::ensure(&path, &file)?;
            if rows.is_empty() {
                return crate::timeline_index::read_range(&file, &index, hot_start, limit);
            }
            let remaining = limit - rows.len();
            rows.extend(crate::timeline_index::read_range(
                &file, &index, hot_start, remaining,
            )?);
            Ok(rows)
        })
        .await
    }

    /// Commit a preflighted candidate only if its base logical version still
    /// owns the history. The comparison shares the same stable transaction lock
    /// as retirement and marker redo, including independent TimelineStore users.
    pub async fn append_if_head(
        &self,
        agent_id: &str,
        entry: TimelineEntry,
        expected_head: u64,
    ) -> Result<TimelineRow> {
        self.append_inner(agent_id, entry, Some(expected_head))
            .await
    }

    async fn append_inner(
        &self,
        agent_id: &str,
        entry: TimelineEntry,
        expected_head: Option<u64>,
    ) -> Result<TimelineRow> {
        let (mut rows, _) = self
            .writer(agent_id)?
            .append_batch(vec![entry], expected_head, None)
            .await?;
        Ok(rows.remove(0))
    }
}

pub(super) fn recover_history(path: &Path) -> Result<()> {
    recover_history_checked(path, None)
}

/// Validate the complete prefix before invoking a conditional append's compare.
/// A rejected comparison must not even truncate a crash suffix.
pub(super) fn recover_history_checked(
    path: &Path,
    preflight: Option<&dyn Fn(u64) -> Result<()>>,
) -> Result<()> {
    if !path.exists() {
        if let Some(check) = preflight {
            check(0)?;
        }
        return Ok(());
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(StorageError::Invalid(
            "timeline history is not a regular file",
        ));
    }
    FileExt::lock_exclusive(&file)?;
    let current_stamp = history_stamp(&file)?;
    let stamp_path = path.with_extension("integrity");
    let mut stored_stamp = String::new();
    let _ =
        File::open(&stamp_path).and_then(|file| file.take(512).read_to_string(&mut stored_stamp));
    if stored_stamp == current_stamp {
        if let Some(check) = preflight {
            let mut source = file.try_clone()?;
            let tail = read_tail(&mut source, 1)?;
            check(tail.rows.last().map_or(0, |row| row.seq))?;
        }
        return Ok(());
    }

    let mut good_len = 0u64;
    let mut last_seq = 0u64;
    let mut damaged_at = None;
    {
        let mut reader = BufReader::new(&file);
        let mut line = Vec::new();
        loop {
            let complete = match read_history_line(&mut reader, &mut line)? {
                None => break,
                Some(complete) => complete,
            };
            let end = good_len + line.len() as u64;
            if complete {
                line.pop();
            }
            let parsed = complete
                .then(|| serde_json::from_slice::<TimelineRow>(&line).ok())
                .flatten();
            if let Some(row) = parsed.filter(|row| {
                row.seq > last_seq && row.seq != 0 && row.seq <= 9_007_199_254_740_991
            }) {
                last_seq = row.seq;
                good_len = end;
            } else {
                damaged_at = Some(good_len);
                break;
            }
        }
    }

    if let Some(check) = preflight {
        check(last_seq)?;
    }
    if let Some(offset) = damaged_at {
        let original_len = file.metadata()?.len();
        let quarantine = create_quarantine(path)?;
        let mut suffix = file.try_clone()?;
        suffix.seek(SeekFrom::Start(offset))?;
        let mut suffix = suffix.take(original_len - offset);
        let mut quarantine = quarantine;
        std::io::copy(&mut suffix, &mut quarantine)?;
        quarantine.sync_all()?;
        if let Some(parent) = path.parent() {
            File::open(parent)?.sync_all()?;
        }
        file.set_len(offset)?;
        file.sync_all()?;
        if let Some(parent) = path.parent() {
            File::open(parent)?.sync_all()?;
        }
    }
    let stamp = history_stamp(&file)?;
    crate::write_file_atomic(&stamp_path, stamp.as_bytes())?;
    Ok(())
}

pub(super) fn read_history_line(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
) -> Result<Option<bool>> {
    line.clear();
    loop {
        let (take, newline) = {
            let buffer = reader.fill_buf()?;
            if buffer.is_empty() {
                return Ok((!line.is_empty()).then_some(false));
            }
            let take = buffer
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(buffer.len(), |position| position + 1);
            (take, buffer.get(take.wrapping_sub(1)) == Some(&b'\n'))
        };
        if line.len().saturating_add(take) > MAX_ROW + 1 {
            return Ok(Some(false));
        }
        line.extend_from_slice(&reader.fill_buf()?[..take]);
        reader.consume(take);
        if newline {
            return Ok(Some(true));
        }
    }
}

pub(super) fn mark_history_verified(path: &Path, file: &File) -> Result<()> {
    let stamp = history_stamp(file)?;
    // The JSONL is already synced. This exact-match hint is disposable:
    // after a crash a missing, stale, or torn hint only costs a locked rescan.
    // Keep atomic visibility for concurrent openers, but avoid two extra
    // durability barriers per event. Recovery itself still uses write_file_atomic.
    crate::atomic::publish_hint(&path.with_extension("integrity"), stamp.as_bytes())
}

pub(super) fn history_stamp(file: &File) -> Result<String> {
    Ok(metadata_stamp(&file.metadata()?))
}

pub(super) fn metadata_stamp(metadata: &fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    format!(
        "{}:{}:{}:{}:{}:{}:{}",
        metadata.dev(),
        metadata.ino(),
        metadata.len(),
        metadata.mtime(),
        metadata.mtime_nsec(),
        metadata.ctime(),
        metadata.ctime_nsec()
    )
}

fn create_quarantine(path: &Path) -> Result<File> {
    let name = path
        .file_name()
        .ok_or(StorageError::Invalid("invalid timeline path"))?
        .to_string_lossy();
    let temporary = tempfile::Builder::new()
        .prefix(&format!("{name}.corrupt."))
        .tempfile_in(
            path.parent()
                .ok_or(StorageError::Invalid("invalid timeline directory"))?,
        )?;
    let (file, _) = temporary.keep().map_err(|error| error.error)?;
    Ok(file)
}

pub(super) fn open_history(path: &Path) -> Result<File> {
    fs::create_dir_all(path.parent().unwrap())?;
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}

pub(super) fn row_bytes(row: &TimelineRow) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(row)?;
    if bytes.len() > MAX_ROW {
        return Err(StorageError::Invalid("timeline row exceeds 4 MiB"));
    }
    bytes.push(b'\n');
    Ok(bytes)
}

pub(super) fn write_row(file: &mut File, complete_len: u64, row: &TimelineRow) -> Result<()> {
    let bytes = row_bytes(row)?;
    // A process killed during append may leave an incomplete final record.
    file.set_len(complete_len)?;
    file.seek(SeekFrom::Start(complete_len))?;
    file.write_all(&bytes)?;
    file.sync_data()?;
    Ok(())
}

pub(super) fn read_tail(file: &mut File, limit: usize) -> Result<TailPage> {
    let mut page = TailPage::default();
    let mut position = file.metadata()?.len();
    let mut skipping_suffix = true;
    let mut suffix_bytes = 0;
    let mut reversed_line = Vec::new();
    let mut buffer = [0u8; CHUNK];
    while position > 0 && page.rows.len() < limit {
        let count = usize::try_from(position.min(CHUNK as u64)).unwrap();
        position -= count as u64;
        file.seek(SeekFrom::Start(position))?;
        file.read_exact(&mut buffer[..count])?;
        page.bytes_read += count as u64;
        for offset in (0..count).rev() {
            let byte = buffer[offset];
            if skipping_suffix {
                if byte == b'\n' {
                    skipping_suffix = false;
                    page.complete_len = position + offset as u64 + 1;
                } else {
                    suffix_bytes += 1;
                    if suffix_bytes > MAX_ROW {
                        return Err(StorageError::Invalid("timeline row exceeds 4 MiB"));
                    }
                }
            } else if byte == b'\n' {
                if !reversed_line.is_empty() {
                    push_line(&mut page, &mut reversed_line)?;
                    if page.rows.len() == limit {
                        break;
                    }
                }
            } else {
                reversed_line.push(byte);
                if reversed_line.len() > MAX_ROW {
                    return Err(StorageError::Invalid("timeline row exceeds 4 MiB"));
                }
            }
        }
    }
    if page.rows.len() < limit && !reversed_line.is_empty() {
        push_line(&mut page, &mut reversed_line)?;
    }
    page.rows.reverse();
    Ok(page)
}

fn push_line(page: &mut TailPage, reversed: &mut Vec<u8>) -> Result<()> {
    reversed.reverse();
    let row: TimelineRow = serde_json::from_slice(reversed)
        .map_err(|_| StorageError::Invalid("invalid timeline tail row"))?;
    if row.seq == 0 {
        return Err(StorageError::Invalid("timeline sequence starts at one"));
    }
    page.rows.push(row);
    reversed.clear();
    Ok(())
}

#[cfg(test)]
#[path = "timeline_tail_boundary_tests.rs"]
mod boundary_tests;
