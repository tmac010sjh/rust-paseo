use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Result, StorageError, blocking, component, index::KeyedLocks};

const CHUNK: usize = 8192;
const MAX_ROW: usize = 4 * 1024 * 1024;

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
    /// Actual file bytes read, for verifying that tail does not load history.
    pub bytes_read: u64,
    /// End of the last newline-terminated record (any partial suffix is excluded).
    pub complete_len: u64,
}

#[derive(Clone)]
pub struct TimelineStore {
    pub(super) directory: PathBuf,
    pub(super) locks: Arc<KeyedLocks>,
    pub(super) writers: Arc<KeyedLocks<Option<crate::timeline_writer::WriterFiles>>>,
}

impl TimelineStore {
    pub fn new(directory: impl AsRef<Path>) -> Self {
        Self {
            directory: directory.as_ref().to_path_buf(),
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
        blocking(move || {
            let _guard = guard;
            let _transaction = crate::timeline_control::transaction_lock(&path, false)?;
            crate::timeline_control::recover(&path)?;
            let mut file = match File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(TailPage::default());
                }
                Err(error) => return Err(error.into()),
            };
            FileExt::lock_shared(&file)?;
            read_tail(&mut file, limit)
        })
        .await
    }

    pub async fn append(&self, agent_id: &str, entry: TimelineEntry) -> Result<TimelineRow> {
        self.append_inner(agent_id, entry, None).await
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
    let row: TimelineRow = serde_json::from_slice(reversed)?;
    if row.seq == 0 {
        return Err(StorageError::Invalid("timeline sequence starts at one"));
    }
    page.rows.push(row);
    reversed.clear();
    Ok(())
}
