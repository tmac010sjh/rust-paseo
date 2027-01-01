//! Explicit active-agent handles. Locks are released after each durable batch;
//! file descriptors and validated source/control versions live with the writer.
use std::{
    fs::{self, File, Metadata},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use fs2::FileExt;
use tokio::sync::Mutex;

use crate::{
    Result, StorageError, TimelineEntry, TimelineRow, TimelineSnapshot, TimelineStore, blocking,
    component,
    timeline::{open_history, row_bytes},
};

pub const TIMELINE_BATCH_ROWS: usize = 32;
const BATCH_BYTES: usize = 1024 * 1024;

#[cfg(test)]
#[path = "timeline_writer_tests.rs"]
mod tests;

#[derive(Clone)]
pub struct TimelineWriter {
    path: PathBuf,
    archives: Arc<crate::timeline_archive::ArchiveCache>,
    readers: Arc<crate::timeline_retirement::HotReaders>,
    local: Arc<Mutex<()>>,
    files: Arc<Mutex<Option<WriterFiles>>>,
}

pub(super) struct WriterFiles {
    transaction: File,
    cached: Option<Cached>,
    #[cfg(test)]
    reloads: usize,
    #[cfg(test)]
    syncs: usize,
    #[cfg(test)]
    fault_after_bytes: Option<usize>,
}

struct Cached {
    file: File,
    snapshot: TimelineSnapshot,
    index: crate::timeline_index::TimelineIndex,
    source: Stamp,
    control: Option<Stamp>,
    prompts: Option<Stamp>,
}

// Length alone cannot detect an atomic replacement or a same-length overwrite.
// Control updates are atomic renames; source writes also change mtime/ctime.
#[derive(Clone, PartialEq, Eq)]
struct Stamp {
    dev: u64,
    ino: u64,
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Stamp {
    fn of(metadata: &Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            len: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }

    fn at(path: &Path) -> Result<Option<Self>> {
        match fs::symlink_metadata(path) {
            Ok(metadata) => Ok(Some(Self::of(&metadata))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

struct Exclusive<'a>(&'a File);
impl<'a> Exclusive<'a> {
    fn lock(file: &'a File) -> Result<Self> {
        FileExt::lock_exclusive(file)?;
        Ok(Self(file))
    }
}
impl Drop for Exclusive<'_> {
    fn drop(&mut self) {
        let _ = FileExt::unlock(self.0);
    }
}

impl TimelineStore {
    /// Keep this handle for an active agent. Independently acquired handles
    /// still serialize with all store/control operations through txn.lock.
    pub fn writer(&self, agent_id: &str) -> Result<TimelineWriter> {
        component(agent_id)?;
        Ok(TimelineWriter {
            path: self.directory.join(format!("{agent_id}.jsonl")),
            archives: self.archives.clone(),
            readers: self.readers.clone(),
            local: self.locks.get(agent_id),
            files: self.writers.get(agent_id),
        })
    }
}

impl TimelineWriter {
    /// The returned snapshot pins exactly the successfully synced batch.
    /// A crash before acknowledgement may leave a complete prefix of the batch;
    /// this is group durability, not an all-or-nothing multi-row transaction.
    pub async fn append_batch_if_head(
        &self,
        entries: Vec<TimelineEntry>,
        expected_head: u64,
    ) -> Result<(Vec<TimelineRow>, TimelineSnapshot)> {
        self.append_batch(entries, Some(expected_head), None).await
    }

    /// Compare the control version as well as the logical head. A prompt
    /// identity update can change projection semantics without moving head.
    pub async fn append_batch_if_version(
        &self,
        entries: Vec<TimelineEntry>,
        expected_head: u64,
        expected_generation: u64,
    ) -> Result<(Vec<TimelineRow>, TimelineSnapshot)> {
        self.append_batch(entries, Some(expected_head), Some(expected_generation))
            .await
    }

    pub(super) async fn append_batch(
        &self,
        entries: Vec<TimelineEntry>,
        expected_head: Option<u64>,
        expected_generation: Option<u64>,
    ) -> Result<(Vec<TimelineRow>, TimelineSnapshot)> {
        Self::validate_batch(&entries)?;
        let local = self.local.clone().lock_owned().await;
        let mut files = self.files.clone().lock_owned().await;
        let writer = self.clone();
        blocking(move || {
            let _local = local;
            writer.append_locked(&mut files, entries, expected_head, expected_generation)
        })
        .await
    }

    /// For callers already on a blocking worker. Only a busy async lock
    /// returns None, with every entry intact for normal async admission.
    /// Some consumes the batch even on error: a failed sync can be ambiguous.
    pub fn try_append_batch_if_version_blocking(
        &self,
        entries: &mut Vec<TimelineEntry>,
        expected_head: u64,
        expected_generation: u64,
    ) -> Option<Result<(Vec<TimelineRow>, TimelineSnapshot)>> {
        let _local = self.local.try_lock().ok()?;
        let mut files = self.files.try_lock().ok()?;
        let entries = std::mem::take(entries);
        Some(Self::validate_batch(&entries).and_then(|()| {
            self.append_locked(
                &mut files,
                entries,
                Some(expected_head),
                Some(expected_generation),
            )
        }))
    }

    fn validate_batch(entries: &[TimelineEntry]) -> Result<()> {
        if entries.is_empty() || entries.len() > TIMELINE_BATCH_ROWS {
            return Err(StorageError::Invalid("invalid timeline batch size"));
        }
        for entry in entries {
            if ["seq", "timestamp", "item"]
                .iter()
                .any(|key| entry.extra.contains_key(*key))
            {
                return Err(StorageError::Invalid(
                    "timeline extras cannot override row fields",
                ));
            }
        }
        Ok(())
    }

    fn append_locked(
        &self,
        files: &mut Option<WriterFiles>,
        entries: Vec<TimelineEntry>,
        expected_head: Option<u64>,
        expected_generation: Option<u64>,
    ) -> Result<(Vec<TimelineRow>, TimelineSnapshot)> {
        if files.is_none() {
            *files = Some(WriterFiles {
                transaction: open_history(&self.path.with_extension("txn.lock"))?,
                cached: None,
                #[cfg(test)]
                reloads: 0,
                #[cfg(test)]
                syncs: 0,
                #[cfg(test)]
                fault_after_bytes: None,
            });
        }
        let files = files.as_mut().expect("initialized writer");
        let result = files.append(
            &self.path,
            &self.archives,
            &self.readers,
            entries,
            expected_head,
            expected_generation,
        );
        if result.is_err() {
            // Includes failed writes, failed sync and post-commit metadata
            // errors. Never reuse a speculative head or byte boundary.
            files.cached = None;
        }
        result
    }
}

fn encode_batch(head: u64, entries: Vec<TimelineEntry>) -> Result<(Vec<TimelineRow>, Vec<u8>)> {
    let batch_len = entries.len();
    let mut rows = Vec::with_capacity(batch_len);
    let mut bytes = Vec::new();
    for (offset, entry) in entries.into_iter().enumerate() {
        let seq = head
            .checked_add(offset as u64 + 1)
            .filter(|seq| *seq <= 9_007_199_254_740_991)
            .ok_or(StorageError::Invalid("timeline sequence overflow"))?;
        let row = TimelineRow { seq, entry };
        bytes.extend_from_slice(&row_bytes(&row)?);
        if bytes.len() > BATCH_BYTES && batch_len > 1 {
            return Err(StorageError::Invalid("timeline batch exceeds 1 MiB"));
        }
        rows.push(row);
    }
    Ok((rows, bytes))
}

impl WriterFiles {
    fn append(
        &mut self,
        path: &Path,
        archives: &crate::timeline_archive::ArchiveCache,
        readers: &crate::timeline_retirement::HotReaders,
        entries: Vec<TimelineEntry>,
        expected_head: Option<u64>,
        expected_generation: Option<u64>,
    ) -> Result<(Vec<TimelineRow>, TimelineSnapshot)> {
        let _transaction = Exclusive::lock(&self.transaction)?;
        // An interrupted prepare can leave *all* cached stamps unchanged.
        crate::timeline_archive::trim::recover(path)?;
        let control = Stamp::at(&path.with_extension("control.json"))?;
        // Before the first immutable identity generation, a confirmation can
        // replace prompts.json without changing either the log or control.
        let prompts = Stamp::at(&path.with_extension("prompts.json"))?;
        let source = Stamp::at(path)?;
        let mut entries = entries;
        let mut encoded = None;
        if !self.cached.as_ref().is_some_and(|cached| {
            Some(&cached.source) == source.as_ref()
                && cached.control == control
                && cached.prompts == prompts
                && cached
                    .snapshot
                    .archive
                    .as_ref()
                    .is_none_or(|a| a.sources_unchanged())
        }) {
            // Repair under txn.lock before redo or the writer snapshots history.
            // Ordinary tail reads stay suffix-only and never walk old history.
            let (floor, archive) = crate::timeline_archive::append_base(path, archives)?;
            let conditional = expected_head.is_some() || expected_generation.is_some();
            let preflight = |physical| {
                if physical < floor {
                    return Err(StorageError::Invalid(
                        "timeline head below archive before append",
                    ));
                }
                if !conditional {
                    return Ok(());
                }
                crate::timeline_control::preflight_append(
                    path,
                    physical,
                    expected_head,
                    expected_generation,
                )
            };
            let check =
                (conditional || floor != 0).then_some(&preflight as &dyn Fn(u64) -> Result<()>);
            crate::timeline::recover_history_checked(path, check)?;
            // recover may acquire the history lock itself for marker redo, so
            // it must precede acquiring our persistent history descriptor lock.
            let control = crate::timeline_control::recover(path)?;
            // Preflight an absent source before creating a JSONL directory
            // entry. Never unlink after a potentially ambiguous write.
            if source.is_none() && !path.try_exists()? {
                let head = crate::timeline_retirement::logical_head(&control, 0)?;
                encoded = Some(encode_batch(head, std::mem::take(&mut entries))?);
            }
            let file = open_history(path)?;
            let _history = Exclusive::lock(&file)?;
            let mut snapshot = crate::timeline_retirement::build_snapshot(
                path,
                control,
                Some(File::open(path)?),
                archive,
            )?;
            snapshot.share_hot(readers)?;
            let index = crate::timeline_index::ensure(path, &file)?.0;
            let source = Stamp::of(&file.metadata()?);
            let control = Stamp::at(&path.with_extension("control.json"))?;
            // Keep the first JSONL directory entry durable as well as its data.
            storage_io!(
                "append.dir",
                File::open(path.parent().expect("timeline directory"))?.sync_all()
            )?;
            drop(_history);
            self.cached = Some(Cached {
                file,
                snapshot,
                index,
                source,
                control,
                prompts,
            });
            #[cfg(test)]
            {
                self.reloads += 1;
            }
        }
        let cached = self.cached.as_mut().expect("validated source");
        let _history = Exclusive::lock(&cached.file)?;
        // Independent legacy users obey txn.lock; fail closed if a writer that
        // only uses the history flock changed bytes while we acquired it.
        let before = cached.file.metadata()?;
        if Stamp::of(&before) != cached.source {
            return Err(StorageError::Invalid(
                "timeline source changed before append",
            ));
        }
        if cached.snapshot.control.claude_rewind_redo.is_some() {
            return Err(StorageError::TimelineRewindPending);
        }
        let head = cached.snapshot.head;
        if expected_head.is_some_and(|expected| expected != head)
            || expected_generation
                .is_some_and(|expected| expected != cached.snapshot.control.generation)
        {
            return Err(StorageError::Invalid("timeline head changed before append"));
        }
        let (rows, bytes) = match encoded {
            Some((rows, bytes)) if rows[0].seq - 1 == head => (rows, bytes),
            Some(_) => {
                return Err(StorageError::Invalid(
                    "timeline changed before first append",
                ));
            }
            None => encode_batch(head, entries)?,
        };
        let complete_len = cached.snapshot.complete_len;
        let mut file = &cached.file;
        if cached.source.len != complete_len {
            file.set_len(complete_len)?;
        }
        file.seek(SeekFrom::Start(complete_len))?;
        #[cfg(test)]
        if let Some(count) = self.fault_after_bytes.take() {
            file.write_all(&bytes[..count.min(bytes.len())])?;
            return Err(std::io::Error::other("injected partial/ambiguous batch write").into());
        }
        let previous_len = cached.source.len;
        storage_write!("append.write", file, &bytes)?;
        storage_io!("append.sync", file.sync_data())?;
        crate::timeline::mark_history_verified(path, &cached.file)?;
        cached.index = crate::timeline_index::update_known_append(
            path,
            &cached.file,
            &cached.index,
            previous_len,
        )?;
        #[cfg(test)]
        {
            self.syncs += 1;
        }
        let after = file.metadata()?;
        cached.source = Stamp::of(&after);
        cached.snapshot.complete_len += bytes.len() as u64;
        if previous_len == complete_len && after.len() == cached.snapshot.complete_len {
            archives.note_append(path, &before, &after);
        }
        cached.snapshot.head = rows.last().expect("nonempty batch").seq;
        Ok((rows, cached.snapshot.clone()))
    }
}
