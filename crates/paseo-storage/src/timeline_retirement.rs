//! Ordered union of source rows and durable control retirements. A snapshot pins
//! the control manifest, archive and hot inodes, and byte boundaries together.
use crate::{
    Result, StorageError, TimelineControl, TimelineRow, TimelineStore, blocking, component,
    timeline_archive::PinnedArchive,
    timeline_reduce::{Projection, Selection},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufReader, Read},
    sync::Arc,
};

#[cfg(test)]
#[path = "timeline_page_tests.rs"]
mod page_tests;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelineRetirement {
    pub seq: u64,
    pub retire_from_seq: u64,
    pub applied_after_seq: u64,
    pub intent_id: String,
}

/// Merge context retained ahead of the requested page during a bounded replay.
/// It covers whole-turn expansion and tool/plugin anchor updates that may
/// re-open a row just before the window.
const PAGE_CONTEXT_ROWS: usize = 64;

#[derive(Clone, Debug)]
pub struct TimelineSnapshot {
    pub control: TimelineControl,
    pub head: u64,
    /// Complete bytes in the hot file only; also the writer append position.
    pub complete_len: u64,
    pub children: Arc<crate::TimelineChildren>,
    pub(super) identities: Arc<crate::timeline_identities::Identities>,
    file: Option<Arc<File>>,
    pub(super) archive: Option<Arc<PinnedArchive>>,
}

struct Prefix<'a> {
    file: Option<&'a File>,
    packed: Option<crate::timeline_archive::PackedReader<'a>>,
    offset: u64,
    end: u64,
    integrity: Option<(Sha256, [u8; 32])>,
}
impl Read for Prefix<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        use std::os::unix::fs::FileExt;
        let Some(file) = self.file else {
            return Ok(0);
        };
        let remaining = self.end.checked_sub(self.offset).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid timeline snapshot boundary",
            )
        })?;
        let size = remaining.min(bytes.len() as u64) as usize;
        if size == 0 {
            return Ok(0);
        }
        let read = match &mut self.packed {
            Some(reader) => reader.read(&mut bytes[..size])?,
            None => file.read_at(&mut bytes[..size], self.offset)?,
        };
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "snapshot source prefix disappeared",
            ));
        }
        self.offset += read as u64;
        // Hash the exact bytes delivered to this scan. Checking a timestamp or
        // reopening the path cannot detect an edit restored during the scan.
        if let Some((hasher, expected)) = &mut self.integrity {
            hasher.update(&bytes[..read]);
            if self.offset == self.end {
                let complete = match &self.packed {
                    Some(reader) => reader.complete()?,
                    None => file.metadata()?.len() == self.end,
                };
                if !complete || hasher.finalize_reset()[..] != *expected {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "pinned timeline archive changed",
                    ));
                }
            }
        }
        Ok(read)
    }
}
/// A short read (including the last buffer from one segment) is not EOF
/// for the logical cold stream. Each scan owns its own offsets and hashers.
struct ColdCursor<'a> {
    remaining: std::slice::Iter<'a, crate::timeline_archive::PinnedSegment>,
    current: Option<Prefix<'a>>,
}

pub(super) fn cold_reader(segments: &[crate::timeline_archive::PinnedSegment]) -> impl Read + '_ {
    ColdCursor {
        remaining: segments.iter(),
        current: None,
    }
}

impl Read for ColdCursor<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some(prefix) = &mut self.current {
                let count = prefix.read(buf)?;
                if count != 0 {
                    return Ok(count);
                }
            }
            let Some(segment) = self.remaining.next() else {
                return Ok(0);
            };
            self.current = Some(Prefix {
                file: Some(&segment.file),
                packed: segment.packed_reader()?,
                offset: 0,
                end: segment.bytes,
                integrity: Some((Sha256::new(), segment.digest)),
            });
        }
    }
}

pub(super) type HotReaders = crate::index::ShardedIndex<std::sync::Weak<File>>;

impl TimelineSnapshot {
    // Only coalesce read-only descriptors *after* validating the newly
    // opened source and its own byte boundary. Prefix uses positional I/O.
    // The caller holds the store's per-agent mutex, never an index guard.
    pub(super) fn share_hot(&mut self, readers: &HotReaders) -> Result<()> {
        use std::os::unix::fs::MetadataExt;
        if let Some(file) = self.file.as_mut() {
            let metadata = file.metadata()?;
            let key = format!("{}:{}", metadata.dev(), metadata.ino());
            if let Some(shared) = readers.get(&key).and_then(|entry| entry.upgrade()) {
                *file = shared;
            } else {
                readers.insert_weak(key, file);
            }
        }
        Ok(())
    }

    pub fn open(path: &std::path::Path) -> Result<Self> {
        let Some(_lock) = crate::timeline_control::read_lock(path)? else {
            let control = TimelineControl::default();
            let parent = path
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or(StorageError::Invalid("invalid timeline path"))?;
            return Ok(Self {
                children: crate::timeline_children::load(path, &control, parent)?,
                control,
                identities: Arc::default(),
                head: 0,
                complete_len: 0,
                file: None,
                archive: None,
            });
        };
        let pinned = crate::timeline_archive::pin(path)?;
        let detached = pinned
            .as_ref()
            .is_some_and(|(archive, _)| archive.read_only());
        let control = crate::timeline_control::read_locked(path, detached)?;
        match pinned {
            Some((archive, hot)) => build_snapshot(path, control, hot, Some(Arc::new(archive))),
            None => snapshot_locked(path, control),
        }
    }
    /// Strict seq merge: source gaps are valid only with a retirement witness.
    pub fn replay(&self, provider: String) -> Result<Projection> {
        let mut projection = Projection::new(provider);
        let mut retirement = self.control.retirements.iter().peekable();
        self.scan(|row| {
            while retirement.peek().is_some_and(|event| event.seq < row.seq) {
                projection.retire(retirement.next().unwrap())?;
            }
            projection.append(row)?;
            Ok(())
        })?;
        for event in retirement {
            projection.retire(event)?;
        }
        if projection.head() != self.head {
            return Err(StorageError::Invalid("snapshot manifest head mismatch"));
        }
        Ok(projection)
    }
    /// Replay a page from a pinned snapshot without retaining an unbounded
    /// history. Tail reads can evict old rows as the scan advances; cursor-based
    /// reads must preserve their requested historical window, so they rely on
    /// Projection's fixed cold-row ceiling instead of tail eviction.
    ///
    /// The merge rules still see every committed row in order, so entries keep
    /// their exact projected identity and coverage. A tail's resident working
    /// set follows its requested limit plus merge context. Cursor pages may
    /// retain up to the projection's configured cold-row ceiling while the
    /// requested window is replayed. `Projection::append` folds older history
    /// beyond that ceiling while keeping source coverage.
    pub fn replay_page(
        &self,
        provider: String,
        direction: &str,
        cursor: Option<u64>,
        limit: usize,
        whole_turns: bool,
        budget: usize,
    ) -> Result<Selection> {
        // Merge context must cover whole-turn expansion and tool/plugin anchor
        // updates that may re-open a slightly older row.
        let keep = if limit == 0 || limit == usize::MAX {
            usize::MAX
        } else {
            limit.saturating_add(PAGE_CONTEXT_ROWS)
        };
        let rolling_tail = direction == "tail" && !whole_turns && keep != usize::MAX;
        let mut projection = Projection::new(provider);
        let mut before_cursor = (direction == "before" && !whole_turns)
            .then_some(cursor)
            .flatten();
        // On a forward read, freeze the requested prefix once enough new
        // anchors are present. Still validate *every* later row and retirement
        // against it: a late identity merge must not yield a stale page.
        let mut after_rows = 0usize;
        let mut retirement = self.control.retirements.iter().peekable();
        self.scan(|row| {
            while retirement.peek().is_some_and(|event| event.seq < row.seq) {
                let event = retirement.next().unwrap();
                if before_cursor
                    .is_some_and(|cursor| event.seq >= cursor && event.retire_from_seq < cursor)
                {
                    return Err(StorageError::Invalid(
                        "timeline page requires post-cursor retirement replay",
                    ));
                }
                if before_cursor.is_none_or(|cursor| event.seq < cursor) {
                    projection.retire(event)?;
                }
            }
            if before_cursor.is_some_and(|cursor| row.seq >= cursor) {
                // Later events may rewrite a page row through merge/identity
                // semantics. Ask the projection's own reducer rules against the
                // captured prefix so independent messages remain readable.
                if projection.would_merge(row)? {
                    return Err(StorageError::Invalid(
                        "timeline page requires post-cursor merge replay",
                    ));
                }
                return Ok(());
            }
            let previous = projection.size() as u64 + projection.folded_rows();
            projection.append(row)?;
            if direction == "after"
                && row.seq > cursor.unwrap_or(0)
                && projection.size() as u64 + projection.folded_rows() > previous
            {
                after_rows += 1;
                if after_rows >= keep {
                    before_cursor = Some(row.seq + 1);
                }
            }
            if rolling_tail && projection.size() > keep.saturating_mul(2) {
                projection.discard_oldest(projection.size().saturating_sub(keep));
            }
            Ok(())
        })?;
        for event in retirement {
            if before_cursor
                .is_some_and(|cursor| event.seq >= cursor && event.retire_from_seq < cursor)
            {
                return Err(StorageError::Invalid(
                    "timeline page requires post-cursor retirement replay",
                ));
            }
            if before_cursor.is_none_or(|cursor| event.seq < cursor) {
                projection.retire(event)?;
            }
        }
        if before_cursor.is_none() && projection.head() != self.head {
            return Err(StorageError::Invalid("snapshot manifest head mismatch"));
        }
        projection.select(direction, cursor, limit, whole_turns, self.head, budget)
    }

    pub fn scan(&self, mut consume: impl FnMut(&TimelineRow) -> Result<()>) -> Result<()> {
        self.scan_pair(|_, row| consume(row))
    }
    pub(super) fn scan_pair(
        &self,
        mut consume: impl FnMut(&TimelineRow, &TimelineRow) -> Result<()>,
    ) -> Result<()> {
        self.scan_source(|raw, row, _| consume(raw, row))
    }

    /// Deliver the exact physical line alongside both projections. Maintenance
    /// must never reserialize overlayed rows or normalize original line endings.
    pub(super) fn scan_source(
        &self,
        mut consume: impl FnMut(&TimelineRow, &TimelineRow, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if self.file.is_none() && self.archive.is_none() {
            if self.head != 0
                || !self.identities.bindings.is_empty()
                || !self.identities.overlays.is_empty()
            {
                return Err(StorageError::Invalid("retirement source frontier missing"));
            }
            return Ok(());
        }
        let mut logical = 0;
        let mut confirmed = 0;
        let mut overlaid = 0;
        let mut batches = crate::timeline_prompts::BatchValidator::new(&self.identities.bindings)?;
        let mut overlay_batches =
            crate::timeline_prompts::BatchValidator::new(&self.identities.bindings)?;
        let mut source = 0;
        let mut retirements = self.control.retirements.iter().peekable();
        // One stream keeps retirement witnesses, prompt batches and identity
        // overlays continuous across the seam. No cursor is shared by clones.
        let cold = cold_reader(
            self.archive
                .as_ref()
                .map_or(&[][..], |a| a.segments.as_slice()),
        );
        let hot = Prefix {
            file: self.file.as_deref(),
            packed: None,
            offset: self
                .archive
                .as_ref()
                .map_or(0, |archive| archive.hot_offset),
            end: self.complete_len,
            integrity: None,
        };
        let mut reader = BufReader::new(cold.chain(hot));
        let mut line = Vec::new();
        while let Some(complete) = crate::timeline::read_history_line(&mut reader, &mut line)? {
            if !complete {
                return Err(StorageError::Invalid("invalid snapshot source record"));
            }
            let raw: TimelineRow = serde_json::from_slice(&line)
                .map_err(|_| StorageError::Invalid("invalid snapshot source row"))?;
            let mut row = if self.identities.bindings.contains_key(&raw.seq)
                || self.identities.overlays.contains_key(&raw.seq)
            {
                std::borrow::Cow::Owned(raw.clone())
            } else {
                std::borrow::Cow::Borrowed(&raw)
            };
            // Rows with no identity metadata keep their original payload borrow;
            // long assistant/tool bodies must not be cloned during every scan.
            if let std::borrow::Cow::Owned(row) = &mut row {
                confirmed += usize::from(crate::timeline_prompts::apply(
                    &self.identities.bindings,
                    row,
                )?);
                batches.observe(row)?;
                overlaid += usize::from(crate::timeline_identities::apply(
                    &self.identities,
                    &raw,
                    row,
                )?);
            } else {
                if row.entry.extra.contains_key("providerPromptBatchStartSeq") {
                    return Err(StorageError::Invalid(
                        "batch identity must come from sidecar",
                    ));
                }
                batches.observe(&row)?;
            }
            overlay_batches.observe(&row)?;
            while retirements.peek().is_some_and(|event| event.seq < row.seq) {
                let event = retirements.next().unwrap();
                if event.seq != logical + 1 || event.applied_after_seq != source {
                    return Err(StorageError::Invalid(
                        "retirement does not witness source gap",
                    ));
                }
                logical = event.seq;
            }
            if row.seq != logical + 1 || row.seq > 9_007_199_254_740_991 {
                return Err(StorageError::Invalid("unwitnessed timeline source gap"));
            }
            logical = row.seq;
            source = row.seq;
            consume(&raw, &row, &line)?;
        }
        for event in retirements {
            if event.seq != logical + 1 || event.applied_after_seq != source {
                return Err(StorageError::Invalid(
                    "retirement does not witness source gap",
                ));
            }
            logical = event.seq;
        }
        if logical != self.head
            || confirmed != self.identities.bindings.len()
            || overlaid != self.identities.overlays.len()
        {
            return Err(StorageError::Invalid("snapshot identity or head mismatch"));
        }
        Ok(())
    }
}

impl TimelineStore {
    pub async fn snapshot(&self, agent_id: &str) -> Result<TimelineSnapshot> {
        component(agent_id)?;
        let guard = self.locks.get(agent_id).lock_owned().await;
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        let readers = self.readers.clone();
        blocking(move || {
            let _guard = guard;
            let mut snapshot = TimelineSnapshot::open(&path)?;
            snapshot.share_hot(&readers)?;
            Ok(snapshot)
        })
        .await
    }

    /// The control rename commits a distinct logical event even when source
    /// bytes have not moved since the preceding retirement. Wrong IDs are no-ops.
    pub async fn complete_rewind(
        &self,
        agent_id: &str,
        intent_id: &str,
    ) -> Result<Option<TimelineRetirement>> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            let Some(intent) = control
                .head
                .rewind
                .as_ref()
                .filter(|intent| intent.id == intent_id)
                .cloned()
            else {
                return Ok(None);
            };
            let snapshot = snapshot_locked(path, control.head.clone())?;
            let mut projection = snapshot.replay("unknown".into())?;
            let from = if let Some(redo) = &control.head.claude_rewind_redo {
                if redo.source_head != snapshot.head {
                    return Err(StorageError::Invalid("Claude rewind source head changed"));
                }
                redo.retire_from_seq
            } else {
                crate::timeline_rewind::resolve_active(&intent, &projection)?
            };
            let event = TimelineRetirement {
                seq: snapshot
                    .head
                    .checked_add(1)
                    .filter(|seq| *seq <= 9_007_199_254_740_991)
                    .ok_or(StorageError::Invalid("timeline sequence exhausted"))?,
                retire_from_seq: from,
                applied_after_seq: projection.source_frontier(),
                intent_id,
            };
            let tools = projection.retiring_tools(from);
            projection.retire(&event)?;
            let mut children = (*snapshot.children).clone();
            if !children.retire(event.seq, &tools).is_empty() {
                control.head.children = Some(crate::timeline_children::prepare(
                    path,
                    control
                        .head
                        .generation
                        .checked_add(1)
                        .ok_or(StorageError::Invalid(
                            "timeline control generation overflow",
                        ))?,
                    path.file_stem()
                        .and_then(|s| s.to_str())
                        .ok_or(StorageError::Invalid("invalid timeline path"))?,
                    &mut children,
                )?);
            }
            control.head.retirements.push(event.clone());
            control.head.rewind = None;
            control.head.claude_rewind_redo = None;
            // Reservation/cut already kept a completion reserve. Spending it
            // must remain possible even when there is no room to reserve the
            // *next* operation. save still enforces the hard control limit.
            crate::timeline_control::save(path, &mut control)?;
            Ok(Some(event))
        })
        .await
    }
}

pub(super) fn snapshot_locked(
    path: &std::path::Path,
    control: TimelineControl,
) -> Result<TimelineSnapshot> {
    // Control operations must replay across the seam after a cut. Ordinary
    // writers with a full hot file never need to validate the whole archive.
    if crate::timeline_archive::trim::active(path)?.is_some() {
        let (archive, hot) = crate::timeline_archive::pin(path)?
            .ok_or(StorageError::Invalid("missing trimmed timeline archive"))?;
        return build_snapshot(path, control, hot, Some(Arc::new(archive)));
    }
    let file = match File::open(path) {
        Ok(file) => Some(file),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    build_snapshot(path, control, file, None)
}

pub(super) fn build_snapshot(
    path: &std::path::Path,
    control: TimelineControl,
    mut file: Option<File>,
    archive: Option<Arc<PinnedArchive>>,
) -> Result<TimelineSnapshot> {
    let identities = crate::timeline_identities::load(path, &control)?;
    let parent = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or(StorageError::Invalid("invalid timeline path"))?;
    let children = crate::timeline_children::load(path, &control, parent)?;
    let tail = match &mut file {
        Some(file) => crate::timeline::read_tail(file, 1)?,
        None => crate::TailPage::default(),
    };
    let physical = tail
        .rows
        .last()
        .map_or_else(|| archive.as_ref().map_or(0, |p| p.last_seq), |row| row.seq);
    let head = if file.is_none() && archive.is_none() {
        control.retirements.last().map_or(0, |r| r.seq)
    } else {
        logical_head(&control, physical)?
    };
    // A valid prefix is not a snapshot of a later control generation if the
    // provider marker or rewind target lives in a lost suffix.
    if archive.is_some()
        && (control.active_segment_start_seq > physical
            || control
                .rewind
                .as_ref()
                .is_some_and(|intent| intent.target_seq > physical)
            || control
                .claude_rewind_redo
                .as_ref()
                .is_some_and(|redo| redo.source_head != head))
    {
        return Err(StorageError::Invalid(
            "timeline control beyond archived history",
        ));
    }
    Ok(TimelineSnapshot {
        control,
        head,
        complete_len: tail.complete_len,
        identities,
        children,
        file: file.map(Arc::new),
        archive,
    })
}

pub(super) fn logical_head(control: &TimelineControl, physical: u64) -> Result<u64> {
    let retirement = control.retirements.last().map_or(0, |r| r.seq);
    if control
        .retirements
        .last()
        .is_some_and(|r| r.applied_after_seq > physical)
    {
        return Err(StorageError::Invalid("retirement source frontier missing"));
    }
    Ok(physical.max(retirement))
}

#[cfg(test)]
mod retirement_commit_faults {
    use super::*;
    use serde_json::json;
    #[tokio::test]
    async fn three_atomic_commit_faults_preserve_intent_or_recover_exactly_one_fact() {
        for phase in ["before-temp", "before-rename", "after-rename"] {
            let home = tempfile::tempdir().unwrap();
            let store = TimelineStore::new(home.path());
            store.append("agent",serde_json::from_value(json!({"timestamp":"offline","provider":"pi","item":{"type":"user_message","messageId":"target","text":"target"}})).unwrap()).await.unwrap();
            store
                .begin_rewind("agent", "intent", "target")
                .await
                .unwrap();
            store
                .record_rewind_cut("agent", "intent", crate::TimelineRewindCut::AtTarget {})
                .await
                .unwrap();
            let history = std::fs::read(home.path().join("agent.jsonl")).unwrap();
            let fault = home.path().join("agent.control.atomic-fault");
            std::fs::write(&fault, phase).unwrap();
            assert!(store.complete_rewind("agent", "intent").await.is_err());
            std::fs::remove_file(fault).unwrap();
            let reopened = TimelineStore::new(home.path());
            let snapshot = reopened.snapshot("agent").await.unwrap();
            if phase == "after-rename" {
                assert_eq!(snapshot.head, 2);
                assert!(snapshot.control.rewind.is_none());
                assert!(
                    reopened
                        .complete_rewind("agent", "intent")
                        .await
                        .unwrap()
                        .is_none()
                );
            } else {
                assert_eq!(snapshot.head, 1);
                assert!(snapshot.control.rewind.as_ref().unwrap().cut.is_some());
                assert_eq!(
                    reopened
                        .complete_rewind("agent", "intent")
                        .await
                        .unwrap()
                        .unwrap()
                        .seq,
                    2
                );
            }
            assert_eq!(
                std::fs::read(home.path().join("agent.jsonl")).unwrap(),
                history
            );
            assert_eq!(
                reopened
                    .snapshot("agent")
                    .await
                    .unwrap()
                    .control
                    .retirements
                    .len(),
                1
            );
        }
    }
}

#[cfg(test)]
#[path = "timeline_snapshot_recovery_tests.rs"]
mod boundary_tests;
