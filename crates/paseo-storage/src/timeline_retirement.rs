//! Ordered union of source rows and durable control retirements. A snapshot pins
//! the control manifest, source inode, and complete byte boundary together.
use crate::{
    Result, StorageError, TimelineControl, TimelineRow, TimelineStore, timeline_reduce::Projection,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read},
    sync::Arc,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelineRetirement {
    pub seq: u64,
    pub retire_from_seq: u64,
    pub applied_after_seq: u64,
    pub intent_id: String,
}

#[derive(Clone, Debug)]
pub struct TimelineSnapshot {
    pub control: TimelineControl,
    pub head: u64,
    pub complete_len: u64,
    pub children: Arc<crate::TimelineChildren>,
    pub(super) identities: Arc<crate::timeline_identities::Identities>,
    file: Option<Arc<File>>,
}

struct Prefix {
    file: Arc<File>,
    offset: u64,
    end: u64,
}
impl Read for Prefix {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        use std::os::unix::fs::FileExt;
        let size = bytes.len().min((self.end - self.offset) as usize);
        if size == 0 {
            return Ok(0);
        }
        let read = self.file.read_at(&mut bytes[..size], self.offset)?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "snapshot source prefix disappeared",
            ));
        }
        self.offset += read as u64;
        Ok(read)
    }
}
impl TimelineSnapshot {
    pub fn open(path: &std::path::Path) -> Result<Self> {
        let _lock = crate::timeline_control::transaction_lock(path, false)?;
        let control = crate::timeline_control::recover(path)?;
        snapshot_locked(path, control)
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
    pub fn scan(&self, mut consume: impl FnMut(&TimelineRow) -> Result<()>) -> Result<()> {
        self.scan_pair(|_, row| consume(row))
    }
    pub(super) fn scan_pair(
        &self,
        mut consume: impl FnMut(&TimelineRow, &TimelineRow) -> Result<()>,
    ) -> Result<()> {
        let Some(file) = &self.file else {
            if self.head != 0
                || !self.identities.bindings.is_empty()
                || !self.identities.overlays.is_empty()
            {
                return Err(StorageError::Invalid("retirement source frontier missing"));
            }
            return Ok(());
        };
        let mut logical = 0;
        let mut confirmed = 0;
        let mut overlaid = 0;
        let mut batches = crate::timeline_prompts::BatchValidator::new(&self.identities.bindings)?;
        let mut overlay_batches =
            crate::timeline_prompts::BatchValidator::new(&self.identities.bindings)?;
        let mut source = 0;
        let mut retirements = self.control.retirements.iter().peekable();
        let mut reader = BufReader::new(Prefix {
            file: file.clone(),
            offset: 0,
            end: self.complete_len,
        });
        loop {
            let mut line = Vec::new();
            let n = reader
                .by_ref()
                .take(4 * 1024 * 1024 + 2)
                .read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if n > 4 * 1024 * 1024 + 1 || line.last() != Some(&b'\n') {
                return Err(StorageError::Invalid("invalid snapshot source record"));
            }
            let raw: TimelineRow = serde_json::from_slice(&line)?;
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
            consume(&raw, &row)?;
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
        self.control_operation(agent_id, |path, control| {
            snapshot_locked(path, control.head)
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
    let identities = crate::timeline_identities::load(path, &control)?;
    let parent = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or(StorageError::Invalid("invalid timeline path"))?;
    let children = crate::timeline_children::load(path, &control, parent)?;
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(TimelineSnapshot {
                head: control.retirements.last().map_or(0, |r| r.seq),
                control,
                complete_len: 0,
                identities,
                children,
                file: None,
            });
        }
        Err(e) => return Err(e.into()),
    };
    let tail = crate::timeline::read_tail(&mut file, 1)?;
    let physical = tail.rows.last().map_or(0, |row| row.seq);
    let head = logical_head(&control, physical)?;
    Ok(TimelineSnapshot {
        control,
        head,
        complete_len: tail.complete_len,
        identities,
        children,
        file: Some(Arc::new(file)),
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
