//! Durable switch transactions for the append-only timeline.
//!
//! A control-file rename commits the marker and intent together. The embedded
//! redo is applied before any storage read/write returns; it is retained until
//! completion so a crash between the rename and JSONL fsync is recoverable.
use std::{
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::Path,
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Result, StorageError, TimelineEntry, TimelineRow, TimelineStore, blocking, component,
    timeline::{open_history, read_tail, row_bytes, write_row},
};

const MAX_CONTROL: u64 = 256 * 1024;
const MAX_SAFE_SEQUENCE: u64 = 9_007_199_254_740_991;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSwitchInput {
    pub message_id: String,
    pub from_provider: String,
    pub from_persistence: Option<Value>,
    pub from_model: Option<String>,
    pub to_provider: String,
    pub to_config: Value,
    pub target_persistence: Option<Value>,
    pub context: Value,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderSwitchPhase {
    Preparing,
    MarkerCommitted,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSwitchIntent {
    pub id: String,
    pub phase: ProviderSwitchPhase,
    #[serde(flatten)]
    pub input: ProviderSwitchInput,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub marker_seq: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TimelineRewindIntent {
    pub id: String,
    pub message_id: String,
    pub target_seq: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TimelineControl {
    pub active_segment_start_seq: u64,
    pub provider_switch: Option<ProviderSwitchIntent>,
    pub rewind: Option<TimelineRewindIntent>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ControlFile {
    #[serde(flatten)]
    head: TimelineControl,
    #[serde(skip_serializing_if = "Option::is_none")]
    marker_redo: Option<MarkerRedo>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarkerRedo {
    offset: u64,
    row: TimelineRow,
}

/// A stable sidecar inode serializes independent store instances as well as
/// ordinary appends. Never lock the control inode itself: atomic rename replaces it.
pub(super) fn transaction_lock(path: &Path, create: bool) -> Result<Option<File>> {
    let path = path.with_extension("txn.lock");
    let file = if create {
        open_history(&path)?
    } else {
        match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
    };
    FileExt::lock_exclusive(&file)?;
    Ok(Some(file))
}

fn load(path: &Path) -> Result<ControlFile> {
    let file = match File::open(path.with_extension("control.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ControlFile::default());
        }
        Err(error) => return Err(error.into()),
    };
    if file.metadata()?.len() > MAX_CONTROL {
        return Err(StorageError::Invalid("timeline control exceeds byte limit"));
    }
    let control: ControlFile = serde_json::from_reader(file.take(MAX_CONTROL + 1))?;
    if control.head.active_segment_start_seq > MAX_SAFE_SEQUENCE {
        return Err(StorageError::Invalid("invalid timeline segment boundary"));
    }
    if let Some(intent) = &control.head.provider_switch {
        validate_input(&intent.id, &intent.input)?;
        match intent.phase {
            ProviderSwitchPhase::Preparing if intent.marker_seq.is_none() => {}
            ProviderSwitchPhase::MarkerCommitted
                if intent.marker_seq.is_some_and(|seq| seq > 0)
                    && intent.marker_seq == Some(control.head.active_segment_start_seq)
                    && control.marker_redo.as_ref().is_some_and(|redo| {
                        Some(redo.row.seq) == intent.marker_seq
                            && marker_matches(&redo.row.entry, intent)
                    }) => {}
            _ => {
                return Err(StorageError::Invalid(
                    "inconsistent timeline switch control",
                ));
            }
        }
        if control.head.rewind.is_some() {
            return Err(StorageError::Invalid("overlapping timeline operations"));
        }
    }
    if control.marker_redo.is_some()
        && !control
            .head
            .provider_switch
            .as_ref()
            .is_some_and(|intent| intent.phase == ProviderSwitchPhase::MarkerCommitted)
    {
        return Err(StorageError::Invalid("orphaned timeline marker redo"));
    }
    Ok(control)
}

fn save(path: &Path, control: &ControlFile) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(control)?;
    bytes.push(b'\n');
    if bytes.len() as u64 > MAX_CONTROL {
        return Err(StorageError::Invalid("timeline control exceeds byte limit"));
    }
    crate::write_file_atomic(&path.with_extension("control.json"), &bytes)
}

fn validate_input(id: &str, input: &ProviderSwitchInput) -> Result<()> {
    if id.is_empty()
        || input.message_id.is_empty()
        || input.from_provider.is_empty()
        || input.to_provider.is_empty()
        || input.from_provider == input.to_provider
        || !input.to_config.is_object()
        || input.to_config["provider"] != input.to_provider
        || input.to_config["cwd"].as_str().is_none_or(str::is_empty)
    {
        return Err(StorageError::Invalid("invalid provider switch intent"));
    }
    for (handle, provider) in [
        (&input.from_persistence, &input.from_provider),
        (&input.target_persistence, &input.to_provider),
    ] {
        if handle
            .as_ref()
            .is_some_and(|handle| handle["provider"] != *provider)
        {
            return Err(StorageError::Invalid("invalid provider switch persistence"));
        }
    }
    Ok(())
}

fn marker_matches(entry: &TimelineEntry, intent: &ProviderSwitchIntent) -> bool {
    entry.item["type"] == "provider_switch"
        && entry.item["fromProvider"] == intent.input.from_provider
        && entry.item["toProvider"] == intent.input.to_provider
        && entry.extra.get("provider").and_then(Value::as_str)
            == Some(intent.input.to_provider.as_str())
}

/// Caller holds this TimelineStore's per-agent lock. Recovery never rewrites
/// complete mismatching history; a partial suffix alone may be discarded.
pub(super) fn recover(path: &Path) -> Result<TimelineControl> {
    let control = load(path)?;
    apply_redo(path, &control)?;
    Ok(control.head)
}

fn apply_redo(path: &Path, control: &ControlFile) -> Result<()> {
    let Some(redo) = &control.marker_redo else {
        return Ok(());
    };
    let bytes = row_bytes(&redo.row)?;
    let mut file = open_history(path)?;
    FileExt::lock_exclusive(&file)?;
    let end = redo
        .offset
        .checked_add(bytes.len() as u64)
        .ok_or(StorageError::Invalid("invalid marker offset"))?;
    if file.metadata()?.len() >= end {
        file.seek(SeekFrom::Start(redo.offset))?;
        let mut stored = vec![0; bytes.len()];
        file.read_exact(&mut stored)?;
        if stored == bytes {
            return Ok(());
        }
    }
    let tail = read_tail(&mut file, 1)?;
    if tail.complete_len != redo.offset
        || tail.rows.last().map_or(0, |row| row.seq) + 1 != redo.row.seq
        || redo.row.seq > MAX_SAFE_SEQUENCE
    {
        return Err(StorageError::Invalid(
            "timeline marker conflicts with history",
        ));
    }
    write_row(&mut file, redo.offset, &redo.row)?;
    // The redo and the first JSONL file may have been created in different
    // commits. Keep the JSONL directory entry durable before clearing redo.
    File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}

impl TimelineStore {
    async fn control_operation<T, F>(&self, agent_id: &str, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Path, ControlFile) -> Result<T> + Send + 'static,
    {
        component(agent_id)?;
        let guard = self.locks.get(agent_id).lock_owned().await;
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        blocking(move || {
            let _guard = guard;
            let _transaction = transaction_lock(&path, true)?;
            let control = load(&path)?;
            apply_redo(&path, &control)?;
            operation(&path, control)
        })
        .await
    }

    pub async fn control(&self, agent_id: &str) -> Result<TimelineControl> {
        component(agent_id)?;
        let guard = self.locks.get(agent_id).lock_owned().await;
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        blocking(move || {
            let _guard = guard;
            let _transaction = transaction_lock(&path, false)?;
            recover(&path)
        })
        .await
    }

    pub async fn begin_provider_switch(
        &self,
        agent_id: &str,
        intent_id: &str,
        input: ProviderSwitchInput,
    ) -> Result<ProviderSwitchIntent> {
        validate_input(intent_id, &input)?;
        let intent = ProviderSwitchIntent {
            id: intent_id.into(),
            phase: ProviderSwitchPhase::Preparing,
            input,
            marker_seq: None,
        };
        self.control_operation(agent_id, move |path, mut control| {
            if control.head.rewind.is_some() {
                return Err(StorageError::TimelineRewindPending);
            }
            if control.head.provider_switch.is_some() {
                return Err(StorageError::TimelineSwitchPending);
            }
            control.head.provider_switch = Some(intent.clone());
            save(path, &control)?;
            Ok(intent)
        })
        .await
    }

    /// `Ok(None)` means a stale intent ID. Once the control rename succeeds,
    /// an I/O error is an ambiguous *committed* result and must be recovered,
    /// never abandoned. Retrying the same ID returns the original marker.
    pub async fn commit_provider_switch(
        &self,
        agent_id: &str,
        intent_id: &str,
        marker: TimelineEntry,
        target_persistence: Option<Option<Value>>,
    ) -> Result<Option<TimelineRow>> {
        crate::no_reserved_fields(&marker.extra, &["seq", "timestamp", "item"])?;
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            let Some(intent) = &mut control.head.provider_switch else {
                return Ok(None);
            };
            if intent.id != intent_id {
                return Ok(None);
            }
            if let Some(redo) = &control.marker_redo {
                return Ok(Some(redo.row.clone()));
            }
            if let Some(persistence) = target_persistence {
                intent.input.target_persistence = persistence;
            }
            validate_input(&intent.id, &intent.input)?;
            if !marker_matches(&marker, intent) {
                return Err(StorageError::Invalid(
                    "provider switch marker does not match intent",
                ));
            }
            let mut file = open_history(path)?;
            FileExt::lock_exclusive(&file)?;
            let tail = read_tail(&mut file, 1)?;
            let seq = tail
                .rows
                .last()
                .map_or(0, |row| row.seq)
                .checked_add(1)
                .filter(|seq| *seq <= MAX_SAFE_SEQUENCE)
                .ok_or(StorageError::Invalid("timeline sequence exhausted"))?;
            let row = TimelineRow { seq, entry: marker };
            row_bytes(&row)?;
            intent.phase = ProviderSwitchPhase::MarkerCommitted;
            intent.marker_seq = Some(seq);
            control.head.active_segment_start_seq = seq;
            control.marker_redo = Some(MarkerRedo {
                offset: tail.complete_len,
                row: row.clone(),
            });
            // This is the only commit point. No row/head/fanout changes precede it.
            save(path, &control)?;
            drop(file);
            apply_redo(path, &control)?;
            Ok(Some(row))
        })
        .await
    }

    pub async fn complete_provider_switch(&self, agent_id: &str, intent_id: &str) -> Result<()> {
        self.settle_provider_switch(agent_id, intent_id, false)
            .await
    }

    pub async fn abandon_provider_switch(&self, agent_id: &str, intent_id: &str) -> Result<()> {
        self.settle_provider_switch(agent_id, intent_id, true).await
    }

    async fn settle_provider_switch(
        &self,
        agent_id: &str,
        intent_id: &str,
        preparing_only: bool,
    ) -> Result<()> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            if control.head.provider_switch.as_ref().is_some_and(|intent| {
                intent.id == intent_id
                    && (!preparing_only || intent.phase == ProviderSwitchPhase::Preparing)
            }) {
                control.head.provider_switch = None;
                control.marker_redo = None;
                save(path, &control)?;
            }
            Ok(())
        })
        .await
    }

    /// Reservation only. No retirement/rewind feature is implied by this API.
    pub async fn begin_rewind(
        &self,
        agent_id: &str,
        intent_id: &str,
        message_id: &str,
    ) -> Result<TimelineRewindIntent> {
        let (intent_id, message_id) = (intent_id.to_owned(), message_id.to_owned());
        self.control_operation(agent_id, move |path, mut control| {
            if control.head.rewind.is_some() {
                return Err(StorageError::TimelineRewindPending);
            }
            if control.head.provider_switch.is_some() {
                return Err(StorageError::TimelineSwitchPending);
            }
            let mut reader = BufReader::new(File::open(path)?);
            let mut target = None;
            loop {
                let mut line = Vec::new();
                let n = reader
                    .by_ref()
                    .take(4 * 1024 * 1024 + 2)
                    .read_until(b'\n', &mut line)?;
                if n == 0 || line.last() != Some(&b'\n') {
                    break;
                }
                if n > 4 * 1024 * 1024 + 1 {
                    return Err(StorageError::Invalid("timeline row exceeds 4 MiB"));
                }
                let row: TimelineRow = serde_json::from_slice(&line)?;
                if row.entry.item["type"] == "user_message"
                    && row.entry.item["clientMessageId"] == message_id
                {
                    target = Some(row.seq);
                    break;
                }
            }
            let target_seq = target.ok_or(StorageError::TimelineRewindTarget)?;
            if target_seq <= control.head.active_segment_start_seq {
                return Err(StorageError::TimelineRewindSegmentBoundary);
            }
            let intent = TimelineRewindIntent {
                id: intent_id,
                message_id,
                target_seq,
            };
            control.head.rewind = Some(intent.clone());
            save(path, &control)?;
            Ok(intent)
        })
        .await
    }

    pub async fn abandon_rewind(&self, agent_id: &str, intent_id: &str) -> Result<()> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            if control
                .head
                .rewind
                .as_ref()
                .is_some_and(|intent| intent.id == intent_id)
            {
                control.head.rewind = None;
                save(path, &control)?;
            }
            Ok(())
        })
        .await
    }
}
