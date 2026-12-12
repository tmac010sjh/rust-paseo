//! Durable switch transactions for the append-only timeline.
//!
//! A control-file rename commits the marker and intent together. The embedded
//! redo is applied before any storage read/write returns; it is retained until
//! completion so a crash between the rename and JSONL fsync is recoverable.
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<crate::TimelineRewindCut>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TimelineControl {
    /// Monotonic identity for this persisted control snapshot. Ordinary JSONL
    /// appends do not change it.
    #[serde(default)]
    pub generation: u64,
    pub active_segment_start_seq: u64,
    pub provider_switch: Option<ProviderSwitchIntent>,
    pub rewind: Option<TimelineRewindIntent>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retirements: Vec<crate::TimelineRetirement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_identity: Option<crate::TimelinePromptIdentityRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_rewind_redo: Option<crate::TimelineClaudeRewindRedo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<crate::TimelineChildrenRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ControlFile {
    #[serde(flatten)]
    pub(super) head: TimelineControl,
    #[serde(skip_serializing_if = "Option::is_none")]
    marker_redo: Option<MarkerRedo>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarkerRedo {
    #[serde(default)]
    generation: u64,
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
    let mut previous = 0;
    let mut frontier = 0;
    for event in &control.head.retirements {
        if event.seq <= previous
            || event.seq > MAX_SAFE_SEQUENCE
            || event.retire_from_seq == 0
            || event.retire_from_seq >= event.seq
            || event.applied_after_seq >= event.seq
            || event.applied_after_seq < frontier
            || event.intent_id.is_empty()
        {
            return Err(StorageError::Invalid("invalid retirement manifest"));
        }
        previous = event.seq;
        frontier = event.applied_after_seq;
    }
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
    if let Some(intent) = &control.head.rewind
        && (intent.id.is_empty()
            || intent.message_id.is_empty()
            || intent.target_seq == 0
            || intent.target_seq > MAX_SAFE_SEQUENCE
            || intent.target_seq <= control.head.active_segment_start_seq)
    {
        return Err(StorageError::Invalid("invalid timeline rewind intent"));
    }
    if control
        .marker_redo
        .as_ref()
        .is_some_and(|redo| redo.generation != control.head.generation)
    {
        return Err(StorageError::Invalid(
            "timeline marker redo generation mismatch",
        ));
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
    if let Some(reference) = &control.head.children {
        crate::timeline_children::validate_reference(reference)?;
        if reference.generation > control.head.generation {
            return Err(StorageError::Invalid(
                "child bundle generation exceeds control",
            ));
        }
    }
    crate::timeline_claude_rewind::validate_control(&control.head)?;
    Ok(control)
}

pub(super) fn preflight_retirement(control: &ControlFile) -> Result<()> {
    // Reserve 8 KiB for the next intent/cut and atomic-operation metadata.
    if serde_json::to_vec_pretty(control)?.len() as u64 + 8192 > MAX_CONTROL {
        return Err(StorageError::Invalid(
            "timeline control completion reserve exhausted",
        ));
    }
    Ok(())
}

pub(super) fn save(path: &Path, control: &mut ControlFile) -> Result<()> {
    control.head.generation =
        control
            .head
            .generation
            .checked_add(1)
            .ok_or(StorageError::Invalid(
                "timeline control generation overflow",
            ))?;
    if let Some(redo) = &mut control.marker_redo {
        redo.generation = control.head.generation;
    }
    crate::timeline_claude_rewind::validate_control(&control.head)?;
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
    if redo.generation != control.head.generation {
        return Err(StorageError::Invalid(
            "timeline marker redo generation mismatch",
        ));
    }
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
        || tail.rows.last().map_or(0, |row| row.seq).max(
            control
                .head
                .retirements
                .iter()
                .filter(|r| r.seq < redo.row.seq)
                .map(|r| r.seq)
                .max()
                .unwrap_or(0),
        ) + 1
            != redo.row.seq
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
    pub(super) async fn control_operation<T, F>(&self, agent_id: &str, operation: F) -> Result<T>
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
            preflight_retirement(&control)?;
            save(path, &mut control)?;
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
            let allocation_head = control.head.clone();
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
            let seq = crate::timeline_retirement::logical_head(
                &allocation_head,
                tail.rows.last().map_or(0, |row| row.seq),
            )?
            .checked_add(1)
            .filter(|seq| *seq <= MAX_SAFE_SEQUENCE)
            .ok_or(StorageError::Invalid("timeline sequence exhausted"))?;
            let row = TimelineRow { seq, entry: marker };
            row_bytes(&row)?;
            intent.phase = ProviderSwitchPhase::MarkerCommitted;
            intent.marker_seq = Some(seq);
            control.head.active_segment_start_seq = seq;
            control.marker_redo = Some(MarkerRedo {
                generation: 0,
                offset: tail.complete_len,
                row: row.clone(),
            });
            // This is the only commit point. No row/head/fanout changes precede it.
            save(path, &mut control)?;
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
                save(path, &mut control)?;
            }
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod generation_fault_tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn input() -> ProviderSwitchInput {
        serde_json::from_value(json!({
            "messageId":"source-message", "fromProvider":"claude",
            "fromPersistence":null, "fromModel":null, "toProvider":"codex",
            "toConfig":{"provider":"codex","cwd":"/offline"},
            "targetPersistence":{"provider":"codex","sessionId":"target"},
            "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}
        }))
        .unwrap()
    }

    fn marker() -> TimelineEntry {
        TimelineEntry {
            timestamp: "offline".into(),
            item: json!({"type":"provider_switch","fromProvider":"claude","toProvider":"codex",
                "fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":"target",
                "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}}),
            extra: BTreeMap::from([("provider".into(), json!("codex"))]),
        }
    }

    #[tokio::test]
    async fn control_rename_faults_keep_generation_commit_and_redo_recoverable() {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        store
            .begin_provider_switch("agent", "switch", input())
            .await
            .unwrap();
        let fault = home.path().join("agent.control.atomic-fault");
        let history = home.path().join("agent.jsonl");
        std::fs::write(&fault, "before-rename").unwrap();
        assert!(
            store
                .commit_provider_switch("agent", "switch", marker(), None)
                .await
                .is_err()
        );
        std::fs::remove_file(&fault).unwrap();
        assert_eq!(store.control("agent").await.unwrap().generation, 1);
        assert!(store.tail("agent", 10).await.unwrap().rows.is_empty());

        std::fs::write(&fault, "after-rename").unwrap();
        assert!(
            store
                .commit_provider_switch("agent", "switch", marker(), None)
                .await
                .is_err()
        );
        std::fs::remove_file(&fault).unwrap();
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(home.path().join("agent.control.json")).unwrap())
                .unwrap();
        assert_eq!(persisted["generation"], 2);
        assert_eq!(persisted["markerRedo"]["generation"], 2);
        let reopened = TimelineStore::new(home.path());
        assert_eq!(reopened.control("agent").await.unwrap().generation, 2);
        assert_eq!(reopened.tail("agent", 10).await.unwrap().rows.len(), 1);
        assert_eq!(
            reopened
                .commit_provider_switch("agent", "switch", marker(), None)
                .await
                .unwrap()
                .unwrap()
                .seq,
            1
        );
        reopened
            .complete_provider_switch("agent", "switch")
            .await
            .unwrap();
        assert_eq!(reopened.control("agent").await.unwrap().generation, 3);
        assert_eq!(
            std::fs::read_to_string(&history).unwrap().lines().count(),
            1
        );
    }
}
