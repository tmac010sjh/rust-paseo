//! Durable native prompt confirmations without changing receipt/source sequences.
//! The transaction lock and snapshot pin this private metadata with the JSONL
//! prefix. An absent binding is never evidence that a receipt reached a provider.
use std::{
    collections::{BTreeMap, HashSet},
    fs::OpenOptions,
    io::Read,
    path::Path,
    sync::Arc,
};

use paseo_protocol::host_operator::delivery::agent_receipt;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{Result, StorageError, TimelineRow, TimelineStore};

const MAX_BINDINGS: usize = 8192;
const MAX_BYTES: u64 = 4 * 1024 * 1024;
const MAX_ID_BYTES: usize = 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Binding {
    turn_id: String,
    source_fingerprint: String,
    provider_message_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch_start_seq: Option<u64>,
}

pub(super) type Bindings = BTreeMap<u64, Binding>;

pub(super) fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_ID_BYTES && !value.chars().any(char::is_control)
}

pub(super) fn load(path: &Path) -> Result<Arc<Bindings>> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path.with_extension("prompts.json"))
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Arc::new(Bindings::new()));
        }
        Err(error) => return Err(error.into()),
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES {
        return Err(StorageError::Invalid("invalid prompt identity file"));
    }
    let bindings: Bindings = serde_json::from_reader(file.take(MAX_BYTES + 1))?;
    validate_bindings(&bindings)?;
    Ok(Arc::new(bindings))
}

pub(super) fn validate_bindings(bindings: &Bindings) -> Result<()> {
    if bindings.len() > MAX_BINDINGS
        || bindings.iter().any(|(seq, binding)| {
            *seq == 0
                || *seq > 9_007_199_254_740_991
                || !valid_id(&binding.turn_id)
                || !valid_id(&binding.provider_message_id)
                || binding.source_fingerprint.len() != 64
                || !binding
                    .source_fingerprint
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
        })
    {
        return Err(StorageError::Invalid("invalid prompt identities"));
    }
    // One UUID owns exactly one source row or a complete contiguous batch.
    // Merely repeating a UUID in an old/unmarked file is never a batch proof.
    let mut native_ids = HashSet::new();
    let mut entries = bindings.iter().peekable();
    while let Some((&seq, binding)) = entries.next() {
        if !native_ids.insert(&binding.provider_message_id) {
            return Err(StorageError::Invalid("duplicate native prompt identity"));
        }
        if let Some(start) = binding.batch_start_seq {
            if start != seq {
                return Err(StorageError::Invalid("invalid prompt batch start"));
            }
            let mut end = seq;
            while let Some((next_seq, next)) = entries.peek()
                && next.batch_start_seq == Some(start)
            {
                if **next_seq != end + 1
                    || next.turn_id != binding.turn_id
                    || next.provider_message_id != binding.provider_message_id
                {
                    return Err(StorageError::Invalid("invalid prompt batch members"));
                }
                end = **next_seq;
                entries.next();
            }
            if end == start {
                return Err(StorageError::Invalid("incomplete prompt batch"));
            }
        }
    }
    Ok(())
}

/// A provider can repeat an agent tool call. Only a writer-admitted
/// message participates in the native prompt, even within the same turn.
pub(super) fn is_prompt(row: &TimelineRow) -> bool {
    row.entry.item["type"] == "user_message"
        || agent_receipt(&row.entry.item, &row.entry.extra).is_some()
}

/// Apply only to the exact source identity. A corrupt/orphaned sidecar cannot
/// silently confirm a different row, including after a truncated source file.
pub(super) fn apply(bindings: &Bindings, row: &mut TimelineRow) -> Result<bool> {
    if row.entry.extra.contains_key("providerPromptBatchStartSeq") {
        return Err(StorageError::Invalid(
            "batch identity must come from sidecar",
        ));
    }
    let Some(binding) = bindings.get(&row.seq) else {
        return Ok(false);
    };
    if crate::request_fingerprint(&serde_json::to_value(&*row)?) != binding.source_fingerprint
        || !is_prompt(row)
        || row.entry.extra.get("turnId").and_then(|v| v.as_str()) != Some(&binding.turn_id)
        || row
            .entry
            .extra
            .get("providerMessageId")
            .is_some_and(|id| id.as_str() != Some(binding.provider_message_id.as_str()))
    {
        return Err(StorageError::Invalid("prompt identity source mismatch"));
    }
    row.entry.extra.insert(
        "providerMessageId".into(),
        json!(binding.provider_message_id),
    );
    if let Some(start) = binding.batch_start_seq {
        row.entry
            .extra
            .insert("providerPromptBatchStartSeq".into(), json!(start));
    }
    Ok(true)
}

/// Validate each pinned batch against its source receipts while scanning. The
/// fingerprints alone cannot certify distinct client IDs or a common provider.
#[derive(Default)]
pub(super) struct BatchValidator {
    start: Option<u64>,
    provider: String,
    last_seq: u64,
    native_id: Option<String>,
    clients: HashSet<String>,
    messages: HashSet<String>,
    required: BTreeMap<String, u64>,
}
impl BatchValidator {
    pub(super) fn new(bindings: &Bindings) -> Result<Self> {
        let mut validator = Self::default();
        for binding in bindings.values() {
            if let Some(start) = binding.batch_start_seq
                && validator
                    .required
                    .insert(binding.turn_id.clone(), start)
                    .is_some_and(|old| old != start)
            {
                return Err(StorageError::Invalid("multiple prompt batches in one turn"));
            }
        }
        Ok(validator)
    }
    pub(super) fn observe(&mut self, row: &TimelineRow) -> Result<()> {
        if is_prompt(row)
            && let Some(start) = row
                .entry
                .extra
                .get("turnId")
                .and_then(|v| v.as_str())
                .and_then(|turn| self.required.get(turn))
            && row
                .entry
                .extra
                .get("providerPromptBatchStartSeq")
                .and_then(|v| v.as_u64())
                != Some(*start)
        {
            return Err(StorageError::Invalid("incomplete source prompt batch"));
        }
        let Some(start) = row.entry.extra.get("providerPromptBatchStartSeq") else {
            return Ok(());
        };
        let start = start
            .as_u64()
            .ok_or(StorageError::Invalid("invalid source prompt batch"))?;
        let invalid = || StorageError::Invalid("invalid source prompt batch");
        let provider = row
            .entry
            .extra
            .get("provider")
            .and_then(|v| v.as_str())
            .ok_or_else(invalid)?;
        let (client, message) =
            if let Some((id, _)) = agent_receipt(&row.entry.item, &row.entry.extra) {
                (id, id)
            } else if row.entry.item["type"] == "user_message" {
                (
                    row.entry.item["clientMessageId"]
                        .as_str()
                        .ok_or_else(invalid)?,
                    row.entry.item["messageId"].as_str().ok_or_else(invalid)?,
                )
            } else {
                return Err(invalid());
            };
        if provider.is_empty() || !valid_id(client) || !valid_id(message) {
            return Err(invalid());
        }
        if self.start != Some(start) {
            if row.seq != start {
                return Err(invalid());
            }
            self.start = Some(start);
            self.provider = provider.into();
            self.last_seq = row.seq - 1;
            self.native_id = None;
            self.clients.clear();
            self.messages.clear();
        }
        let mut expected_seq = 0;
        let mut expected_native = None;
        if self.start == Some(start) {
            expected_seq = self.last_seq + 1;
            expected_native = self.native_id.as_deref();
        }
        let native = row
            .entry
            .extra
            .get("providerMessageId")
            .and_then(|value| value.as_str());
        if (expected_seq != 0 && row.seq != expected_seq)
            || (expected_native.is_some() && native != expected_native)
        {
            return Err(invalid());
        }
        self.last_seq = row.seq;
        self.native_id = native.map(str::to_owned);
        if self.provider != provider
            || !self.clients.insert(client.into())
            || !self.messages.insert(message.into())
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl TimelineStore {
    /// Confirm one actual native prompt under a caller-owned run fence. All
    /// receipts admitted together in that turn form one atomic batch binding;
    /// recovery must count them as one provider prompt, never several turns.
    pub async fn confirm_submitted_prompt(
        &self,
        agent_id: &str,
        turn_id: &str,
        provider_message_id: &str,
        expected_head: u64,
    ) -> Result<bool> {
        if !valid_id(turn_id) || !valid_id(provider_message_id) {
            return Err(StorageError::Invalid("invalid submitted prompt identity"));
        }
        let turn_id = turn_id.to_owned();
        let provider_message_id = provider_message_id.to_owned();
        self.control_operation(agent_id, move |path, control| {
            let snapshot = crate::timeline_retirement::snapshot_locked(path, control.head.clone())?;
            if snapshot.head != expected_head
                || snapshot.control.provider_switch.is_some()
                || snapshot.control.rewind.is_some()
            {
                return Err(StorageError::Invalid("prompt identity version changed"));
            }
            let mut targets = Vec::new();
            let mut target_bytes = 0;
            let mut assigned_elsewhere = false;
            snapshot.scan(|row| {
                if is_prompt(row)
                    && row.entry.extra.get("turnId").and_then(|v| v.as_str()) == Some(&turn_id)
                {
                    target_bytes += serde_json::to_vec(row)?.len();
                    if targets.len() >= MAX_BINDINGS || target_bytes > MAX_BYTES as usize {
                        return Err(StorageError::Invalid("prompt batch exceeds budget"));
                    }
                    targets.push(row.clone());
                } else if row
                    .entry
                    .extra
                    .get("providerMessageId")
                    .and_then(|v| v.as_str())
                    == Some(&provider_message_id)
                {
                    assigned_elsewhere = true;
                }
                Ok(())
            })?;
            let first = targets
                .first()
                .ok_or(StorageError::Invalid("submitted prompt not found"))?;
            let batch_start_seq = (targets.len() > 1).then_some(first.seq);
            let view = snapshot.replay("unknown".into())?;
            let active: HashSet<_> = view.prompt_members().map(|prompt| prompt.seq).collect();
            let mut batch = BatchValidator::default();
            for (index, row) in targets.iter().enumerate() {
                if row.seq <= snapshot.control.active_segment_start_seq
                    || !active.contains(&row.seq)
                {
                    return Err(StorageError::Invalid("submitted prompt is not active"));
                }
                if let Some(start) = batch_start_seq {
                    if row.seq != start + index as u64 {
                        return Err(StorageError::Invalid("submitted batch is not contiguous"));
                    }
                    let mut candidate = row.clone();
                    candidate
                        .entry
                        .extra
                        .insert("providerPromptBatchStartSeq".into(), json!(start));
                    batch.observe(&candidate)?;
                }
            }
            if assigned_elsewhere {
                return Err(StorageError::Invalid(
                    "native prompt identity already assigned",
                ));
            }
            let confirmed = targets
                .iter()
                .filter(|row| row.entry.extra.contains_key("providerMessageId"))
                .count();
            if confirmed > 0 {
                return if confirmed == targets.len()
                    && targets.iter().all(|row| {
                        row.entry.extra["providerMessageId"].as_str() == Some(&provider_message_id)
                            && row
                                .entry
                                .extra
                                .get("providerPromptBatchStartSeq")
                                .and_then(|v| v.as_u64())
                                == batch_start_seq
                    }) {
                    Ok(true)
                } else {
                    Err(StorageError::Invalid("submitted prompt identity conflicts"))
                };
            }
            let mut identities = (*snapshot.identities).clone();
            let bindings = &mut identities.bindings;
            if bindings.len() + targets.len() > MAX_BINDINGS {
                return Err(StorageError::Invalid(
                    "prompt identity count exceeds budget",
                ));
            }
            if bindings
                .values()
                .any(|binding| binding.provider_message_id == provider_message_id)
            {
                return Err(StorageError::Invalid(
                    "native prompt identity already assigned",
                ));
            }
            for row in targets {
                bindings.insert(
                    row.seq,
                    Binding {
                        turn_id: turn_id.clone(),
                        source_fingerprint: crate::request_fingerprint(&serde_json::to_value(
                            &row,
                        )?),
                        provider_message_id: provider_message_id.clone(),
                        batch_start_seq,
                    },
                );
            }
            let bytes = serde_json::to_vec(&bindings)?;
            if bytes.len() as u64 > MAX_BYTES {
                return Err(StorageError::Invalid(
                    "prompt identities exceed byte budget",
                ));
            }
            if control.head.prompt_identity.is_some() {
                let mut control = control;
                let generation =
                    control
                        .head
                        .generation
                        .checked_add(1)
                        .ok_or(StorageError::Invalid(
                            "timeline control generation overflow",
                        ))?;
                control.head.prompt_identity = Some(crate::timeline_identities::prepare(
                    path,
                    generation,
                    &mut identities,
                )?);
                crate::timeline_control::save(path, &mut control)?;
            } else {
                crate::write_file_atomic(&path.with_extension("prompts.json"), &bytes)?;
            }
            Ok(true)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn atomic_confirmation_faults_preserve_the_source_and_recover_a_committed_identity() {
        for (phase, batch) in [
            ("before-temp", false),
            ("before-rename", false),
            ("after-rename", false),
            ("before-temp", true),
            ("before-rename", true),
            ("after-rename", true),
        ] {
            let home = tempfile::tempdir().unwrap();
            let store = TimelineStore::new(home.path());
            store.append("agent", serde_json::from_value(json!({
                "timestamp":"offline", "provider":"claude", "turnId":"turn",
                "item":{"type":"user_message","messageId":"client","clientMessageId":"client","text":"offline"}
            })).unwrap()).await.unwrap();
            if batch {
                store.append("agent", serde_json::from_value(json!({
                    "timestamp":"offline", "provider":"claude", "turnId":"turn",
                    "item":{"type":"user_message","messageId":"other","clientMessageId":"other","text":"offline"}
                })).unwrap()).await.unwrap();
            }
            let head = if batch { 2 } else { 1 };
            let source = std::fs::read(home.path().join("agent.jsonl")).unwrap();
            let old = store.snapshot("agent").await.unwrap();
            let fault = home.path().join("agent.prompts.atomic-fault");
            std::fs::write(&fault, phase).unwrap();
            assert!(
                store
                    .confirm_submitted_prompt("agent", "turn", "native", head)
                    .await
                    .is_err()
            );
            assert_eq!(
                std::fs::read(home.path().join("agent.jsonl")).unwrap(),
                source
            );
            let snapshot = store.snapshot("agent").await.unwrap();
            let mut id = None;
            snapshot
                .scan(|row| {
                    id = row.entry.extra.get("providerMessageId").cloned();
                    Ok(())
                })
                .unwrap();
            assert_eq!(id.is_some(), phase == "after-rename");
            old.scan(|row| {
                assert!(!row.entry.extra.contains_key("providerMessageId"));
                Ok(())
            })
            .unwrap();
            std::fs::remove_file(fault).unwrap();
            let reopened = TimelineStore::new(home.path());
            assert!(
                reopened
                    .confirm_submitted_prompt("agent", "turn", "native", head)
                    .await
                    .unwrap()
            );
            assert!(std::fs::read_dir(home.path()).unwrap().all(|entry| {
                !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".paseo-")
            }));
        }
    }
}
