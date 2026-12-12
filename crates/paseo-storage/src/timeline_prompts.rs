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
}

pub(super) type Bindings = BTreeMap<u64, Binding>;

fn valid_id(value: &str) -> bool {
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
    let mut native_ids = HashSet::new();
    if bindings.len() > MAX_BINDINGS
        || bindings.iter().any(|(seq, binding)| {
            *seq == 0
                || *seq > 9_007_199_254_740_991
                || !valid_id(&binding.turn_id)
                || !valid_id(&binding.provider_message_id)
                || !native_ids.insert(&binding.provider_message_id)
                || binding.source_fingerprint.len() != 64
                || !binding
                    .source_fingerprint
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
        })
    {
        return Err(StorageError::Invalid("invalid prompt identities"));
    }
    Ok(Arc::new(bindings))
}

/// Apply only to the exact source identity. A corrupt/orphaned sidecar cannot
/// silently confirm a different row, including after a truncated source file.
pub(super) fn apply(bindings: &Bindings, row: &mut TimelineRow) -> Result<bool> {
    let Some(binding) = bindings.get(&row.seq) else {
        return Ok(false);
    };
    if crate::request_fingerprint(&serde_json::to_value(&*row)?) != binding.source_fingerprint
        || row.entry.item["type"] != "user_message"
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
    Ok(true)
}

impl TimelineStore {
    /// Confirm one native prompt under a caller-owned run fence. The Daemon
    /// validates that fence in its single writer before calling this operation.
    /// Multiple receipts in a turn deliberately stay unconfirmed: a single
    /// native UUID cannot be treated as multiple independent recovery prompts.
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
            let snapshot = crate::timeline_retirement::snapshot_locked(path, control.head)?;
            if snapshot.head != expected_head
                || snapshot.control.provider_switch.is_some()
                || snapshot.control.rewind.is_some()
            {
                return Err(StorageError::Invalid("prompt identity version changed"));
            }
            let mut target = None;
            let mut count = 0;
            snapshot.scan(|row| {
                if row.entry.item["type"] == "user_message"
                    && row.entry.extra.get("turnId").and_then(|v| v.as_str()) == Some(&turn_id)
                {
                    count += 1;
                    target = Some(row.clone());
                }
                Ok(())
            })?;
            if count > 1 {
                return Ok(false);
            }
            let row = target.ok_or(StorageError::Invalid("submitted prompt not found"))?;
            let view = snapshot.replay("unknown".into())?;
            if row.seq <= snapshot.control.active_segment_start_seq
                || !view.user_prompts().any(|(seq, _, _)| seq == row.seq)
            {
                return Err(StorageError::Invalid("submitted prompt is not active"));
            }
            if let Some(previous) = row.entry.extra.get("providerMessageId") {
                return if previous.as_str() == Some(&provider_message_id) {
                    Ok(true)
                } else {
                    Err(StorageError::Invalid("submitted prompt identity conflicts"))
                };
            }
            let mut bindings = (*snapshot.prompt_bindings).clone();
            if bindings.len() >= MAX_BINDINGS {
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
            bindings.insert(
                row.seq,
                Binding {
                    turn_id,
                    source_fingerprint: crate::request_fingerprint(&serde_json::to_value(&row)?),
                    provider_message_id,
                },
            );
            let bytes = serde_json::to_vec(&bindings)?;
            if bytes.len() as u64 > MAX_BYTES {
                return Err(StorageError::Invalid(
                    "prompt identities exceed byte budget",
                ));
            }
            crate::write_file_atomic(&path.with_extension("prompts.json"), &bytes)?;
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
        for phase in ["before-temp", "before-rename", "after-rename"] {
            let home = tempfile::tempdir().unwrap();
            let store = TimelineStore::new(home.path());
            store.append("agent", serde_json::from_value(json!({
                "timestamp":"offline", "provider":"claude", "turnId":"turn",
                "item":{"type":"user_message","messageId":"client","clientMessageId":"client","text":"offline"}
            })).unwrap()).await.unwrap();
            let source = std::fs::read(home.path().join("agent.jsonl")).unwrap();
            let old = store.snapshot("agent").await.unwrap();
            let fault = home.path().join("agent.prompts.atomic-fault");
            std::fs::write(&fault, phase).unwrap();
            assert!(
                store
                    .confirm_submitted_prompt("agent", "turn", "native", 1)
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
                    .confirm_submitted_prompt("agent", "turn", "native", 1)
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
