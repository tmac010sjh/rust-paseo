//! Released v0.21 rewind reservations and evidence judgments. These operations
//! never apply a provider rewind or retire a row; those need a separate commit.
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::{Result, StorageError, TimelineControl, TimelineRewindIntent, TimelineStore};

const MAX_PROMPTS: usize = 8192;
const MAX_PROMPT_BYTES: usize = 4 * 1024 * 1024;

/// The provider's actual cut, recorded before retirement. `after: null` means
/// no prompt survived in the active provider segment, not in the whole history.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TimelineRewindCut {
    AtTarget {},
    After {
        #[serde(
            rename = "retainedMessageId",
            deserialize_with = "required_nullable_id"
        )]
        retained_message_id: Option<String>,
    },
}

// A custom field deserializer prevents serde's Option missing-field fallback:
// null is a known empty prefix; omission is malformed and must never clear one.
fn required_nullable_id<'de, D>(deserializer: D) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)
}

/// A recovery verdict is evidence, never permission to guess a missing outcome.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimelineRewindVerdict {
    Absent,
    Unknown { reason: String },
    Unchanged,
    Applied { cut: TimelineRewindCut },
}

pub(super) struct Prompt {
    pub(super) seq: u64,
    // Native history includes agent-only prompts, but they are never
    // user-selectable rewind targets.
    user_message_ids: Vec<String>,
    batch_start_seq: Option<u64>,
    provider_key: String,
    confirmed: bool,
}

impl Prompt {
    fn is_target(&self, message_id: &str) -> bool {
        self.user_message_ids.iter().any(|id| id == message_id)
    }
    pub(super) fn provider_key(&self) -> &str {
        &self.provider_key
    }
}

/// Every operation uses the same active projected prompts as pagination.
fn prompts(path: &Path, control: &TimelineControl) -> Result<Vec<Prompt>> {
    let view = crate::timeline_retirement::snapshot_locked(path, control.clone())?
        .replay("unknown".into())?;
    active_prompts(&view)
}

pub(super) fn active_prompts(view: &crate::timeline_reduce::Projection) -> Result<Vec<Prompt>> {
    // Rewind coordinates must never be computed from a partial active segment.
    if view.folded_through() > view.active_segment_start_seq() {
        return Err(StorageError::Invalid(
            "rewind requires complete timeline projection",
        ));
    }
    let mut prompts: Vec<Prompt> = Vec::new();
    let mut bytes = 0;
    for prompt in view.prompt_members() {
        let user = prompt.item["type"] == "user_message";
        let id = prompt.item["messageId"].as_str().filter(|_| user);
        let provider = prompt
            .provider_message_id
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty());
        let Some(key) = provider.or(id) else {
            continue;
        };
        if user && id.is_none() {
            continue;
        }
        bytes += id.map_or(0, str::len) + provider.map_or(0, str::len);
        if prompts.len() >= MAX_PROMPTS || bytes > MAX_PROMPT_BYTES {
            return Err(StorageError::Invalid("rewind prompt index exceeds budget"));
        }
        if let Some(start) = prompt.batch_start_seq {
            if let Some(previous) = prompts.last_mut()
                && previous.batch_start_seq == Some(start)
                && Some(previous.provider_key()) == provider
            {
                previous.user_message_ids.extend(id.map(str::to_owned));
                continue;
            }
            if start != prompt.seq || provider.is_none() {
                return Err(StorageError::Invalid("incomplete active prompt batch"));
            }
        }
        prompts.push(Prompt {
            seq: prompt.seq,
            user_message_ids: id.into_iter().map(str::to_owned).collect(),
            batch_start_seq: prompt.batch_start_seq,
            provider_key: key.to_owned(),
            confirmed: provider.is_some() || prompt.item.get("clientMessageId").is_none(),
        });
    }
    Ok(prompts)
}

pub(super) fn resolve_active(
    intent: &TimelineRewindIntent,
    view: &crate::timeline_reduce::Projection,
) -> Result<u64> {
    let mut prompts = active_prompts(view)?;
    prompts.retain(|prompt| prompt.seq > view.active_segment_start_seq());
    resolve(intent, &prompts)
}

fn judge(
    intent: &TimelineRewindIntent,
    prompts: &[Prompt],
    provider_prompt_ids: &[String],
) -> TimelineRewindVerdict {
    use TimelineRewindVerdict::*;
    let unknown = |reason: &str| Unknown {
        reason: reason.into(),
    };
    let known: Vec<_> = prompts.iter().filter(|prompt| prompt.confirmed).collect();
    if provider_prompt_ids.is_empty() {
        return unknown("The provider history has no prompts");
    }
    if !provider_prompt_ids.iter().enumerate().all(|(index, id)| {
        known
            .get(index)
            .is_some_and(|prompt| prompt.provider_key() == id)
    }) {
        return unknown("The provider history differs from Paseo's");
    }
    if provider_prompt_ids.len() == known.len() {
        return Unchanged;
    }
    let target = known
        .iter()
        .position(|prompt| prompt.is_target(&intent.message_id));
    if target.is_none_or(|target| provider_prompt_ids.len() > target) {
        return unknown("The provider history ends after the rewind target");
    }
    Applied {
        cut: TimelineRewindCut::After {
            retained_message_id: provider_prompt_ids.last().cloned(),
        },
    }
}

fn resolve(intent: &TimelineRewindIntent, prompts: &[Prompt]) -> Result<u64> {
    let cut = intent.cut.as_ref().ok_or(StorageError::Invalid(
        "cannot complete rewind before its provider outcome",
    ))?;
    let retire_from = match cut {
        TimelineRewindCut::AtTarget {} => prompts
            .iter()
            .find(|prompt| prompt.is_target(&intent.message_id))
            .map(|prompt| prompt.seq),
        TimelineRewindCut::After {
            retained_message_id: None,
        } => prompts.first().map(|prompt| prompt.seq),
        TimelineRewindCut::After {
            retained_message_id: Some(retained),
        } => prompts
            .iter()
            .position(|prompt| prompt.provider_key() == retained)
            .and_then(|index| prompts.get(index + 1))
            .map(|prompt| prompt.seq),
    };
    retire_from
        .filter(|seq| *seq <= intent.target_seq)
        .ok_or(StorageError::TimelineRewindBoundary)
}

impl TimelineStore {
    /// Reserves an active prompt by its displayed messageId, independently of
    /// the submitted receipt ID or the provider's native prompt ID.
    pub async fn begin_rewind(
        &self,
        agent_id: &str,
        intent_id: &str,
        message_id: &str,
    ) -> Result<TimelineRewindIntent> {
        if intent_id.is_empty() || message_id.is_empty() {
            return Err(StorageError::Invalid("invalid timeline rewind intent"));
        }
        let (intent_id, message_id) = (intent_id.to_owned(), message_id.to_owned());
        self.control_operation(agent_id, move |path, mut control| {
            if control.head.rewind.is_some() {
                return Err(StorageError::TimelineRewindPending);
            }
            if control.head.provider_switch.is_some() {
                return Err(StorageError::TimelineSwitchPending);
            }
            let target_seq = prompts(path, &control.head)?
                .iter()
                .find(|prompt| prompt.is_target(&message_id))
                .map(|prompt| prompt.seq)
                .ok_or(StorageError::TimelineRewindTarget)?;
            if target_seq <= control.head.active_segment_start_seq {
                return Err(StorageError::TimelineRewindSegmentBoundary);
            }
            let intent = TimelineRewindIntent {
                id: intent_id,
                message_id,
                target_seq,
                cut: None,
            };
            control.head.rewind = Some(intent.clone());
            super::timeline_control::preflight_retirement(&control)?;
            super::timeline_control::save(path, &mut control)?;
            Ok(intent)
        })
        .await
    }

    /// Records only the provider outcome. No source sequence is consumed and
    /// history is unchanged. Stale responses cannot modify a newer reservation.
    pub async fn record_rewind_cut(
        &self,
        agent_id: &str,
        intent_id: &str,
        cut: TimelineRewindCut,
    ) -> Result<Option<TimelineRewindIntent>> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            let Some(intent) = &mut control.head.rewind else {
                return Ok(None);
            };
            if intent.id != intent_id {
                return Ok(None);
            }
            if control.head.claude_rewind_redo.is_some() {
                return Err(StorageError::Invalid(
                    "committed Claude rewind requires completion",
                ));
            }
            intent.cut = Some(cut);
            let intent = intent.clone();
            super::timeline_control::preflight_retirement(&control)?;
            super::timeline_control::save(path, &mut control)?;
            Ok(Some(intent))
        })
        .await
    }

    /// Judges provider replay without changing the intent or history. Only
    /// confirmed prompts in the current provider segment count as evidence.
    pub async fn judge_rewind(
        &self,
        agent_id: &str,
        intent_id: &str,
        provider_prompt_ids: Vec<String>,
    ) -> Result<TimelineRewindVerdict> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, control| {
            let Some(intent) = control
                .head
                .rewind
                .clone()
                .filter(|intent| intent.id == intent_id)
            else {
                return Ok(TimelineRewindVerdict::Absent);
            };
            let mut prompts = prompts(path, &control.head)?;
            prompts.retain(|prompt| prompt.seq > control.head.active_segment_start_seq);
            Ok(judge(&intent, &prompts, &provider_prompt_ids))
        })
        .await
    }

    /// Resolves the prospective retirement boundary, without applying it. A
    /// provider may cut earlier than the requested prompt, but never later or
    /// across the current marker. Missing outcomes stay open for recovery.
    pub async fn rewind_retire_from_seq(
        &self,
        agent_id: &str,
        intent_id: &str,
    ) -> Result<Option<u64>> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, control| {
            let Some(intent) = control
                .head
                .rewind
                .clone()
                .filter(|intent| intent.id == intent_id)
            else {
                return Ok(None);
            };
            if let Some(redo) = control
                .head
                .claude_rewind_redo
                .as_ref()
                .filter(|redo| redo.intent_id == intent_id)
            {
                return Ok(Some(redo.retire_from_seq));
            }
            let mut prompts = prompts(path, &control.head)?;
            prompts.retain(|prompt| prompt.seq > control.head.active_segment_start_seq);
            let from = resolve(&intent, &prompts)?;
            if from <= control.head.active_segment_start_seq {
                return Err(StorageError::TimelineRewindBoundary);
            }
            Ok(Some(from))
        })
        .await
    }

    /// Only call when the provider is known not to have applied the operation.
    pub async fn abandon_rewind(&self, agent_id: &str, intent_id: &str) -> Result<()> {
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            if control
                .head
                .rewind
                .as_ref()
                .is_some_and(|intent| intent.id == intent_id)
            {
                if control.head.claude_rewind_redo.is_some() {
                    return Err(StorageError::Invalid(
                        "committed Claude rewind requires completion",
                    ));
                }
                control.head.rewind = None;
                super::timeline_control::save(path, &mut control)?;
            }
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
#[path = "timeline_rewind_boundary_tests.rs"]
mod boundary_tests;

#[cfg(test)]
mod host_operator_tests {
    use super::*;
    use paseo_protocol::host_operator::{MessageOrigin, delivery::MarkedDelivery};
    use serde_json::json;

    #[tokio::test]
    async fn agent_prompt_counts_for_replay_but_only_a_human_can_select_the_batch() {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        let mut head = 0;
        for layout in ["A", "AUAU", "UAU"] {
            for (index, kind) in layout.bytes().enumerate() {
                let key = format!("{layout}-{index}");
                let item = if kind == b'A' {
                    MarkedDelivery::new(
                        MessageOrigin::Agent {
                            id: "sender",
                            server: Some("manager"),
                        },
                        &key,
                        "message",
                        None,
                    )
                    .unwrap()
                    .timeline_item()
                } else {
                    json!({"type":"user_message","text":"human","clientMessageId":key,"messageId":key})
                };
                let fingerprint = crate::request_fingerprint(&item);
                store
                    .append(
                        "agent",
                        serde_json::from_value(json!({
                            "timestamp":"offline","turnId":layout,"provider":"claude",
                            "messageFingerprint":fingerprint,"item":item
                        }))
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                head += 1;
            }
            assert!(
                store
                    .confirm_submitted_prompt("agent", layout, &format!("native-{layout}"), head)
                    .await
                    .unwrap()
            );
        }
        let reopened = TimelineStore::new(home.path());
        for invalid in [
            "A-0",
            "AUAU-0",
            "AUAU-2",
            "UAU-1",
            "native-A",
            "paseo-agent-message:A-0",
        ] {
            assert!(matches!(
                reopened.begin_rewind("agent", "invalid", invalid).await,
                Err(StorageError::TimelineRewindTarget)
            ));
        }
        for (id, seq) in [("AUAU-1", 2), ("AUAU-3", 2), ("UAU-0", 6), ("UAU-2", 6)] {
            let intent = reopened.begin_rewind("agent", "test", id).await.unwrap();
            assert_eq!(intent.target_seq, seq);
            let all = ["native-A", "native-AUAU", "native-UAU"].map(str::to_owned);
            assert_eq!(
                reopened
                    .judge_rewind("agent", "test", all.to_vec())
                    .await
                    .unwrap(),
                TimelineRewindVerdict::Unchanged
            );
            let cut = TimelineRewindCut::After {
                retained_message_id: Some("native-A".into()),
            };
            assert_eq!(
                reopened
                    .judge_rewind("agent", "test", all[..1].to_vec())
                    .await
                    .unwrap(),
                TimelineRewindVerdict::Applied { cut: cut.clone() }
            );
            reopened
                .record_rewind_cut("agent", "test", cut)
                .await
                .unwrap();
            assert_eq!(
                reopened
                    .rewind_retire_from_seq("agent", "test")
                    .await
                    .unwrap(),
                Some(2)
            );
            reopened.abandon_rewind("agent", "test").await.unwrap();
        }
    }
}
