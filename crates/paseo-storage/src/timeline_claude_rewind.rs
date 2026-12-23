//! Prepared Claude file -> durable identity/handle redo. No provider process or
//! public RPC is started here; the owning writer must repair the Agent record
//! before completing retirement. Control rename is the sole commit point.
use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::{Result, StorageError, TimelineControl, TimelineRewindCut, TimelineStore};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TimelineClaudeSession {
    pub provider: String,
    pub native_id: String,
    pub cwd: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelineClaudeRewindInput {
    pub source: TimelineClaudeSession,
    pub target: TimelineClaudeSession,
    pub fresh: bool,
    pub cut: TimelineRewindCut,
    pub prompt_id_map: BTreeMap<String, String>,
    pub replay_prompt_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimelineClaudeRewindRedo {
    pub generation: u64,
    pub intent_id: String,
    pub request_sha256: String,
    pub source: TimelineClaudeSession,
    pub target: TimelineClaudeSession,
    pub fresh: bool,
    pub source_head: u64,
    pub cut: TimelineRewindCut,
    pub retire_from_seq: u64,
}

pub(super) fn session_valid(session: &TimelineClaudeSession) -> bool {
    let id = &session.native_id;
    session.provider == "claude"
        && id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
        && !session.cwd.is_empty()
        && session.cwd.len() <= 16 * 1024
        && !session.cwd.chars().any(char::is_control)
}

fn sessions_valid(source: &TimelineClaudeSession, target: &TimelineClaudeSession) -> bool {
    session_valid(source)
        && session_valid(target)
        && source.native_id != target.native_id
        && source.cwd == target.cwd
}

pub(super) fn validate_control(control: &TimelineControl) -> Result<()> {
    if let Some(reference) = &control.prompt_identity {
        crate::timeline_identities::validate_reference(reference)?;
        if reference.generation > control.generation {
            return Err(StorageError::Invalid("future prompt identity generation"));
        }
    }
    if let Some(redo) = &control.claude_rewind_redo {
        let valid = control.rewind.as_ref().is_some_and(|intent| {
            intent.id == redo.intent_id
                && intent.cut.as_ref() == Some(&redo.cut)
                && intent.target_seq <= redo.source_head
                && redo.source_head < 9_007_199_254_740_991
                && redo.retire_from_seq > control.active_segment_start_seq
                && redo.retire_from_seq <= intent.target_seq
        }) && control.provider_switch.is_none()
            && control
                .prompt_identity
                .as_ref()
                .is_some_and(|reference| reference.generation == redo.generation)
            && redo.generation == control.generation
            && redo.request_sha256.len() == 64
            && redo
                .request_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && sessions_valid(&redo.source, &redo.target);
        if !valid {
            return Err(StorageError::Invalid("invalid Claude rewind redo"));
        }
    }
    Ok(())
}

fn validate_input(input: &TimelineClaudeRewindInput) -> Result<()> {
    if !sessions_valid(&input.source, &input.target)
        || input.prompt_id_map.len() > 8192
        || input.replay_prompt_ids.len() > 8192
        || (input.fresh && (!input.replay_prompt_ids.is_empty() || !input.prompt_id_map.is_empty()))
        || input.prompt_id_map.iter().any(|(from, to)| {
            !crate::timeline_prompts::valid_id(from) || !crate::timeline_prompts::valid_id(to)
        })
        || input
            .replay_prompt_ids
            .iter()
            .any(|id| !crate::timeline_prompts::valid_id(id))
        || input
            .prompt_id_map
            .iter()
            .map(|(from, to)| from.len() + to.len())
            .sum::<usize>()
            + input
                .replay_prompt_ids
                .iter()
                .map(String::len)
                .sum::<usize>()
            > 4 * 1024 * 1024
    {
        return Err(StorageError::Invalid("invalid prepared Claude rewind"));
    }
    let targets: HashSet<_> = input.prompt_id_map.values().collect();
    if targets.len() != input.prompt_id_map.len() {
        return Err(StorageError::Invalid(
            "ambiguous prepared Claude prompt identities",
        ));
    }
    Ok(())
}

impl TimelineStore {
    /// An error may follow the control rename. The caller must read control to
    /// decide fork-file ownership, and may never abandon a committed redo.
    pub async fn commit_claude_rewind(
        &self,
        agent_id: &str,
        intent_id: &str,
        expected_head: u64,
        expected_generation: u64,
        input: TimelineClaudeRewindInput,
    ) -> Result<TimelineClaudeRewindRedo> {
        validate_input(&input)?;
        let request_sha256 = crate::request_fingerprint(&serde_json::to_value((
            intent_id,
            expected_head,
            expected_generation,
            &input,
        ))?);
        let intent_id = intent_id.to_owned();
        self.control_operation(agent_id, move |path, mut control| {
            // Idempotence must precede the stale snapshot check: a retry uses
            // the pre-commit generation, not a new source/target guess.
            if let Some(redo) = &control.head.claude_rewind_redo {
                crate::timeline_retirement::snapshot_locked(path, control.head.clone())?
                    .scan(|_| Ok(()))?;
                return if redo.intent_id == intent_id && redo.request_sha256 == request_sha256 {
                    Ok(redo.clone())
                } else {
                    Err(StorageError::Invalid("Claude rewind commit conflicts"))
                };
            }
            if control.head.generation != expected_generation
                || control.head.provider_switch.is_some()
            {
                return Err(StorageError::Invalid("Claude rewind control changed"));
            }
            let intent = control
                .head
                .rewind
                .as_mut()
                .filter(|intent| intent.id == intent_id)
                .ok_or(StorageError::Invalid("Claude rewind intent changed"))?;
            if intent.cut.as_ref().is_some_and(|cut| cut != &input.cut) {
                return Err(StorageError::Invalid("Claude rewind cut conflicts"));
            }
            intent.cut = Some(input.cut.clone());
            let snapshot = crate::timeline_retirement::snapshot_locked(path, control.head.clone())?;
            if snapshot.head != expected_head
                || (snapshot.identities.active_segment_start_seq
                    == control.head.active_segment_start_seq
                    && snapshot
                        .identities
                        .session
                        .as_ref()
                        .is_some_and(|session| session != &input.source))
            {
                return Err(StorageError::Invalid("Claude rewind source changed"));
            }
            let view = snapshot.replay("claude".into())?;
            let intent = control.head.rewind.as_ref().unwrap();
            let retire_from_seq = crate::timeline_rewind::resolve_active(intent, &view)?;
            let prompts = crate::timeline_rewind::active_prompts(&view)?;
            let retained = prompts.iter().filter(|prompt| {
                prompt.seq > control.head.active_segment_start_seq && prompt.seq < retire_from_seq
            });
            let mut expected_replay = Vec::new();
            let mut mapped = HashMap::new();
            for prompt in retained {
                let from = prompt.provider_key();
                let to = input.prompt_id_map.get(from).ok_or(StorageError::Invalid(
                    "prepared Claude prompt mapping is incomplete",
                ))?;
                mapped.insert(from.to_owned(), to.clone());
                if expected_replay.last() != Some(to) {
                    expected_replay.push(to.clone());
                }
            }
            if mapped.len() != input.prompt_id_map.len()
                || expected_replay != input.replay_prompt_ids
            {
                return Err(StorageError::Invalid(
                    "prepared Claude replay differs from timeline",
                ));
            }
            let retained_seqs: HashSet<_> = view
                .user_prompts()
                .filter(|prompt| {
                    prompt.seq > control.head.active_segment_start_seq
                        && prompt.seq < retire_from_seq
                })
                .map(|prompt| prompt.seq)
                .collect();
            let mut identities = (*snapshot.identities).clone();
            snapshot.scan_pair(|raw, row| {
                if !retained_seqs.contains(&row.seq) {
                    return Ok(());
                }
                if row
                    .entry
                    .extra
                    .get("provider")
                    .is_some_and(|provider| provider != "claude")
                {
                    return Err(StorageError::Invalid(
                        "retained prompt belongs to another provider",
                    ));
                }
                let from = row
                    .entry
                    .extra
                    .get("providerMessageId")
                    .and_then(|id| id.as_str())
                    .or_else(|| row.entry.item["messageId"].as_str())
                    .ok_or(StorageError::Invalid(
                        "missing retained Claude prompt identity",
                    ))?;
                if row.entry.item.get("clientMessageId").is_some()
                    && !row.entry.extra.contains_key("providerMessageId")
                {
                    return Err(StorageError::Invalid(
                        "retained Claude prompt is unconfirmed",
                    ));
                }
                let to = mapped.get(from).ok_or(StorageError::Invalid(
                    "missing retained Claude prompt mapping",
                ))?;
                if let Some(overlay) = identities.overlays.get_mut(&row.seq) {
                    overlay.provider_message_id = to.clone();
                } else {
                    // Preserve original evidence separately from the active UUID.
                    identities.overlays.insert(
                        row.seq,
                        crate::timeline_identities::Overlay {
                            source_fingerprint: crate::request_fingerprint(&serde_json::to_value(
                                raw,
                            )?),
                            original_message_id: from.to_owned(),
                            provider_message_id: to.clone(),
                        },
                    );
                }
                Ok(())
            })?;
            let mut candidate = snapshot.clone();
            candidate.identities = std::sync::Arc::new(identities.clone());
            let mut projection = candidate.replay("claude".into())?;
            projection.retire(&crate::TimelineRetirement {
                seq: expected_head
                    .checked_add(1)
                    .filter(|seq| *seq <= 9_007_199_254_740_991)
                    .ok_or(StorageError::Invalid("timeline sequence exhausted"))?,
                retire_from_seq,
                applied_after_seq: projection.source_frontier(),
                intent_id: intent_id.clone(),
            })?;
            let generation =
                control
                    .head
                    .generation
                    .checked_add(1)
                    .ok_or(StorageError::Invalid(
                        "timeline control generation overflow",
                    ))?;
            identities.session = Some(input.target.clone());
            identities.active_segment_start_seq = control.head.active_segment_start_seq;
            let redo = TimelineClaudeRewindRedo {
                generation,
                intent_id,
                request_sha256,
                source: input.source,
                target: input.target,
                fresh: input.fresh,
                source_head: expected_head,
                cut: input.cut,
                retire_from_seq,
            };
            identities.rewind_commit = Some(redo.clone());
            control.head.prompt_identity = Some(crate::timeline_identities::prepare(
                path,
                generation,
                &mut identities,
            )?);
            control.head.claude_rewind_redo = Some(redo.clone());
            crate::timeline_control::preflight_retirement(&control)?;
            crate::timeline_control::save(path, &mut control)?;
            Ok(redo)
        })
        .await
    }
}

#[cfg(test)]
mod faults {
    use super::*;
    use serde_json::json;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn an_admitted_commit_survives_response_cancellation_under_the_transaction_lock() {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        for id in ["a", "b"] {
            store.append("agent", serde_json::from_value(json!({"provider":"claude","timestamp":"offline","item":{"type":"user_message","messageId":id,"text":"offline"}})).unwrap()).await.unwrap();
        }
        store.begin_rewind("agent", "intent", "b").await.unwrap();
        let generation = store.control("agent").await.unwrap().generation;
        let session = |n| TimelineClaudeSession {
            provider: "claude".into(),
            native_id: format!("00000000-0000-4000-8000-{n:012}"),
            cwd: "/offline".into(),
        };
        let input = TimelineClaudeRewindInput {
            source: session(100),
            target: session(200),
            fresh: false,
            cut: TimelineRewindCut::AtTarget {},
            prompt_id_map: BTreeMap::from([("a".into(), "fork-a".into())]),
            replay_prompt_ids: vec!["fork-a".into()],
        };
        let path = home.path().join("agent.jsonl");
        let file_lock = crate::timeline_control::transaction_lock(&path, true).unwrap();
        let keyed = store.locks.get("agent");
        let caller = store.clone();
        let (admitted, wait) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let commit = caller.commit_claude_rewind("agent", "intent", 2, generation, input);
            tokio::pin!(commit);
            // Poll once with the keyed mutex uncontended. The file lock keeps
            // the submitted blocking job pending. A concurrent try_lock loop
            // can instead catch a permit handoff before the job is spawned.
            tokio::select! {
                biased;
                result = &mut commit => panic!("commit finished with txn.lock held: {result:?}"),
                _ = std::future::ready(()) => admitted.send(()).unwrap(),
            }
            commit.await
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap();
        assert!(keyed.try_lock().is_err());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(file_lock);
        let reopened = store.snapshot("agent").await.unwrap();
        assert_eq!(
            reopened
                .control
                .claude_rewind_redo
                .as_ref()
                .unwrap()
                .target
                .native_id,
            session(200).native_id
        );
        assert_eq!(
            store
                .complete_rewind("agent", "intent")
                .await
                .unwrap()
                .unwrap()
                .seq,
            3
        );
    }

    #[tokio::test]
    async fn identity_and_control_faults_reopen_one_committed_version_and_one_retirement() {
        for (file, phase) in [
            ("identity", "before-temp"),
            ("identity", "before-rename"),
            ("identity", "after-rename"),
            ("control", "before-temp"),
            ("control", "before-rename"),
            ("control", "after-rename"),
        ] {
            let home = tempfile::tempdir().unwrap();
            let store = TimelineStore::new(home.path());
            for id in ["a", "b"] {
                store.append("agent", serde_json::from_value(json!({"provider":"claude","timestamp":"offline","item":{"type":"user_message","messageId":id,"text":"offline"}})).unwrap()).await.unwrap();
            }
            let old = store.snapshot("agent").await.unwrap();
            store.begin_rewind("agent", "intent", "b").await.unwrap();
            let generation = store.control("agent").await.unwrap().generation;
            let session = |n| TimelineClaudeSession {
                provider: "claude".into(),
                native_id: format!("00000000-0000-4000-8000-{n:012}"),
                cwd: "/offline".into(),
            };
            let input = TimelineClaudeRewindInput {
                source: session(100),
                target: session(200),
                fresh: false,
                cut: TimelineRewindCut::AtTarget {},
                prompt_id_map: BTreeMap::from([("a".into(), "fork-a".into())]),
                replay_prompt_ids: vec!["fork-a".into()],
            };
            let source = std::fs::read(home.path().join("agent.jsonl")).unwrap();
            let control_bytes = std::fs::read(home.path().join("agent.control.json")).unwrap();
            let fault = home.path().join(format!("agent.{file}.atomic-fault"));
            std::fs::write(&fault, phase).unwrap();
            assert!(
                store
                    .commit_claude_rewind("agent", "intent", 2, generation, input.clone())
                    .await
                    .is_err(),
                "{file}/{phase}"
            );
            std::fs::remove_file(fault).unwrap();
            let reopened = TimelineStore::new(home.path());
            let snapshot = reopened.snapshot("agent").await.unwrap();
            let committed = file == "control" && phase == "after-rename";
            assert_eq!(
                snapshot.control.claude_rewind_redo.is_some(),
                committed,
                "{file}/{phase}"
            );
            assert_eq!(
                snapshot.control.generation,
                generation + u64::from(committed)
            );
            if !committed {
                assert_eq!(
                    std::fs::read(home.path().join("agent.control.json")).unwrap(),
                    control_bytes
                );
            }
            let redo = reopened
                .commit_claude_rewind("agent", "intent", 2, generation, input)
                .await
                .unwrap();
            assert_eq!(redo.generation, generation + 1);
            for completion_fault in ["before-rename", "after-rename"] {
                let fault = home.path().join("agent.control.atomic-fault");
                std::fs::write(&fault, completion_fault).unwrap();
                assert!(reopened.complete_rewind("agent", "intent").await.is_err());
                std::fs::remove_file(fault).unwrap();
                let manifest = reopened.snapshot("agent").await.unwrap();
                if completion_fault == "before-rename" {
                    assert_eq!(manifest.control.claude_rewind_redo, Some(redo.clone()));
                    assert_eq!(manifest.head, 2);
                } else {
                    assert_eq!(manifest.head, 3);
                    assert!(manifest.control.rewind.is_none());
                    assert!(manifest.control.claude_rewind_redo.is_none());
                }
            }
            assert!(
                reopened
                    .complete_rewind("agent", "intent")
                    .await
                    .unwrap()
                    .is_none()
            );
            let final_snapshot = reopened.snapshot("agent").await.unwrap();
            assert_eq!(final_snapshot.control.retirements.len(), 1);
            assert_eq!(
                final_snapshot
                    .replay("claude".into())
                    .unwrap()
                    .rows()
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(
                old.replay("claude".into()).unwrap().rows().unwrap().len(),
                2
            );
            assert_eq!(
                std::fs::read(home.path().join("agent.jsonl")).unwrap(),
                source
            );
        }
    }
}
