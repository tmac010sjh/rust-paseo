//! Claude fork-file ownership and AgentRecord repair at the timeline writer.
//! Control redo commits first, record repair second, retirement last (§56).
use super::*;
use paseo_providers::claude_transcript::PreparedClaudeTranscript;
use paseo_storage::{TimelineClaudeRewindInput, TimelineClaudeRewindRedo, TimelineClaudeSession};

pub(super) const FRESH_SESSION: &str = "providerFreshSessionId";

fn session(record: &paseo_storage::AgentRecord) -> Result<TimelineClaudeSession> {
    let session: TimelineClaudeSession = record
        .extra
        .get("providerResume")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| DispatchError::internal("Invalid Claude rewind persistence"))?;
    if record.provider != "claude" || session.provider != "claude" || session.cwd != record.cwd {
        return Err(DispatchError::internal("Invalid Claude rewind persistence"));
    }
    Ok(session)
}

impl State {
    pub(super) async fn commit_claude_fork(
        &mut self,
        storage: &Storage,
        id: &str,
        intent_id: &str,
        expected: (u64, u64),
        prepared: PreparedClaudeTranscript,
        cut: paseo_storage::TimelineRewindCut,
    ) -> Result<()> {
        let record = storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let source = session(&record)?;
        if record.archived_at.is_some()
            || record.extra.contains_key(FRESH_SESSION)
            || prepared.prompt_rebind().source_session_id() != source.native_id
        {
            return Err(DispatchError::conflict("Claude rewind source changed"));
        }
        let target: TimelineClaudeSession = serde_json::from_value(
            serde_json::to_value(prepared.persistence()).expect("native persistence"),
        )
        .map_err(|_| DispatchError::internal("Invalid Claude rewind persistence"))?;
        let input = TimelineClaudeRewindInput {
            source,
            target: target.clone(),
            fresh: prepared.is_fresh(),
            cut,
            prompt_id_map: prepared.prompt_rebind().prompt_id_map().clone(),
            replay_prompt_ids: prepared.prompt_rebind().replay_prompt_ids().to_vec(),
        };
        let committed = storage
            .timelines
            .commit_claude_rewind(id, intent_id, expected.0, expected.1, input)
            .await;
        // The writer owns the file even if the request's response is cancelled.
        // If control cannot be read after an error, retain the private file:
        // deleting a possibly committed native history is never a safe rollback.
        let preserve = match &committed {
            Ok(_) => true,
            Err(_) => match storage.timelines.control(id).await {
                Ok(control) => control
                    .claude_rewind_redo
                    .as_ref()
                    .is_some_and(|redo| redo.intent_id == intent_id && redo.target == target),
                Err(_) => true,
            },
        };
        if preserve {
            prepared.commit();
        }
        self.loaded = false;
        committed?;
        self.load(storage, id).await
    }

    pub(super) async fn repair_claude_record(
        &self,
        storage: &Storage,
        id: &str,
        redo: TimelineClaudeRewindRedo,
    ) -> Result<()> {
        storage
            .agents
            .update(id, move |record| {
                let current = session(record).map_err(|_| {
                    paseo_storage::StorageError::Invalid("invalid Claude rewind record")
                })?;
                let fresh = record.extra.get(FRESH_SESSION);
                if current == redo.target {
                    let expected = redo.fresh.then(|| json!(redo.target.native_id));
                    if fresh != expected.as_ref() {
                        return Err(paseo_storage::StorageError::Invalid(
                            "Claude rewind fresh state differs",
                        ));
                    }
                    return Ok(());
                }
                if current != redo.source || fresh.is_some() {
                    return Err(paseo_storage::StorageError::Invalid(
                        "Claude rewind source changed",
                    ));
                }
                record
                    .extra
                    .insert("providerResume".into(), serde_json::to_value(&redo.target)?);
                if redo.fresh {
                    record
                        .extra
                        .insert(FRESH_SESSION.into(), json!(redo.target.native_id));
                }
                record.extra.remove("importedHandleId");
                for key in ["controls", "runtimeInfo", "sessionMetrics"] {
                    record.extra.remove(key);
                }
                record.last_status = "closed".into();
                record.updated_at = now();
                Ok(())
            })
            .await?
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        Ok(())
    }
}

fn fresh_session(record: &paseo_storage::AgentRecord) -> Result<Option<TimelineClaudeSession>> {
    let Some(fresh) = record.extra.get(FRESH_SESSION) else {
        return Ok(None);
    };
    let handle = session(record)?;
    if fresh.as_str() != Some(handle.native_id.as_str())
        || Uuid::parse_str(&handle.native_id)
            .ok()
            .is_none_or(|id| id.to_string() != handle.native_id)
    {
        return Err(DispatchError::internal("Invalid fresh provider state"));
    }
    Ok(Some(handle))
}

pub(crate) async fn configure_claude_fresh(
    record: &paseo_storage::AgentRecord,
    spec: &mut paseo_providers::SessionSpec,
) -> Result<()> {
    let Some(handle) = fresh_session(record)? else {
        return Ok(());
    };
    if spec.provider != paseo_providers::ProviderKind::Claude
        || spec.cwd != Path::new(&handle.cwd)
        || spec.resume.as_ref().is_none_or(|resume| {
            resume.native_id != handle.native_id
                || resume.cwd != spec.cwd
                || resume.provider != paseo_providers::ProviderKind::Claude
        })
    {
        return Err(DispatchError::internal("Invalid fresh provider state"));
    }
    let config = spec
        .env
        .get("CLAUDE_CONFIG_DIR")
        .ok_or_else(|| DispatchError::internal("Invalid fresh provider state"))?;
    let exists = paseo_providers::claude_transcript::claude_transcript_exists(
        config.into(),
        spec.cwd.clone(),
        handle.native_id.clone(),
    )
    .await
    .map_err(|_| DispatchError::internal("Fresh Claude history is unavailable"))?;
    if !exists {
        spec.resume = None;
        spec.fresh_session_id = Some(handle.native_id);
    }
    Ok(())
}

pub(super) async fn persist_resume(storage: &Storage, id: &str, handle: Value) -> Result<()> {
    let record = storage
        .agents
        .get(id)
        .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
    let fresh = fresh_session(&record)?;
    let materialized = if let Some(expected) = &fresh {
        let received: TimelineClaudeSession = serde_json::from_value(handle.clone())
            .map_err(|_| DispatchError::internal("Invalid fresh provider persistence"))?;
        if received != *expected {
            return Err(DispatchError::conflict("Fresh provider identity changed"));
        }
        paseo_providers::claude_transcript::claude_transcript_exists(
            storage.home.path().join("provider-home/.claude"),
            record.cwd.clone().into(),
            expected.native_id.clone(),
        )
        .await
        .map_err(|_| DispatchError::internal("Fresh Claude history is unavailable"))?
    } else {
        false
    };
    storage
        .agents
        .update(id, move |record| {
            let current = fresh_session(record).map_err(|_| {
                paseo_storage::StorageError::Invalid("invalid fresh provider state")
            })?;
            if current != fresh {
                return Err(paseo_storage::StorageError::Invalid(
                    "fresh provider state changed",
                ));
            }
            record.extra.insert("providerResume".into(), handle);
            if materialized {
                record.extra.remove(FRESH_SESSION);
            }
            Ok(())
        })
        .await?
        .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
    Ok(())
}

impl DurableTimeline {
    pub(crate) async fn reconcile_claude_rewind(&self, id: &str) -> Result<()> {
        self.request(id, |tx| {
            Command::Rewind(retirement::RewindCommand::ReconcileClaude, tx)
        })
        .await?;
        Ok(())
    }
}
