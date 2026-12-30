//! Rewind commands share the single writer and storage reduction kernel.
use super::*;
use paseo_storage::{TimelineRetirement, TimelineRewindCut};

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "public provider rewind lifecycle remains gated")
)]
pub(super) enum RewindCommand {
    Begin {
        intent_id: String,
        message_id: String,
    },
    Cut {
        intent_id: String,
        cut: TimelineRewindCut,
    },
    Judge {
        intent_id: String,
        prompts: Vec<String>,
    },
    Complete(String),
    CommitClaude {
        intent_id: String,
        expected_head: u64,
        expected_generation: u64,
        prepared: paseo_providers::claude_transcript::PreparedClaudeTranscript,
        cut: TimelineRewindCut,
    },
    ReconcileClaude,
}
impl DurableTimeline {
    pub(crate) async fn settle_pi_rewind(
        &self,
        id: &str,
        control: &paseo_providers::PiSessionControl,
    ) -> Result<()> {
        let Some(intent) = self.storage.timelines.control(id).await?.rewind else {
            return Ok(());
        };
        let operation = if intent.cut.is_some() {
            RewindCommand::Complete(intent.id)
        } else {
            let prompts = control
                .read_prompt_history()
                .await
                .map_err(|_| DispatchError::conflict("Agent history operation is pending"))?
                .replay_prompt_ids;
            RewindCommand::Judge {
                intent_id: intent.id,
                prompts,
            }
        };
        self.request(id, |tx| Command::Rewind(operation, tx))
            .await?;
        if self.storage.timelines.control(id).await?.rewind.is_some() {
            return Err(DispatchError::conflict(
                "Agent history operation is pending",
            ));
        }
        Ok(())
    }

    /// The handle must be freshly resumed and must not have received a new prompt.
    pub(crate) async fn settle_rewind(
        &self,
        id: &str,
        handle: &paseo_providers::SessionHandle,
    ) -> Result<()> {
        let Some(intent) = self.storage.timelines.control(id).await?.rewind else {
            return Ok(());
        };
        let operation = if intent.cut.is_some() {
            RewindCommand::Complete(intent.id)
        } else {
            let prompts = handle
                .read_prompt_history()
                .await
                .map_err(|_| DispatchError::conflict("Agent history operation is pending"))?
                .replay_prompt_ids;
            RewindCommand::Judge {
                intent_id: intent.id,
                prompts,
            }
        };
        self.request(id, |tx| Command::Rewind(operation, tx))
            .await?;
        if self.storage.timelines.control(id).await?.rewind.is_some() {
            return Err(DispatchError::conflict(
                "Agent history operation is pending",
            ));
        }
        Ok(())
    }
}

impl State {
    pub(super) async fn rewind(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
        operation: RewindCommand,
    ) -> Result<Value> {
        let operation = match operation {
            RewindCommand::CommitClaude {
                intent_id,
                expected_head,
                expected_generation,
                prepared,
                cut,
            } => {
                if manager.get(id).await.map_err(runs::manager_error)?.phase != AgentPhase::Idle {
                    return Err(DispatchError::conflict("Agent is already running"));
                }
                self.commit_claude_fork(
                    storage,
                    id,
                    &intent_id,
                    (expected_head, expected_generation),
                    prepared,
                    cut,
                )
                .await?;
                RewindCommand::Complete(intent_id)
            }
            RewindCommand::ReconcileClaude => match &self.control.claude_rewind_redo {
                Some(redo) => RewindCommand::Complete(redo.intent_id.clone()),
                None => return Ok(Value::Null),
            },
            operation => operation,
        };
        let operation = if let RewindCommand::Judge { intent_id, prompts } = operation {
            use paseo_storage::TimelineRewindVerdict;
            let verdict = storage
                .timelines
                .judge_rewind(id, &intent_id, prompts)
                .await?;
            match verdict {
                TimelineRewindVerdict::Unchanged => {
                    storage.timelines.abandon_rewind(id, &intent_id).await?;
                    let manifest = storage.timelines.snapshot(id).await?;
                    self.control = manifest.control.clone();
                    self.manifest = Some(manifest);
                    return Ok(json!({"kind":"unchanged"}));
                }
                TimelineRewindVerdict::Applied { cut } => {
                    storage
                        .timelines
                        .record_rewind_cut(id, &intent_id, cut)
                        .await?;
                    RewindCommand::Complete(intent_id)
                }
                _ => return Ok(serde_json::to_value(verdict).expect("verdict")),
            }
        } else {
            operation
        };
        match operation {
            RewindCommand::Begin {
                intent_id,
                message_id,
            } => {
                let intent = storage
                    .timelines
                    .begin_rewind(id, &intent_id, &message_id)
                    .await?;
                self.control.rewind = Some(intent.clone());
                Ok(serde_json::to_value(intent).expect("intent"))
            }
            RewindCommand::Cut { intent_id, cut } => {
                let intent = storage
                    .timelines
                    .record_rewind_cut(id, &intent_id, cut)
                    .await?;
                self.control = storage.timelines.control(id).await?;
                Ok(serde_json::to_value(intent).expect("cut"))
            }
            RewindCommand::Judge { .. }
            | RewindCommand::CommitClaude { .. }
            | RewindCommand::ReconcileClaude => unreachable!("normalized above"),
            RewindCommand::Complete(intent_id) => {
                if let Some(redo) = self.control.claude_rewind_redo.clone() {
                    if redo.intent_id != intent_id {
                        return Ok(Value::Null);
                    }
                    if redo.source_head != self.head || redo.generation != self.control.generation {
                        return Err(DispatchError::internal("Claude rewind requires recovery"));
                    }
                    if manager
                        .get(id)
                        .await
                        .is_ok_and(|state| state.phase == AgentPhase::Running)
                    {
                        return Err(DispatchError::conflict("Agent is already running"));
                    }
                    self.repair_claude_record(storage, id, redo).await?;
                }
                let Some(from) = storage
                    .timelines
                    .rewind_retire_from_seq(id, &intent_id)
                    .await?
                else {
                    return Ok(Value::Null);
                };
                let fact = TimelineRetirement {
                    seq: self.head + 1,
                    retire_from_seq: from,
                    applied_after_seq: self.view.source_frontier(),
                    intent_id: intent_id.clone(),
                };
                // Even a cut inside the live tail needs the earlier turn
                // identities to decide which late events become tombstones.
                let mut candidate = if self.view.folded_rows() == 0 {
                    (*self.view).clone()
                } else {
                    let snapshot = self.manifest.clone().expect("loaded timeline manifest");
                    let provider = self.view.provider().to_owned();
                    tokio::task::spawn_blocking(move || snapshot.replay(provider))
                        .await
                        .map_err(|_| DispatchError::internal("Timeline reader failed"))?
                        .map_err(crate::timeline_projection::error)?
                };
                candidate
                    .retire(&fact)
                    .map_err(crate::timeline_projection::error)?;
                let Some(committed) = storage.timelines.complete_rewind(id, &intent_id).await?
                else {
                    return Ok(Value::Null);
                };
                if committed != fact {
                    return Err(DispatchError::internal(
                        "Retirement commit requires recovery",
                    ));
                }
                let manifest = storage.timelines.snapshot(id).await?;
                if manifest.head != committed.seq {
                    return Err(DispatchError::internal(
                        "Retirement commit requires recovery",
                    ));
                }
                self.control = manifest.control.clone();
                for child in manifest.children.retired_at(committed.seq) {
                    self.running_children.remove(child);
                    self.fanout_child(storage, id, &json!({"type":"remove","subagentId":child}));
                }
                self.manifest = Some(manifest);
                self.view = Arc::new(candidate);
                self.head = committed.seq;
                let wire = reply(
                    "agent.timeline.rewind",
                    json!({"agentId":id,"seq":committed.seq,"epoch":self.epoch,
                    "retireFromSeq":committed.retire_from_seq}),
                );
                self.fanout(&wire);
                Ok(json!({"seq":committed.seq,"retireFromSeq":committed.retire_from_seq}))
            }
        }
    }
}
