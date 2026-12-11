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
}
impl State {
    pub(super) async fn rewind(
        &mut self,
        storage: &Storage,
        id: &str,
        operation: RewindCommand,
    ) -> Result<Value> {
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
            RewindCommand::Judge { intent_id, prompts } => Ok(serde_json::to_value(
                storage
                    .timelines
                    .judge_rewind(id, &intent_id, prompts)
                    .await?,
            )
            .expect("verdict")),
            RewindCommand::Complete(intent_id) => {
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
                let mut candidate = (*self.view).clone();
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
