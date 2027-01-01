//! Bounded child projection selection on an immutable snapshot.
use super::*;
use crate::dispatch::text;

// A workspace may have hundreds of active writers. Keep a bounded number of
// barriers in flight, in the original order, without spawning detached tasks.
pub(super) const ACTIVITY_IN_FLIGHT: usize = 16;

pub(super) async fn collect_activity(
    writers: impl Iterator<Item = mpsc::Sender<Command>> + Unpin,
) -> Result<Vec<Value>> {
    use futures_util::{StreamExt, stream};

    let mut pending = stream::iter(writers)
        .map(|writer| async move {
            let (tx, rx) = oneshot::channel();
            writer
                .send(Command::ChildActivity(tx))
                .await
                .map_err(|_| DispatchError::internal("Timeline writer stopped"))?;
            rx.await
                .map_err(|_| DispatchError::internal("Timeline writer stopped"))?
        })
        .buffered(ACTIVITY_IN_FLIGHT);
    let mut activity = Vec::new();
    while let Some(result) = pending.next().await {
        activity.extend(result?);
    }
    Ok(activity)
}

impl DurableTimeline {
    pub(crate) fn child_events(&self) -> broadcast::Receiver<Arc<Value>> {
        self.child_updates.subscribe()
    }

    pub(crate) async fn publish_child(
        &self,
        id: &str,
        token: RunToken,
        provider: &str,
        event: Value,
    ) -> Result<bool> {
        self.request(id, |reply| {
            Command::Child(token, provider.into(), event, reply)
        })
        .await
    }

    /// Only loaded writers' current process observations contribute; disk does not imply activity.
    pub(crate) async fn child_activity(&self) -> Result<Vec<Value>> {
        // A healthy writer that has never admitted a child has an empty
        // projection even if an unrelated append is blocked on disk. Closed
        // queues still go through collect_activity so failure stays visible.
        let writers = self
            .cells
            .collect(|slot| {
                slot.pin
                    .as_ref()
                    .filter(|tx| slot.may_have_children || tx.is_closed())
                    .cloned()
            })
            .await;
        collect_activity(writers.into_iter().flatten()).await
    }

    pub(crate) async fn fetch_child(
        &self,
        request: &Value,
    ) -> Result<serde_json::Map<String, Value>> {
        let permit = self.acquire_reader().await?;
        let children = self
            .storage
            .timelines
            .children_snapshot(text(request, "parentAgentId")?)
            .await?;
        let child = text(request, "subagentId")?.to_owned();
        // Descriptor visibility is checked on the exact immutable read version
        // that supplies epoch and rows; a retired private history is never served.
        let descriptor = children
            .get(&child)
            .ok_or_else(|| DispatchError::not_found("Provider subagent not found"))?;
        let request = request.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let epoch = children.epoch(&child).ok_or_else(|| DispatchError::internal("Invalid persisted resource"))?;
            let view = children.projection(&child)?.ok_or_else(|| DispatchError::internal("Invalid persisted resource"))?;
            let head = view.head();
            let cursor = request.get("cursor");
            let direction = request["direction"].as_str().unwrap_or(if cursor.is_some() { "after" } else { "tail" });
            let stale = cursor.is_some_and(|c| c["epoch"] != epoch || c["retirementCount"].as_u64().is_some_and(|count| count != 0));
            let seq = cursor.and_then(|c| c["seq"].as_u64());
            let gap = !stale && direction == "after" && seq.is_some_and(|seq| seq > head);
            let reset = stale || gap;
            let limit = request["limit"].as_u64().unwrap_or(if direction == "after" {0} else {200});
            let selected = view.select(if reset {"tail"} else {direction}, if reset {None} else {seq},
                usize::try_from(limit).unwrap_or(usize::MAX), false, head, paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES)?;
            let rows: Vec<_> = selected.entries.into_iter().map(|row| json!({
                "item":row["item"],"timestamp":row["timestamp"],"seq":row["seqEnd"],
                "seqStart":row["seqStart"],"seqEnd":row["seqEnd"],"sourceSeqRanges":row["sourceSeqRanges"]
            })).collect();
            Ok(json!({"provider":descriptor["provider"],"direction":direction,"epoch":epoch,"projection":"projected",
                "startCursor":selected.start.map(|seq|json!({"epoch":epoch,"seq":seq})),
                "endCursor":selected.end.map(|seq|json!({"epoch":epoch,"seq":seq})),
                "reset":reset,"staleCursor":stale,"gap":gap,
                "window":{"minSeq":u64::from(head > 0),"maxSeq":head,"nextSeq":head+1},
                "hasOlder":selected.has_older,"hasNewer":selected.has_newer,"rows":rows
            }).as_object().expect("object").clone())
        }).await.map_err(|_| DispatchError::internal("Timeline reader failed"))?
    }
}

impl State {
    pub(super) async fn publish_child(
        &mut self,
        storage: &Storage,
        id: &str,
        provider: &str,
        event: Value,
    ) -> Result<bool> {
        if self.control.rewind.is_some() || self.control.provider_switch.is_some() {
            return Err(DispatchError::conflict(
                "Agent history operation is pending",
            ));
        }
        if storage
            .agents
            .get(id)
            .is_none_or(|record| record.provider != provider)
        {
            return Err(DispatchError::conflict("Provider run is no longer current"));
        }
        // A sub-agent tool result may be far larger than one streamed page. Truncate
        // it on a UTF-8 boundary and keep the run alive instead of refusing the
        // event and failing the parent turn (bug-20261216-6fab6f acceptance 2).
        let event = DurableTimeline::fit_event(event, CHILD_EVENT_BYTES);
        if serde_json::to_vec(&event).expect("JSON event").len() > CHILD_EVENT_BYTES {
            return Err(DispatchError::invalid(
                "Provider child event exceeds maximum size",
            ));
        }
        let is_running = event["type"] == "upsert" && event["status"] == "running";
        let update = storage.timelines.apply_child(id, provider, event).await;
        // A rename may have committed before fsync failed. Invalidate before
        // inspecting the result; subsequent commands reload committed facts.
        self.loaded = false;
        let update = update?;
        let manifest = storage.timelines.snapshot(id).await?;
        if manifest.head == self.head {
            self.control = manifest.control.clone();
            self.manifest = Some(manifest);
            self.loaded = true;
        } else {
            self.load(storage, id).await?;
        }
        let Some(update) = update else {
            return Ok(false);
        };
        let child_id = if update["type"] == "upsert" {
            update["subagent"]["id"].as_str()
        } else {
            update["subagentId"].as_str()
        }
        .expect("validated child ID");
        if update["type"] == "upsert" {
            if is_running || self.running_children.contains_key(child_id) {
                if update["subagent"]["status"] == "running" {
                    self.running_children
                        .insert(child_id.into(), update["subagent"].clone());
                } else {
                    self.running_children.remove(child_id);
                }
            }
        } else if update["type"] == "remove" {
            self.running_children.remove(child_id);
        }
        self.fanout_child(storage, id, &update);
        Ok(true)
    }

    pub(super) fn fanout_child(&self, storage: &Storage, id: &str, update: &Value) {
        if storage
            .agents
            .get(id)
            .is_none_or(|record| record.extra.get("internal") == Some(&json!(true)))
        {
            return;
        }
        let Some(sender) = &self.child_updates else {
            return;
        };
        if sender.receiver_count() == 0 {
            return;
        }
        let payload = match update["type"].as_str() {
            Some("upsert") => json!({"kind":"upsert","subagent":update["subagent"]}),
            Some("timeline") => {
                json!({"kind":"timeline","parentAgentId":id,"subagentId":update["subagentId"],
                "provider":update["provider"],"item":update["row"]["item"],"timestamp":update["row"]["timestamp"],
                "seq":update["row"]["seq"],"epoch":update["epoch"]})
            }
            Some("remove") => {
                json!({"kind":"remove","parentAgentId":id,"subagentId":update["subagentId"]})
            }
            _ => unreachable!("validated storage update"),
        };
        let _ = sender.send(Arc::new(reply("agent.provider_subagents.update", payload)));
    }
}
