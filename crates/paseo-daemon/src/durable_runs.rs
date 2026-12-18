//! Lifecycle operations executed only by the owning timeline writer.
use super::*;

impl State {
    pub(super) async fn receipt(
        &self,
        _storage: &Storage,
        _id: &str,
        key: String,
        fingerprint: String,
    ) -> Result<bool> {
        let mut found = None;
        for frozen in self.rows.iter().rev() {
            let row = frozen.decode(&self.decoded_rows)?;
            if row.entry.item["type"] == "user_message" && row.entry.item["clientMessageId"] == key
            {
                found = Some(
                    row.entry
                        .extra
                        .get("messageFingerprint")
                        .cloned()
                        .unwrap_or(Value::Null),
                );
                break;
            }
        }
        // The immutable manifest pins source bytes and retirement witnesses at
        // the same writer version. Receipt identity remains durable even after
        // display retirement; do not interpret an intentional seq gap as EOF.
        let manifest = self.manifest.clone().expect("loaded snapshot manifest");
        let found = if found.is_some() || self.rows.front().is_some_and(|row| row.seq == 1) {
            found
        } else {
            tokio::task::spawn_blocking(move || {
                let mut found = None;
                manifest
                    .scan(|row| {
                        if found.is_none()
                            && row.entry.item["type"] == "user_message"
                            && row.entry.item["clientMessageId"] == key
                        {
                            found = Some(
                                row.entry
                                    .extra
                                    .get("messageFingerprint")
                                    .cloned()
                                    .unwrap_or(Value::Null),
                            );
                        }
                        Ok(())
                    })
                    .map_err(crate::timeline_projection::error)?;
                Ok::<_, DispatchError>(found)
            })
            .await
            .map_err(|_| DispatchError::internal("Message receipt reader failed"))??
        };
        match found {
            None => Ok(false),
            Some(value) if value.as_str() == Some(&fingerprint) => Ok(true),
            Some(_) => Err(DispatchError::conflict(
                "Message ID was used with different input",
            )),
        }
    }

    pub(super) async fn begin_run(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
        events: Vec<(Value, String)>,
    ) -> Result<RunToken> {
        if self.control.provider_switch.is_some() || self.control.rewind.is_some() {
            return Err(DispatchError::conflict(
                "Agent history operation is pending",
            ));
        }
        let token = manager.begin_run(id).await.map_err(manager_error)?;
        let turn_id = events[0].0["turnId"].as_str().map(str::to_owned);
        for (event, fingerprint) in events {
            if let Err(error) = self.publish(storage, id, event, Some(fingerprint)).await {
                let _ = manager.cancel(id).await;
                return Err(error);
            }
        }
        if let Err(error) = status(storage, id, "running", true, self.owner.as_ref()).await {
            let _ = manager.cancel(id).await;
            return Err(error);
        }
        // Each runtime owns a fresh activity vocabulary; persisted descriptors
        // with status=running are history, not evidence of a live process.
        self.running_children.clear();
        self.turn_id = turn_id;
        let provider = storage
            .agents
            .get(id)
            .expect("admitted agent")
            .provider
            .clone();
        self.publish(
            storage,
            id,
            json!({"type":"turn_started","provider":provider,"turnId":self.turn_id}),
            None,
        )
        .await?;
        Ok(token)
    }

    pub(super) async fn finish_run(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
        token: RunToken,
        event: Value,
    ) -> Result<()> {
        manager
            .validate_run(id, token)
            .await
            .map_err(manager_error)?;
        self.running_children.clear();
        let outcome = if event["type"] == "turn_failed" {
            "error"
        } else {
            "idle"
        };
        let error_detail = (outcome == "error")
            .then(|| event.get("error").and_then(Value::as_str))
            .flatten()
            .filter(|s| !s.trim().is_empty());
        let persisted = status_with_error(
            storage,
            id,
            outcome,
            false,
            self.owner.as_ref(),
            error_detail,
        )
        .await;
        manager.finish_run(id, token).await.map_err(manager_error)?;
        self.turn_id = None;
        persisted?;
        self.publish(storage, id, event, None).await?;
        Ok(())
    }

    pub(super) async fn cancel_run(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
    ) -> Result<()> {
        let state = manager.get(id).await.map_err(manager_error)?;
        // Invalidate first, including when a disk failure makes acknowledgement
        // impossible. All later output commands observe this fence.
        manager.cancel(id).await.map_err(manager_error)?;
        self.running_children.clear();
        if state.archived {
            return Ok(());
        }
        // Cancel fences provider output above, but a cancel that finds no running turn must not
        // rewrite the settled lifecycle. Upstream `cancelAgentRunCommand` returns `not_running`
        // and leaves the record untouched, so a settled `error` stays `error` and the archived
        // snapshot keeps its failure instead of degrading to a silent `idle`. The pipeline stops
        // every session before archiving, so writing `idle` here erased real failures.
        if state.phase != AgentPhase::Running {
            return Ok(());
        }
        status(storage, id, "idle", false, self.owner.as_ref()).await?;
        let mut event = json!({"type":"turn_canceled","provider":state.provider,"reason":"aborted"});
        if let Some(turn) = self.turn_id.take() {
            event["turnId"] = json!(turn);
        }
        self.publish(storage, id, event, None).await?;
        Ok(())
    }
}

pub(super) fn manager_error(error: ManagerError) -> DispatchError {
    match error {
        ManagerError::NotFound => DispatchError::not_found("Agent not found"),
        ManagerError::Busy => DispatchError::conflict("Agent is already running"),
        ManagerError::Archived => DispatchError::conflict("Agent is archived"),
        ManagerError::StaleRun => {
            DispatchError::coded("STALE_RUN", "Provider run is no longer current")
        }
        _ => DispatchError::internal("Agent lifecycle operation failed"),
    }
}

async fn status(
    storage: &Storage,
    id: &str,
    status: &'static str,
    user_message: bool,
    owner: Option<&crate::lifecycle::execution::ExecutionOwner>,
) -> Result<()> {
    status_with_error(storage, id, status, user_message, owner, None).await
}

async fn status_with_error(
    storage: &Storage,
    id: &str,
    status: &'static str,
    user_message: bool,
    owner: Option<&crate::lifecycle::execution::ExecutionOwner>,
    error_detail: Option<&str>,
) -> Result<()> {
    let timestamp = now();
    let owner = owner.cloned();
    let error_msg = error_detail
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(512).collect::<String>())
        .unwrap_or_else(|| "Provider turn failed".into());
    storage
        .agents
        .update(id, move |record| {
            let previous_status = record.last_status.clone();
            record.last_status = status.into();
            if user_message {
                crate::agent_attention::foreground_start(record);
            } else {
                let _ =
                    crate::agent_attention::on_status(record, Some(&previous_status), &timestamp);
            }
            if status == "error" {
                record.extra.insert("lastError".into(), json!(error_msg));
            }
            if let Some(owner) = &owner {
                record
                    .extra
                    .insert("ownerExecutionId".into(), json!(owner.execution_id));
                record
                    .extra
                    .insert("ownerServerId".into(), json!(owner.server_id));
            }
            if user_message {
                record.extra.remove("lastError");
            }
            record.updated_at = timestamp.clone();
            if user_message {
                record
                    .extra
                    .insert("lastUserMessageAt".into(), json!(timestamp));
            }
            Ok(())
        })
        .await?
        .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
    Ok(())
}
