//! Lifecycle operations executed only by the owning timeline writer.
use super::*;

impl State {
    pub(super) async fn receipt(
        &self,
        storage: &Storage,
        id: &str,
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
        let found = if found.is_some() || self.rows.front().is_none_or(|row| row.seq == 1) {
            found
        } else {
            let path = storage
                .home
                .path()
                .join("timelines")
                .join(format!("{id}.jsonl"));
            let head = self.head;
            tokio::task::spawn_blocking(move || find_receipt(&path, head, &key))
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
        let outcome = if event["type"] == "turn_failed" {
            "error"
        } else {
            "idle"
        };
        let persisted = status(storage, id, outcome, false, self.owner.as_ref()).await;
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
        if state.archived {
            return Ok(());
        }
        status(storage, id, "idle", false, self.owner.as_ref()).await?;
        if state.phase == AgentPhase::Running {
            let mut event =
                json!({"type":"turn_canceled","provider":state.provider,"reason":"aborted"});
            if let Some(turn) = self.turn_id.take() {
                event["turnId"] = json!(turn);
            }
            self.publish(storage, id, event, None).await?;
        }
        Ok(())
    }
}

pub(super) fn manager_error(error: ManagerError) -> DispatchError {
    match error {
        ManagerError::NotFound => DispatchError::not_found("Agent not found"),
        ManagerError::Busy => DispatchError::conflict("Agent is already running"),
        ManagerError::Archived => DispatchError::conflict("Agent is archived"),
        ManagerError::StaleRun => DispatchError {
            code: "STALE_RUN",
            message: "Provider run is no longer current",
        },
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
    let timestamp = now();
    let owner = owner.cloned();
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
                record
                    .extra
                    .insert("lastError".into(), json!("Provider turn failed"));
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

fn find_receipt(path: &Path, head: u64, key: &str) -> Result<Option<Value>> {
    use std::{
        fs::File,
        io::{BufRead, BufReader, Read},
    };
    if head == 0 {
        return Ok(None);
    }
    let mut reader = BufReader::new(
        File::open(path).map_err(|_| DispatchError::internal("Timeline read failed"))?,
    );
    for expected in 1..=head {
        let mut line = Vec::new();
        let read = reader
            .by_ref()
            .take((STORAGE_ROW_BYTES + 1) as u64)
            .read_until(b'\n', &mut line)
            .map_err(|_| DispatchError::internal("Timeline read failed"))?;
        if read == 0 || line.last() != Some(&b'\n') || line.len() > STORAGE_ROW_BYTES + 1 {
            return Err(DispatchError::internal("Invalid timeline history"));
        }
        let row: TimelineRow = serde_json::from_slice(&line)
            .map_err(|_| DispatchError::internal("Invalid timeline history"))?;
        if row.seq != expected {
            return Err(DispatchError::internal("Non-contiguous timeline history"));
        }
        if row.entry.item["type"] == "user_message" && row.entry.item["clientMessageId"] == key {
            return Ok(Some(
                row.entry
                    .extra
                    .get("messageFingerprint")
                    .cloned()
                    .unwrap_or(Value::Null),
            ));
        }
    }
    Ok(None)
}
