//! Lifecycle operations executed only by the owning timeline writer.
use super::*;
use paseo_protocol::host_operator::delivery::agent_receipt;
use std::hash::{DefaultHasher, Hash, Hasher};

fn receipt_key(row: &TimelineRow) -> Option<&str> {
    let entry = &row.entry;
    if entry.item["type"] == "user_message" {
        // A legacy human receipt without a fingerprint must still conflict.
        return entry.item["clientMessageId"].as_str();
    }
    agent_receipt(&entry.item, &entry.extra).map(|(id, _)| id)
}

fn receipt_fingerprint(row: &TimelineRow, key: &str) -> Option<Value> {
    (receipt_key(row)? == key).then(|| {
        row.entry
            .extra
            .get("messageFingerprint")
            .cloned()
            .unwrap_or(Value::Null)
    })
}

/// Only a miss is conclusive. Collisions still go through the exact lookup.
/// Bound memory to 1 KiB per loaded history with receipts, regardless of age.
#[derive(Default)]
pub(super) struct ReceiptFilter(Option<Box<[u64; RECEIPT_WORDS]>>);

const RECEIPT_WORDS: usize = 128;

impl ReceiptFilter {
    fn bits(key: &str) -> (usize, u64) {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let hash = hasher.finish();
        let mask = (1 << (hash & 63)) | (1 << ((hash >> 6) & 63));
        ((hash >> 12) as usize % RECEIPT_WORDS, mask)
    }

    pub(super) fn observe(&mut self, row: &TimelineRow) {
        if let Some(key) = receipt_key(row) {
            let (index, mask) = Self::bits(key);
            self.0.get_or_insert_with(|| Box::new([0; RECEIPT_WORDS]))[index] |= mask;
        }
    }

    fn may_contain(&self, key: &str) -> bool {
        let (index, mask) = Self::bits(key);
        self.0
            .as_ref()
            .is_some_and(|words| words[index] & mask == mask)
    }
}

impl State {
    pub(super) async fn receipt(
        &self,
        _storage: &Storage,
        _id: &str,
        key: String,
        fingerprint: String,
    ) -> Result<bool> {
        // A fresh send holds the agent lock here. Avoid a second full scan of
        // the writer's pinned history just to prove its message ID is new.
        if !self.receipts.may_contain(&key) {
            return Ok(false);
        }
        let mut found = None;
        for frozen in self.rows.iter().rev() {
            // A plain assistant message cannot be a user or tool receipt.
            let RetainedRow::Full(row) = frozen.row.as_ref() else {
                continue;
            };
            found = receipt_fingerprint(row, &key);
            if found.is_some() {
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
                        if found.is_none() {
                            found = receipt_fingerprint(row, &key);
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
        let has_user = events
            .iter()
            .any(|(event, _)| event["item"]["type"] == "user_message");
        let title = storage
            .agents
            .get(id)
            .filter(|r| !r.extra.contains_key("lastUserMessageAt"))
            .and_then(|_| {
                events.iter().find_map(|(event, _)| {
                    let item = &event["item"];
                    if item["type"] != "user_message" {
                        return None;
                    }
                    crate::dispatch::initial_session_title(item["text"].as_str()?)
                })
            });
        for (event, fingerprint) in events {
            if let Err(error) = self.publish(storage, id, event, Some(fingerprint)).await {
                let _ = manager.cancel(id).await;
                return Err(error);
            }
        }
        if let Err(error) = status(
            storage,
            id,
            "running",
            has_user,
            title,
            self.owner.as_ref(),
            None,
        )
        .await
        {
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
        mut event: Value,
        failure_log: Option<&crate::lifecycle::log_worker::LogHandle>,
    ) -> Result<()> {
        manager
            .validate_run(id, token)
            .await
            .map_err(manager_error)?;
        let failure = if event["type"] == "turn_failed" {
            let provider = storage
                .agents
                .get(id)
                .map(|record| record.provider.clone())
                .unwrap_or_else(|| "unknown".into());
            let diagnostic = crate::failure_diagnostics::FailureDiagnostic::from_terminal(
                id,
                &provider,
                event["turnId"].as_str(),
                &event,
            );
            event["error"] = json!(diagnostic.summary());
            event["code"] = json!(diagnostic.code);
            event["diagnostic"] =
                json!(serde_json::to_string(&diagnostic).expect("failure diagnostic serializes"));
            Some(diagnostic)
        } else {
            None
        };
        self.running_children.clear();
        let outcome = if failure.is_some() { "error" } else { "idle" };
        let persisted = status(
            storage,
            id,
            outcome,
            false,
            None,
            self.owner.as_ref(),
            failure.as_ref(),
        )
        .await;
        manager.finish_run(id, token).await.map_err(manager_error)?;
        self.turn_id = None;
        persisted?;
        let history = if let Some(diagnostic) = &failure {
            // A failure without a turn id must omit the field entirely; explicit
            // JSON null is not accepted by the public timeline wire type.
            let mut error_event = json!({
                "type": "timeline",
                "provider": diagnostic.provider,
                "item": {"type": "error", "message": diagnostic.summary()},
            });
            if let Some(turn_id) = &diagnostic.turn_id {
                error_event["turnId"] = json!(turn_id);
            }
            let history = match self.load(storage, id).await {
                Ok(()) => self
                    .publish(storage, id, error_event, None)
                    .await
                    .map(|_| ()),
                Err(error) => Err(error),
            };
            if let Some(log) = failure_log {
                let _ = log.try_session_failure(diagnostic.clone());
            }
            history
        } else {
            Ok(())
        };
        // Waiters need the unsequenced terminal for the committed status even
        // when the diagnostic row could not be written. Preserve the I/O error.
        self.publish(storage, id, event, None).await?;
        history
    }

    pub(super) async fn cancel_run(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
    ) -> Result<()> {
        // Fence provider output and inspect its prior state under one agent lock.
        // A settled failure has no active generation, so cancellation must not
        // rewrite its durable error lifecycle.
        let prior = manager.cancel_if_running(id).await.map_err(manager_error)?;
        // The generation is fenced even if status persistence fails. Do not
        // keep its writer exempt from the idle budget after that failure.
        let canceled_turn = self.turn_id.take();
        self.running_children.clear();
        let Some(state) = prior else {
            return Ok(());
        };
        status(storage, id, "idle", false, None, self.owner.as_ref(), None).await?;
        let mut event =
            json!({"type":"turn_canceled","provider":state.provider,"reason":"aborted"});
        if let Some(turn) = canceled_turn {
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
    initial_title: Option<String>,
    owner: Option<&crate::lifecycle::execution::ExecutionOwner>,
    failure: Option<&crate::failure_diagnostics::FailureDiagnostic>,
) -> Result<()> {
    let timestamp = now();
    let owner = owner.cloned();
    let failure = failure.cloned();
    let agent_title = initial_title.clone();
    let record = storage
        .agents
        .update(id, move |record| {
            let previous_status = record.last_status.clone();
            record.last_status = status.into();
            if user_message {
                crate::agent_attention::foreground_start(record);
                if !record.extra.contains_key("lastUserMessageAt")
                    && record
                        .extra
                        .get("title")
                        .and_then(Value::as_str)
                        .is_none_or(|s| s.trim().is_empty())
                    && let Some(title) = &agent_title
                {
                    record.extra.insert("title".into(), json!(title));
                    if let Some(config) = record.extra.get_mut("config").filter(|v| v.is_object()) {
                        config["title"] = json!(title);
                    }
                }
            } else {
                let _ =
                    crate::agent_attention::on_status(record, Some(&previous_status), &timestamp);
            }
            if let Some((failure, recovery)) =
                failure.as_ref().and_then(|f| f.recovery.map(|r| (f, r)))
            {
                record.extra.insert(
                    "providerRecovery".into(),
                    json!({
                        "kind":"incomplete_tool_call", "provider":"pi", "turnId":failure.turn_id,
                        "phase":recovery.phase, "streamEnd":recovery.stream_end,
                        "stopReason":recovery.stop_reason, "executionResult":"unconfirmed",
                        "retryPolicy":"manual_reconcile", "recoverable":true
                    }),
                );
            } else if matches!(status, "idle" | "error") {
                // Starting the next turn is not evidence of reconciliation.
                record.extra.remove("providerRecovery");
            }
            if let Some(failure) = &failure {
                record
                    .extra
                    .insert("lastError".into(), json!(failure.summary()));
                record.metadata.insert(
                    crate::failure_diagnostics::METADATA_KEY.into(),
                    json!(failure),
                );
            } else if status == "error" {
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
                record
                    .metadata
                    .remove(crate::failure_diagnostics::METADATA_KEY);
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
    // A workspace title is optional and must not interrupt message delivery.
    if initial_title.is_some()
        && record.extra.get("background") != Some(&Value::Bool(true))
        && record.extra.get("internal") != Some(&Value::Bool(true))
        && let Some(title) = record.extra.get("title").filter(|v| v.is_string()).cloned()
        && let Some(ws_id) = &record.workspace_id
        && storage
            .workspaces
            .get(ws_id)
            .is_some_and(|ws| ws["title"].is_null() && ws["archivedAt"].is_null())
    {
        let _ = storage
            .workspaces
            .update(ws_id, move |ws| {
                if ws["title"].is_null() && ws["archivedAt"].is_null() {
                    ws["title"] = title;
                    ws["updatedAt"] = json!(now());
                }
                Ok(())
            })
            .await;
    }
    Ok(())
}
