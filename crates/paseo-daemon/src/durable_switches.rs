//! Provider-switch operations owned by the durable timeline's single writer.
use super::*;
use paseo_storage::{ProviderSwitchInput, ProviderSwitchPhase};

pub(super) enum SwitchCommand {
    // These typed commands are wired here before the public lifecycle calls them.
    // Keeping the public feature closed is intentional until queue/legacy passes.
    Begin(Box<ProviderSwitchInput>),
    Commit {
        intent_id: String,
        event: Value,
        target_persistence: Option<Option<Value>>,
    },
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "public switch lifecycle is gated")
    )]
    Complete(String),
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "public switch lifecycle is gated")
    )]
    Abandon(String),
    Recover,
    EmptySegment,
}

fn persistence_id(handle: &Value) -> Option<&str> {
    ["native_id", "id", "sessionId"]
        .into_iter()
        .find_map(|key| handle.get(key).and_then(Value::as_str))
}

fn target_resume(provider: &str, cwd: &str, handle: Option<&Value>) -> Result<Option<Value>> {
    if provider == "pi" {
        // Pi is normalized with the home/Agent path boundary by the caller.
        return Err(DispatchError::internal(
            "Invalid provider switch persistence",
        ));
    }
    let Some(handle) = handle else {
        return Ok(None);
    };
    if handle["provider"] != provider || handle.get("cwd").is_some_and(|value| value != cwd) {
        return Err(DispatchError::internal(
            "Invalid provider switch persistence",
        ));
    }
    let native_id = persistence_id(handle)
        .filter(|id| !id.is_empty() && id.len() <= 1024)
        .ok_or_else(|| DispatchError::internal("Invalid provider switch persistence"))?;
    let resume: paseo_providers::ResumeHandle = serde_json::from_value(json!({
        "provider":provider,"native_id":native_id,"cwd":cwd,
    }))
    .map_err(|_| DispatchError::internal("Invalid provider switch persistence"))?;
    Ok(Some(
        serde_json::to_value(resume).expect("native resume handle"),
    ))
}

impl State {
    pub(super) fn marker_wire(&self, id: &str, row: &TimelineRow) -> Value {
        reply(
            "agent_stream",
            json!({"agentId":id,"timestamp":row.entry.timestamp,
            "seq":row.seq,"epoch":self.epoch,"event":{"type":"timeline",
            "provider":row.entry.extra["provider"],"item":row.entry.item}}),
        )
    }

    pub(super) async fn switch(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
        operation: SwitchCommand,
    ) -> Result<Value> {
        // A storage error may happen after the control-file commit point. Every
        // subsequent command must reload/replay instead of trusting stale state.
        let result = self.switch_inner(storage, manager, id, operation).await;
        if result.is_err() {
            self.loaded = false;
        }
        result
    }

    async fn switch_inner(
        &mut self,
        storage: &Storage,
        manager: &AgentManager,
        id: &str,
        operation: SwitchCommand,
    ) -> Result<Value> {
        match operation {
            SwitchCommand::EmptySegment => {
                if manager.get(id).await.map_err(runs::manager_error)?.phase != AgentPhase::Idle {
                    return Err(DispatchError::conflict("Agent is already running"));
                }
                if self.control.provider_switch.is_some()
                    || self.control.active_segment_start_seq == 0
                {
                    return Ok(Value::Null);
                }
                let start = self.control.active_segment_start_seq;
                let head = self.head;
                let path = storage
                    .home
                    .path()
                    .join("timelines")
                    .join(format!("{id}.jsonl"));
                // Scan the committed history with bounded memory. An evicted user
                // receipt must still make the segment ineligible for retry.
                tokio::task::spawn_blocking(move || {
                    let mut marker = Value::Null;
                    scan_history(&path, head, |row| {
                        if row.seq == start && row.entry.item["type"] == "provider_switch" {
                            marker =
                                json!({"seq":start,"fromProvider":row.entry.item["fromProvider"]});
                        }
                        if row.seq > start && row.entry.item["type"] == "user_message" {
                            marker = Value::Null;
                            return Ok(false);
                        }
                        Ok(true)
                    })?;
                    Ok(marker)
                })
                .await
                .map_err(|_| DispatchError::internal("Timeline reader failed"))?
            }
            SwitchCommand::Begin(input) => {
                let record = storage
                    .agents
                    .get(id)
                    .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
                if record.archived_at.is_some() {
                    return Err(DispatchError::conflict("Agent is archived"));
                }
                if record.provider != input.from_provider || record.cwd != input.to_config["cwd"] {
                    return Err(DispatchError::conflict("Provider switch source changed"));
                }
                let state = manager.get(id).await.map_err(runs::manager_error)?;
                if state.phase != AgentPhase::Idle {
                    return Err(DispatchError::conflict("Agent is already running"));
                }
                let intent = storage
                    .timelines
                    .begin_provider_switch(id, &Uuid::new_v4().to_string(), *input)
                    .await?;
                self.control.provider_switch = Some(intent.clone());
                Ok(serde_json::to_value(intent).expect("switch intent"))
            }
            SwitchCommand::Commit {
                intent_id,
                event,
                target_persistence,
            } => {
                // Bound and validate before persistence; no wire shape can make
                // a durable marker that this daemon cannot later read.
                let event = DurableTimeline::validate_event(event)?;
                if event["type"] != "timeline" || event["item"]["type"] != "provider_switch" {
                    return Err(DispatchError::invalid("Expected provider switch marker"));
                }
                let marker = TimelineEntry {
                    timestamp: now(),
                    item: event["item"].clone(),
                    extra: BTreeMap::from([("provider".into(), event["provider"].clone())]),
                };
                let mut candidate = self.view.clone();
                if self
                    .control
                    .provider_switch
                    .as_ref()
                    .is_some_and(|intent| intent.id == intent_id && intent.marker_seq.is_none())
                {
                    candidate = self
                        .append_candidate(TimelineRow {
                            seq: self.head + 1,
                            entry: marker.clone(),
                        })
                        .await?;
                }
                let row = storage
                    .timelines
                    .commit_provider_switch(id, &intent_id, marker, target_persistence)
                    .await?;
                let Some(row) = row else {
                    return Ok(Value::Null);
                };
                self.control = storage.timelines.control(id).await?;
                let wire = self.marker_wire(id, &row);
                if row.seq > self.head {
                    if candidate.head() != row.seq {
                        return Err(DispatchError::internal("Marker requires recovery"));
                    }
                    let manifest = storage.timelines.snapshot(id).await?;
                    if manifest.head != row.seq {
                        return Err(DispatchError::internal("Marker requires recovery"));
                    }
                    self.view = candidate;
                    self.manifest = Some(manifest);
                    self.retain(row)?;
                    self.fanout(&wire);
                }
                Ok(wire)
            }
            SwitchCommand::Abandon(intent_id) => {
                storage
                    .timelines
                    .abandon_provider_switch(id, &intent_id)
                    .await?;
                self.control = storage.timelines.control(id).await?;
                Ok(Value::Null)
            }
            SwitchCommand::Complete(intent_id) => {
                storage
                    .timelines
                    .complete_provider_switch(id, &intent_id)
                    .await?;
                self.control = storage.timelines.control(id).await?;
                Ok(Value::Null)
            }
            SwitchCommand::Recover => {
                let Some(intent) = self.control.provider_switch.clone() else {
                    return Ok(Value::Null);
                };
                match intent.phase {
                    ProviderSwitchPhase::Preparing => {
                        storage
                            .timelines
                            .abandon_provider_switch(id, &intent.id)
                            .await?;
                    }
                    ProviderSwitchPhase::MarkerCommitted => {
                        if manager
                            .get(id)
                            .await
                            .is_ok_and(|state| state.phase == AgentPhase::Running)
                        {
                            return Err(DispatchError::conflict("Agent is already running"));
                        }
                        let input = intent.input;
                        // The provider config is not permitted to move an Agent
                        // to another workspace/cwd during crash repair.
                        let current = storage
                            .agents
                            .get(id)
                            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
                        if input.to_config["cwd"] != current.cwd {
                            return Err(DispatchError::internal(
                                "Invalid provider switch recovery config",
                            ));
                        }
                        let to_provider = input.to_provider.clone();
                        let target_resume = if input.to_provider == "pi" {
                            let handle = input.target_persistence.as_ref().ok_or_else(|| {
                                DispatchError::internal("Invalid Pi session persistence")
                            })?;
                            let handle = crate::pi_sessions::normalize_resume(
                                storage.home.path(),
                                id,
                                &current.cwd,
                                handle,
                            )?;
                            if handle["nativeHandle"]
                                == json!(crate::pi_sessions::default_file(storage.home.path(), id))
                            {
                                return Err(DispatchError::internal(
                                    "Invalid Pi session persistence",
                                ));
                            }
                            crate::pi_sessions::validate_resume_file(&handle).await?;
                            Some(handle)
                        } else {
                            target_resume(
                                &input.to_provider,
                                &current.cwd,
                                input.target_persistence.as_ref(),
                            )?
                        };
                        storage
                            .agents
                            .update(id, move |record| {
                                if let Some(previous) = input.from_persistence {
                                    let sessions = record
                                        .extra
                                        .entry("previousSessions".into())
                                        .or_insert_with(|| json!([]))
                                        .as_array_mut()
                                        .ok_or(paseo_storage::StorageError::Invalid(
                                            "invalid previous sessions",
                                        ))?;
                                    if !sessions.iter().any(|value| {
                                        value["provider"] == previous["provider"]
                                            && persistence_id(value) == persistence_id(&previous)
                                    }) {
                                        sessions.push(previous);
                                    }
                                }
                                record.provider = input.to_provider;
                                // Node replaces the provider-owned config in full;
                                // preserve unrelated Agent labels/metadata/title.
                                record
                                    .extra
                                    .insert("config".into(), input.to_config.clone());
                                for key in ["model", "modeId", "thinkingOptionId"] {
                                    match input.to_config.get(key).filter(|value| !value.is_null())
                                    {
                                        Some(value) => {
                                            record.extra.insert(key.into(), value.clone());
                                        }
                                        None => {
                                            record.extra.remove(key);
                                        }
                                    }
                                }
                                record.extra.insert(
                                    "lastModeId".into(),
                                    input
                                        .to_config
                                        .get("modeId")
                                        .cloned()
                                        .unwrap_or(Value::Null),
                                );
                                record.extra.remove("providerResume");
                                record.extra.remove("providerFreshSessionId");
                                record.extra.remove("importedHandleId");
                                if let Some(persistence) = target_resume {
                                    record.extra.insert("providerResume".into(), persistence);
                                }
                                for key in ["controls", "runtimeInfo", "sessionMetrics"] {
                                    record.extra.remove(key);
                                }
                                record.last_status = "closed".into();
                                record.updated_at = now();
                                Ok(())
                            })
                            .await?
                            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
                        // At startup there is no manager cell yet. A runtime
                        // repair updates an idle cell and fences its old tokens.
                        match manager.restore_provider(id, &to_provider).await {
                            Ok(()) | Err(ManagerError::NotFound) => {}
                            Err(error) => return Err(runs::manager_error(error)),
                        }
                        storage
                            .timelines
                            .complete_provider_switch(id, &intent.id)
                            .await?;
                    }
                }
                self.control = storage.timelines.control(id).await?;
                Ok(Value::Null)
            }
        }
    }
}
