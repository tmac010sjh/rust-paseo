//! First-turn switch transactions and queued delivery. Public admission remains
//! gated until legacy-client history contracts have passed their own gates.
use super::*;
use crate::provider_handoff::{self, HandoffInput};
use paseo_storage::ProviderSwitchInput;

fn session_id(persistence: Option<&Value>) -> Option<&str> {
    let handle = persistence?;
    ["native_id", "sessionId", "id"]
        .into_iter()
        .find_map(|key| handle[key].as_str())
}

fn target_record(source: &AgentRecord, settings: &Value) -> Result<AgentRecord> {
    let provider = settings["provider"]
        .as_str()
        .ok_or_else(|| DispatchError::invalid("Invalid switch provider"))?;
    if !matches!(provider, "pi" | "claude" | "codex") {
        return Err(DispatchError::unsupported("Unsupported switch provider"));
    }
    if settings["providerOptions"]
        .as_object()
        .is_some_and(|options| !options.is_empty())
    {
        return Err(DispatchError::unsupported(
            "Provider options are not integrated yet",
        ));
    }
    let mut target = source.clone();
    target.provider = provider.into();
    // Provider-owned fields must never leak from the old native session.
    for key in [
        "providerResume",
        "importedHandleId",
        "model",
        "modeId",
        "thinkingOptionId",
        "runtimeInfo",
        "controls",
        "sessionMetrics",
    ] {
        target.extra.remove(key);
    }
    let mut config = json!({"provider":provider,"cwd":source.cwd});
    for key in ["toolPolicy", "systemPrompt", "mcpServers"] {
        if let Some(value) = source
            .extra
            .get("config")
            .and_then(|config| config.get(key))
        {
            config[key] = value.clone();
        }
    }
    for key in ["title", "internal"] {
        if let Some(value) = source.extra.get(key) {
            config[key] = value.clone();
        }
    }
    for key in ["model", "modeId", "thinkingOptionId"] {
        if let Some(value) = settings[key].as_str().filter(|value| !value.is_empty()) {
            config[key] = json!(value);
            target.extra.insert(key.into(), json!(value));
        }
    }
    target.extra.insert("config".into(), config);
    Ok(target)
}

impl ProviderRuns {
    /// Caller holds this Agent's request lock, including preparation, commit and
    /// first-turn admission. No prompt can reach the target before its receipt.
    pub(super) async fn switch_first_turn(&self, id: &str, turn: &QueuedTurn) -> Result<()> {
        let settings = turn
            .provider_switch
            .as_ref()
            .ok_or_else(|| DispatchError::invalid("Missing provider switch"))?;
        if turn.text.is_empty()
            || turn.text.len() > 16 * 1024
            || turn.message_id.as_deref().is_none_or(str::is_empty)
        {
            return Err(DispatchError::invalid("Invalid provider switch prompt"));
        }
        self.visible_queue_agent(id)?;
        // A previous cancelled/failed attempt may have reached the durable redo
        // commit point. Repair it before reading the source configuration.
        self.inner.timeline.reconcile_provider_switch(id).await?;
        let source = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let retry = if source.provider == settings.provider.as_str() {
            Some(
                self.inner
                    .timeline
                    .empty_provider_switch_segment(id)
                    .await?
                    .ok_or_else(|| DispatchError::conflict("Agent is already on provider"))?,
            )
        } else {
            None
        };
        let target = if retry.is_some() {
            (*source).clone()
        } else {
            target_record(
                &source,
                &serde_json::to_value(settings).expect("switch settings"),
            )?
        };
        let permit = self
            .inner
            .processes
            .clone()
            .try_acquire_owned()
            .map_err(|_| DispatchError::conflict("Provider process limit reached"))?;
        let prepared = if target.provider == "pi" {
            PreparedTarget::Pi(Box::new(self.prepare_pi(&target, retry.is_none()).await?))
        } else {
            let env = source
                .extra
                .get("env")
                .and_then(|value| serde_json::from_value(value.clone()).ok())
                .unwrap_or_default();
            PreparedTarget::Codec(
                self.prepare_codec(
                    &target,
                    self.inner.storage.home.path().join("provider-home"),
                    env,
                )
                .await?,
            )
        };
        let committed = if let Some(marker) = retry {
            self.switch_handoff(&source, &target.provider, Some(&marker))
                .await
        } else {
            self.commit_prepared_switch(&source, &target, turn, &prepared)
                .await
        };
        let handoff = match committed {
            Ok(handoff) => handoff,
            Err(error) => {
                prepared.close().await;
                // This operation is safe on both sides of the storage commit:
                // preparing abandons; committed repairs the target and marker.
                // A repair failure retains the intent for retry/startup.
                self.inner.timeline.reconcile_provider_switch(id).await?;
                return Err(error);
            }
        };
        let record = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let admission = self.admit_batch(&record, std::slice::from_ref(turn)).await;
        let (token, turn_id, prompt) = match admission {
            Ok(admitted) => admitted,
            Err(error) => {
                prepared.close().await;
                return Err(error);
            }
        };
        let prompt = provider_handoff::render(&handoff, &prompt);
        let provider = match self
            .send_prepared(&record, prepared, &prompt, &turn_id, token)
            .await
        {
            Ok(provider) => provider,
            Err(error) => {
                self.inner.timeline.finish_run(id, token, json!({"type":"turn_failed","provider":record.provider,"turnId":turn_id,"error":"Provider first turn failed"})).await?;
                return Err(error);
            }
        };
        self.activate(&record, provider, token, turn_id, permit)
            .await;
        Ok(())
    }

    pub(super) async fn run_queued_switch(&self, id: &str, turn: &QueuedTurn) -> Result<()> {
        self.inner.timeline.reconcile_provider_switch(id).await?;
        let source = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let settings = turn.provider_switch.as_ref().expect("queued switch");
        if source.provider != settings.provider.as_str()
            || self
                .inner
                .timeline
                .empty_provider_switch_segment(id)
                .await?
                .is_some()
        {
            return self.switch_first_turn(id, turn).await;
        }
        // The queue can contain several switches to the same target. Once its
        // first prompt is admitted, subsequent ones apply settings and send an
        // ordinary prompt; they neither create another marker nor repeat history.
        let settings = serde_json::to_value(settings).expect("switch settings");
        if settings["providerOptions"]
            .as_object()
            .is_some_and(|options| !options.is_empty())
        {
            return Err(DispatchError::unsupported(
                "Provider options are not integrated yet",
            ));
        }
        if let Some(mode) = settings["modeId"].as_str().filter(|mode| !mode.is_empty()) {
            parse_permission_mode(mode)?;
        }
        let mut changes = BTreeMap::new();
        for key in ["model", "modeId", "thinkingOptionId"] {
            if let Some(value) = settings[key].as_str().filter(|value| !value.is_empty()) {
                changes.insert(key.to_owned(), json!(value));
            }
        }
        if !changes.is_empty() {
            self.inner
                .storage
                .agents
                .update(id, move |record| {
                    for (key, value) in changes {
                        record.extra.insert(key.clone(), value.clone());
                        if let Some(config) = record
                            .extra
                            .get_mut("config")
                            .and_then(Value::as_object_mut)
                        {
                            config.insert(key, value);
                        }
                    }
                    record.updated_at = crate::dispatch::now();
                    Ok(())
                })
                .await?;
        }
        self.start_plain_batch_locked(id, std::slice::from_ref(turn))
            .await
    }

    async fn switch_handoff(
        &self,
        source: &AgentRecord,
        to_provider: &str,
        marker: Option<&Value>,
    ) -> Result<Value> {
        let id = &source.id;
        let page = self
            .inner
            .timeline
            .fetch(
                &json!({"agentId":id,"direction":"tail","limit":80,"wholeTurns":true}),
                json!({"provider":source.provider}),
            )
            .await?;
        let mut rows = page["payload"]["entries"]
            .as_array()
            .cloned()
            .ok_or_else(|| DispatchError::internal("Invalid switch history"))?;
        if let Some(marker) = marker {
            rows.retain(|row| row["seqEnd"].as_u64() < marker["seq"].as_u64());
        }
        Ok(provider_handoff::build(&HandoffInput {
            rows,
            has_older: page["payload"]["hasOlder"] == true,
            from_provider: marker
                .and_then(|marker| marker["fromProvider"].as_str())
                .unwrap_or(&source.provider)
                .to_owned(),
            to_provider: to_provider.to_owned(),
            agent_title: source
                .extra
                .get("title")
                .and_then(Value::as_str)
                .map(str::to_owned),
            cwd: Some(source.cwd.clone()),
            budget_chars: None,
        }))
    }

    async fn commit_prepared_switch(
        &self,
        source: &AgentRecord,
        target: &AgentRecord,
        turn: &QueuedTurn,
        prepared: &PreparedTarget,
    ) -> Result<Value> {
        let id = &source.id;
        let handoff = self.switch_handoff(source, &target.provider, None).await?;
        let persistence = prepared.persistence();
        let from_model = source
            .extra
            .get("runtimeInfo")
            .and_then(|info| info["model"].as_str())
            .or_else(|| source.extra.get("model").and_then(Value::as_str))
            .map(str::to_owned);
        let input = ProviderSwitchInput {
            message_id: turn.message_id.clone().expect("validated switch message"),
            from_provider: source.provider.clone(),
            from_persistence: source.extra.get("providerResume").cloned(),
            from_model: from_model.clone(),
            to_provider: target.provider.clone(),
            to_config: target.extra["config"].clone(),
            target_persistence: persistence.clone(),
            context: handoff["summary"].clone(),
        };
        let marker = json!({"type":"timeline","provider":target.provider,"item":{"type":"provider_switch",
            "fromProvider":source.provider,"toProvider":target.provider,"fromModel":from_model,"toModel":target.extra.get("model"),
            "fromSessionId":session_id(source.extra.get("providerResume")),"toSessionId":session_id(persistence.as_ref()),"context":handoff["summary"]}});
        let intent = self.inner.timeline.begin_provider_switch(id, input).await?;
        self.inner
            .timeline
            .commit_provider_switch(id, &intent.id, marker, persistence)
            .await?;
        // Single-writer recovery also performs the normal target config commit,
        // manager fencing and source identity cleanup. It sends no prompt.
        self.inner.timeline.reconcile_provider_switch(id).await?;
        Ok(handoff)
    }
}
