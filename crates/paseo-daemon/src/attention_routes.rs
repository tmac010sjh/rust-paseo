//! Attention RPCs share the existing per-Agent lifecycle lane and durable writer.
use super::*;
use crate::agent_attention::Mutation;

fn ids(value: &Value) -> Vec<&str> {
    if let Some(id) = value.as_str() {
        vec![id]
    } else {
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect()
    }
}

impl SessionDispatcher {
    pub(super) async fn clear_agent_attention(&self, request: &Value) -> Result<Value> {
        let ids = ids(&request["agentId"]);
        // Validate the entire batch before clearing any member.
        if ids.iter().any(|id| self.storage().agents.get(id).is_none()) {
            return Err(DispatchError::not_found("Agent not found"));
        }
        let mut agents = Vec::new();
        for id in ids {
            let _guard = self.agent_locks.lock(id.to_owned()).await;
            self.timeline.attention(id, Mutation::Clear).await?;
            let record = self
                .storage()
                .agents
                .get(id)
                .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
            agents.push(self.agent_snapshot(&record).await?);
        }
        Ok(reply(
            "clear_agent_attention_response",
            json!({"requestId":request["requestId"].as_str().unwrap_or("untracked"),"agentId":request["agentId"],"agents":agents}),
        ))
    }

    pub(super) async fn clear_workspace_attention(&self, request: &Value) -> Result<Value> {
        let mut results = Vec::new();
        for workspace_id in ids(&request["workspaceId"]) {
            let mut cleared = Vec::new();
            let result: Result<()> = async {
                let (_guard, _project) = self.directory.lock_workspace(workspace_id).await?;
                for record in self
                    .storage()
                    .agents
                    .list_by_workspaces(&[workspace_id], false)
                {
                    let id = &record.id;
                    let _agent_guard = self.agent_locks.lock(id.to_owned()).await;
                    let Some(current) = self.storage().agents.get(id) else {
                        continue;
                    };
                    if current.workspace_id.as_deref() != Some(workspace_id)
                        || current.archived_at.is_some()
                        || current.extra.get("internal") == Some(&Value::Bool(true))
                        || current.extra.get("attentionReason").and_then(Value::as_str)
                            == Some("permission")
                        || !self.providers.pending_permissions(id).await.is_empty()
                    {
                        continue;
                    }
                    if self.timeline.attention(id, Mutation::Clear).await? {
                        cleared.push(id.to_owned());
                    }
                }
                Ok(())
            }
            .await;
            let error = result.err().map(|error| error.message);
            results.push(json!({"workspaceId":workspace_id,"clearedAgentIds":cleared,"success":error.is_none(),"error":error}));
        }
        let cleared: Vec<_> = results
            .iter()
            .flat_map(|r| r["clearedAgentIds"].as_array().unwrap())
            .cloned()
            .collect();
        let errors: Vec<_> = results.iter().filter_map(|r| r["error"].as_str()).collect();
        Ok(reply(
            "workspace.clear_attention.response",
            json!({"requestId":request["requestId"],"workspaceId":request["workspaceId"],"clearedAgentIds":cleared,"results":results,"success":errors.is_empty(),"error":if errors.is_empty(){Value::Null}else{json!(errors.join("; "))}}),
        ))
    }

    pub(super) async fn mark_workspace_unread(&self, request: &Value) -> Result<Value> {
        let workspace_id = text(request, "workspaceId")?;
        let result: Result<String> = async {
            let (_guard, _project) = self.directory.lock_workspace(workspace_id).await?;
            let mut agents = Vec::new();
            for record in self
                .storage()
                .agents
                .list_by_workspaces(&[workspace_id], false)
            {
                if record.extra.get("internal") != Some(&Value::Bool(true)) {
                    agents.push(self.agent_snapshot(&record).await?);
                }
            }
            let by_id: std::collections::HashMap<_, _> = agents
                .iter()
                .filter_map(|a| Some((a["id"].as_str()?, a)))
                .collect();
            let mut candidates: Vec<_> = agents
                .iter()
                .filter(|a| {
                    a["archivedAt"].is_null()
                        && a["background"] != true
                        && a["requiresAttention"] != true
                        && matches!(a["status"].as_str(), Some("idle" | "closed" | "error"))
                        && a["pendingPermissions"].as_array().is_none_or(Vec::is_empty)
                        && crate::workspace_activity::root(a, &by_id)
                            .is_some_and(|root| root["id"] == a["id"])
                })
                .collect();
            let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
                .expect("compiled ICU collation data");
            candidates.sort_by(|a, b| {
                b["updatedAt"]
                    .as_str()
                    .cmp(&a["updatedAt"].as_str())
                    .then_with(|| {
                        collator.compare(a["id"].as_str().unwrap(), b["id"].as_str().unwrap())
                    })
            });
            let id = candidates
                .first()
                .and_then(|a| a["id"].as_str())
                .ok_or_else(|| {
                    DispatchError::conflict("Workspace has no read agent to mark unread")
                })?;
            let _agent_guard = self.agent_locks.lock(id.to_owned()).await;
            if !self.providers.pending_permissions(id).await.is_empty() {
                return Err(DispatchError::conflict(
                    "Agent is no longer settled and read",
                ));
            }
            self.timeline.attention(id, Mutation::MarkUnread).await?;
            Ok(id.to_owned())
        }
        .await;
        let (marked, error) = match result {
            Ok(id) => (Some(id), None),
            Err(error) => (None, Some(error.message)),
        };
        Ok(reply(
            "workspace.mark_unread.response",
            json!({"requestId":request["requestId"],"workspaceId":workspace_id,"markedAgentId":marked,"success":error.is_none(),"error":error}),
        ))
    }
}
