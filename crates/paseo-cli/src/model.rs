//! Presentation DTOs only. Wire responses will be converted here by the adapter.
use crate::{CliError, args::ListArgs};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSnapshot {
    pub id: String,
    pub provider: String,
    pub status: String,
    pub cwd: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub runtime_info: Option<Value>,
    #[serde(default)]
    pub effective_thinking_option_id: Option<String>,
    #[serde(default)]
    pub archived_at: Option<String>,
    #[serde(default)]
    pub current_mode_id: Option<String>,
    #[serde(default)]
    pub background: bool,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub labels: Map<String, Value>,
    #[serde(default)]
    pub last_usage: Option<Value>,
    #[serde(default)]
    pub capabilities: Option<Value>,
    #[serde(default)]
    pub available_modes: Option<Vec<Value>>,
    #[serde(default)]
    pub pending_permissions: Vec<Value>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

fn normalized_model(model: Option<&str>) -> Option<&str> {
    model
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("default"))
}

impl AgentSnapshot {
    pub fn display_model(&self) -> Option<&str> {
        normalized_model(
            self.runtime_info
                .as_ref()
                .and_then(|v| v.get("model")?.as_str()),
        )
        .or_else(|| normalized_model(self.model.as_deref()))
    }
    pub fn thinking(&self) -> &str {
        self.effective_thinking_option_id
            .as_deref()
            .unwrap_or("auto")
    }
}

pub fn run_summary(agent: &AgentSnapshot) -> Value {
    let mut value = json!({
        "agentId": agent.id,
        "status": if agent.status == "running" { "running" } else { "created" },
        "provider": agent.provider,
        "cwd": agent.cwd,
    });
    // JSON.stringify drops the original's undefined title.
    if let Some(title) = &agent.title {
        value["title"] = json!(title);
    }
    value
}

pub fn inspect_summary(agent: &AgentSnapshot) -> Value {
    let usage = agent.last_usage.as_ref().map(|v| json!({
        "InputTokens": v.get("inputTokens").filter(|v| !v.is_null()).unwrap_or(&json!(0)),
        "OutputTokens": v.get("outputTokens").filter(|v| !v.is_null()).unwrap_or(&json!(0)),
        "CachedTokens": v.get("cachedInputTokens").filter(|v| !v.is_null()).unwrap_or(&json!(0)),
        "CostUsd": v.get("totalCostUsd").filter(|v| !v.is_null()).unwrap_or(&json!(0)),
    }));
    let caps = agent.capabilities.as_ref().map(|v| json!({
        "Streaming": v.get("supportsStreaming").and_then(Value::as_bool).unwrap_or(false),
        "Persistence": v.get("supportsSessionPersistence").and_then(Value::as_bool).unwrap_or(false),
        "DynamicModes": v.get("supportsDynamicModes").and_then(Value::as_bool).unwrap_or(false),
        "McpServers": v.get("supportsMcpServers").and_then(Value::as_bool).unwrap_or(false),
    }));
    let mut summary = json!({
        "Id": agent.id,
        "Name": agent.title.as_deref().unwrap_or("-"),
        "Provider": agent.provider,
        "Model": agent.display_model().unwrap_or("-"),
        "Thinking": agent.thinking(),
        "Status": agent.status,
        "Archived": agent.archived_at.is_some(),
        "ArchivedAt": agent.archived_at,
        "Mode": agent.current_mode_id.as_deref().unwrap_or("default"),
        "Cwd": agent.cwd,
        "CreatedAt": agent.created_at,
        "UpdatedAt": agent.updated_at,
        "LastUsage": usage,
        "Capabilities": caps,
        "AvailableModes": agent.available_modes.as_ref().map(|modes| modes.iter().map(|v| {
            let mut entry = Map::new();
            for key in ["id", "label"] { if let Some(value) = v.get(key) { entry.insert(key.into(), value.clone()); } }
            Value::Object(entry)
        }).collect::<Vec<_>>()),
        "PendingPermissions": agent.pending_permissions.iter().map(|v| {
            let mut entry = Map::new();
            if let Some(id) = v.get("id") { entry.insert("id".into(), id.clone()); }
            entry.insert("tool".into(), v.get("name").filter(|v| !v.is_null()).cloned().unwrap_or(json!("unknown")));
            Value::Object(entry)
        }).collect::<Vec<_>>(),
        "Worktree": agent.labels.get("paseo.worktree"),
        "ParentAgentId": agent.labels.get("paseo.parent-agent-id"),
    });
    // The daemon already persists the provider's terminal failure as `lastError`.
    // Surface it to CLI callers (supervisors filter/attribute failures by cause)
    // without adding a meaningless null to healthy agents.
    if let Some(error) = agent.last_error.as_deref().filter(|s| !s.trim().is_empty()) {
        summary["LastError"] = json!(error);
    }
    if let Some(failure) = agent.metadata.get("paseo.lastFailure") {
        summary["LastFailure"] = failure.clone();
    }
    summary
}

pub fn list_fetch_options(args: &ListArgs) -> Result<Value, CliError> {
    let mut options = Map::new();
    if !args.global && !args.all {
        options.insert("scope".into(), json!("active"));
    }
    let mut filter = Map::new();
    if args.all {
        filter.insert("includeArchived".into(), json!(true));
    }
    if args.background || args.all {
        filter.insert("includeBackground".into(), json!(true));
    }
    if !args.label.is_empty() {
        let mut labels = Map::new();
        for label in &args.label {
            let Some((key, value)) = label.split_once('=').filter(|(k, _)| !k.trim().is_empty())
            else {
                return Err(CliError {
                    code: "INVALID_LABEL".into(),
                    message: format!("Invalid label format: {label}"),
                    details: Some("Labels must include a non-empty key in key=value format".into()),
                });
            };
            labels.insert(key.to_owned(), json!(value));
        }
        filter.insert("labels".into(), Value::Object(labels));
    }
    if let Some(thinking) = &args.thinking {
        if thinking.trim().is_empty() {
            return Err(CliError::new(
                "INVALID_THINKING_OPTION",
                "--thinking cannot be empty",
            ));
        }
        filter.insert("thinkingOptionId".into(), json!(thinking.trim()));
    }
    if !filter.is_empty() {
        options.insert("filter".into(), Value::Object(filter));
    }
    Ok(Value::Object(options))
}

pub fn list_summary(
    agents: &[AgentSnapshot],
    args: &ListArgs,
    now_ms: i64,
    user_home: &str,
) -> Value {
    // list_fetch_options validates labels before any connection is opened.
    let labels: std::collections::BTreeMap<_, _> = args
        .label
        .iter()
        .filter_map(|s| s.split_once('='))
        .collect();
    let mut agents: Vec<_> = agents
        .iter()
        .filter(|agent| {
            (args.all || agent.archived_at.is_none())
                && labels
                    .iter()
                    .all(|(k, v)| agent.labels.get(*k).and_then(Value::as_str) == Some(*v))
        })
        .collect();
    fn rank(status: &str) -> u16 {
        match status {
            "running" => 0,
            "idle" => 1,
            _ => 999,
        }
    }
    agents.sort_by(|a, b| {
        rank(&a.status)
            .cmp(&rank(&b.status))
            .then_with(|| timestamp_ms(&b.created_at).cmp(&timestamp_ms(&a.created_at)))
    });
    Value::Array(
        agents
            .into_iter()
            .map(|a| {
                let provider = a
                    .display_model()
                    .map_or_else(|| a.provider.clone(), |m| format!("{}/{m}", a.provider));
                json!({
                    "id": a.id,
                    "shortId": a.id.chars().take(7).collect::<String>(),
                    "name": a.title.as_deref().unwrap_or("-"),
                    "provider": provider,
                    "thinking": a.thinking(),
                    "status": a.status,
                    "cwd": abbreviate_home(&a.cwd, user_home),
                    "created": relative_age(&a.created_at, now_ms),
                    "background": a.background,
                    "labels": a.labels,
                    "workspaceId": a.workspace_id,
                })
            })
            .collect(),
    )
}

pub fn timestamp_ms(value: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|d| d.timestamp_millis())
}

fn relative_age(created: &str, now_ms: i64) -> String {
    let Some(created) = timestamp_ms(created) else {
        return "NaN days ago".into();
    };
    let seconds = (now_ms - created).div_euclid(1000);
    if seconds < 60 {
        "just now".into()
    } else if seconds < 3600 {
        format!("{} minutes ago", seconds / 60)
    } else if seconds < 86400 {
        format!("{} hours ago", seconds / 3600)
    } else {
        format!("{} days ago", seconds / 86400)
    }
}

fn abbreviate_home(cwd: &str, home: &str) -> String {
    if !home.is_empty()
        && let Some(suffix) = cwd.strip_prefix(home)
    {
        return format!("~{suffix}");
    }
    cwd.into()
}

pub fn send_no_wait_summary(agent_id: &str, receipt: &Value) -> Value {
    let pending = receipt["startupPending"] == true && receipt["messageId"].is_string();
    let status =
        receipt["deliveryStatus"]
            .as_str()
            .unwrap_or(if pending { "admitted" } else { "sent" });
    let message = if pending {
        "Message admitted. Provider startup is pending. Check the queue and timeline for the outcome."
    } else if status == "queued" {
        receipt["guidance"]
            .as_str()
            .unwrap_or("Message queued for delivery after the current turn ends")
    } else {
        "Message sent, not waiting for completion"
    };
    let mut result = json!({"agentId":agent_id, "status":status, "message":message});
    if pending {
        result["messageId"] = receipt["messageId"].clone();
    }
    if let Some(behavior) = receipt
        .get("activeTurnBehavior")
        .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
    {
        result["activeTurnBehavior"] = behavior.clone();
    }
    result
}

pub fn short_id(agent_id: &str) -> String {
    agent_id.chars().take(7).collect()
}

pub fn workspace_summary(value: &Value) -> Value {
    let mut result = Map::new();
    for (output, input) in [
        ("workspaceId", "id"),
        ("project", "projectDisplayName"),
        ("name", "name"),
        ("cwd", "workspaceDirectory"),
    ] {
        if let Some(value) = value.get(input) {
            result.insert(output.into(), value.clone());
        }
    }
    result.insert(
        "isolation".into(),
        json!(
            if value.get("workspaceKind").and_then(Value::as_str) == Some("worktree") {
                "worktree"
            } else {
                "local"
            }
        ),
    );
    result.insert(
        "background".into(),
        json!(value.get("background").and_then(Value::as_bool) == Some(true)),
    );
    Value::Object(result)
}

pub fn project_summary(value: &Value) -> Value {
    let mut result = Map::new();
    for (output, input) in [
        ("projectId", "projectId"),
        ("name", "projectDisplayName"),
        ("kind", "projectKind"),
        ("path", "projectRootPath"),
    ] {
        if let Some(value) = value.get(input) {
            result.insert(output.into(), value.clone());
        }
    }
    Value::Object(result)
}

#[cfg(test)]
#[path = "model_tests.rs"]
mod model_tests;
