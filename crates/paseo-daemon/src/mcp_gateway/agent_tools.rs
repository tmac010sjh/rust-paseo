//! MCP projections of the daemon's agent RPCs. Never forward an internal RPC
//! envelope, a queue rejection, or an unprojected storage row as a tool result.
use std::sync::Arc;

use serde_json::{Value, json};

use super::{Tool, ToolError, dispatch_tool, tool_request_id};
use crate::dispatch::SessionDispatcher;
use crate::persistent_directory::PersistentDirectory;

pub(super) fn register(tools: &mut Vec<Tool>, dispatcher: &Arc<SessionDispatcher>) {
    let list = dispatcher.clone();
    tools.push(Tool::new(
        "list_agents",
        "List compact agent summaries, optionally filtered by directory, workspace or query.",
        json!({"type":"object", "properties":{
            "query":{"type":"string","maxLength":4096},
            "workspaceId":{"type":"string","minLength":1,"maxLength":200},
            "cwd":{"type":"string","minLength":1,"maxLength":4096},
            "includeArchived":{"type":"boolean"},"includeBackground":{"type":"boolean"},
            "limit":{"type":"integer","minimum":1,"maximum":100}
        },"additionalProperties":false}),
        move |mut args| {
            let dispatcher = list.clone();
            async move {
                let limit = page_limit(&args, 20);
                let include_background = args["includeBackground"] == true;
                let filter = args.as_object_mut().expect("validated arguments");
                filter.remove("limit");
                filter.remove("includeBackground");
                let response = dispatch_tool(&dispatcher, json!({
                    "type":"fetch_agents_request", "requestId":tool_request_id(),
                    "order":"attention", "filter":filter, "includeBackground":include_background,
                    "page":{"limit":limit}
                })).await?;
                let payload = &response["payload"];
                let agents: Vec<_> = payload["entries"]
                    .as_array()
                    .ok_or_else(invalid_response)?
                    .iter()
                    .map(|entry| list_item(&entry["agent"]))
                    .collect();
                Ok(
                    json!({"agents":agents, "totalCount":payload["pageInfo"]["totalCount"],
                    "hasMore":payload["pageInfo"]["hasMore"]}),
                )
            }
        },
    ));

    let create = dispatcher.clone();
    tools.push(Tool::new(
        "create_agent",
        "Create an agent in an active workspaceId or a directory (cwd). Omit the initial prompt to create an idle agent.",
        json!({"type":"object", "properties":{
            "provider":{"type":"string","minLength":1,"maxLength":256},
            "cwd":{"type":"string","minLength":1,"maxLength":4096},
            "workspaceId":{"type":"string","minLength":1,"maxLength":200},
            "prompt":{"type":"string","minLength":1,"maxLength":1048576},
            "initialPrompt":{"type":"string","minLength":1,"maxLength":1048576},
            "title":{"type":"string","minLength":1,"maxLength":60},
            "background":{"type":"boolean"},
            "notifyOnFinish":{"type":"boolean","enum":[false]},
            "settings":{"type":"object","oneOf":[{"type":"object","properties":{
                "modeId":{"type":"string","minLength":1,"maxLength":128},
                "thinkingOptionId":{"type":"string","minLength":1,"maxLength":128}
            },"additionalProperties":false}]}
        }, "required":["provider"], "anyOf":[{"required":["workspaceId"]},{"required":["cwd"]}],
           "additionalProperties":false}),
        move |args| {
            let dispatcher = create.clone();
            async move {
                let request = create_request(&dispatcher, args).await?;
                let response = dispatch_tool(&dispatcher, request).await?;
                let agent = &response["payload"]["agent"];
                if !agent["id"].is_string() { return Err(invalid_response()); }
                let mut result = json!({"agentId":agent["id"], "type":agent["provider"],
                    "cwd":agent["cwd"], "status":agent["status"], "currentModeId":agent["currentModeId"],
                    "availableModes":agent["availableModes"]});
                if let Some(id) = agent.get("workspaceId") { result["workspaceId"] = id.clone(); }
                Ok(result)
            }
        },
    ));

    let send = dispatcher.clone();
    tools.push(Tool::new(
        "send_agent_prompt", "Send a prompt to an existing Paseo agent.",
        json!({"type":"object","properties":{
            "agentId":{"type":"string","minLength":1,"maxLength":200},
            "prompt":{"type":"string","minLength":1,"maxLength":1048576},
            "notifyOnFinish":{"type":"boolean","enum":[false]},
            "activeTurnBehavior":{"type":"string","enum":["interrupt","queue","steer"]}
        },"required":["agentId","prompt"],"additionalProperties":false}),
        move |args| {
            let dispatcher = send.clone();
            async move {
                let id = visible_agent(&dispatcher, &args)?;
                let message_id = tool_request_id();
                let mut request = json!({"type":"send_agent_message_request", "requestId":tool_request_id(),
                    "agentId":id, "text":args["prompt"], "messageId":message_id});
                if let Some(behavior) = args.get("activeTurnBehavior") { request["activeTurnBehavior"] = behavior.clone(); }
                let response = dispatch_tool(&dispatcher, request).await?;
                let payload = &response["payload"];
                if payload["accepted"] != true || !payload["error"].is_null() {
                    return Err(ToolError::new("PROMPT_REJECTED", "Agent did not accept the prompt"));
                }
                // A post-admission lookup failure must not turn an accepted
                // prompt into a retryable error and cause duplicate delivery.
                let status = match dispatcher.storage().agents.get(id) {
                    Some(record) => dispatcher.agent_status(&record).await.unwrap_or("closed"),
                    None => "closed",
                };
                let mut result = json!({"success":true,"status":status});
                if payload["deliveryStatus"] == "queued" {
                    result["deliveryStatus"] = json!("queued");
                    result["messageId"] = json!(message_id);
                } else {
                    result["disposition"] = json!("turn_started");
                }
                if let Some(behavior) = payload.get("activeTurnBehavior") { result["activeTurnBehavior"] = behavior.clone(); }
                Ok(result)
            }
        },
    ));

    let by_id = json!({"type":"object","properties":{"agentId":{"type":"string","minLength":1,"maxLength":200}},
        "required":["agentId"],"additionalProperties":false});
    let status = dispatcher.clone();
    tools.push(Tool::new(
        "get_agent_status",
        "Get the agent status and snapshot including pending permissions.",
        by_id.clone(),
        move |args| {
            let dispatcher = status.clone();
            async move {
                let id = visible_agent(&dispatcher, &args)?;
                let response = dispatch_tool(
                    &dispatcher,
                    json!({
                        "type":"fetch_agent_request","requestId":tool_request_id(),"agentId":id
                    }),
                )
                .await?;
                let agent = &response["payload"]["agent"];
                if agent.is_null() {
                    return Err(missing_agent());
                }
                Ok(json!({"status":agent["status"],"snapshot":agent}))
            }
        },
    ));

    let activity = dispatcher.clone();
    let mut activity_schema = by_id.clone();
    activity_schema["properties"]["limit"] = json!({"type":"integer","minimum":1,"maximum":200});
    tools.push(Tool::new(
        "get_agent_activity",
        "Summarize recent projected activity for an agent.",
        activity_schema,
        move |args| {
            let dispatcher = activity.clone();
            async move {
                let id = visible_agent(&dispatcher, &args)?;
                let response = dispatch_tool(&dispatcher, json!({
                "type":"fetch_agent_timeline_request", "requestId":tool_request_id(), "agentId":id,
                "direction":"tail", "projection":"projected", "limit":page_limit(&args, 50)
            })).await?;
                let payload = &response["payload"];
                let entries = payload["entries"].as_array().ok_or_else(invalid_response)?;
                let content = activity_summary(entries, payload["hasOlder"] == true);
                Ok(
                    json!({"agentId":id, "updateCount":payload["window"]["maxSeq"],
                "currentModeId":payload["agent"]["currentModeId"], "content":content}),
                )
            }
        },
    ));

    let cancel = dispatcher.clone();
    tools.push(Tool::new(
        "cancel_agent",
        "Cancel the active run without deleting the agent.",
        by_id,
        move |args| {
            let dispatcher = cancel.clone();
            async move {
                let id = visible_agent(&dispatcher, &args)?;
                let response = dispatch_tool(
                    &dispatcher,
                    json!({
                        "type":"cancel_agent_request","requestId":tool_request_id(),"agentId":id
                    }),
                )
                .await?;
                if !response["payload"]["error"].is_null() {
                    return Err(ToolError::new(
                        "CANCEL_FAILED",
                        "Agent could not be cancelled",
                    ));
                }
                Ok(json!({"success":true}))
            }
        },
    ));
}

async fn create_request(
    dispatcher: &SessionDispatcher,
    mut args: Value,
) -> Result<Value, ToolError> {
    let provider = args["provider"].as_str().expect("validated provider");
    let mut config = json!({"provider":provider});
    if let Some((name, model)) = provider.split_once('/') {
        if name.trim().is_empty() || model.trim().is_empty() {
            return Err(ToolError::new(
                "INVALID_PROVIDER",
                "Expected provider/model",
            ));
        }
        config["provider"] = json!(name);
        config["model"] = json!(model);
    }
    if let Some(title) = args["title"].as_str() {
        if title.trim().is_empty() {
            return Err(ToolError::new(
                "INVALID_TITLE",
                "Agent title cannot be blank",
            ));
        }
        config["title"] = json!(title.trim());
    }
    for key in ["modeId", "thinkingOptionId"] {
        if let Some(value) = args["settings"].get(key) {
            config[key] = value.clone();
        }
    }
    // The compound dispatcher allocates the workspace before creating the
    // agent. Reject invalid configuration before it can allocate anything.
    crate::dispatch::validate_creation_config(&config)
        .map_err(|error| ToolError::new(error.code, error.message))?;

    let mut agent = json!({"config":config,"labels":{}});
    if let Some(background) = args.get("background") {
        agent["background"] = background.clone();
    }
    if args.get("initialPrompt").is_some() && args.get("prompt").is_some() {
        return Err(ToolError::new(
            "AMBIGUOUS_PROMPT",
            "Supply only one initial prompt",
        ));
    }
    for field in ["initialPrompt", "prompt"] {
        if let Some(prompt) = args.get_mut(field) {
            if prompt.as_str().is_some_and(|text| text.trim().is_empty()) {
                return Err(ToolError::new(
                    "INVALID_PROMPT",
                    "Initial prompt cannot be blank",
                ));
            }
            agent["initialPrompt"] = prompt.take();
        }
    }
    if let Some(id) = args["workspaceId"].as_str() {
        let workspace = dispatcher
            .storage()
            .workspaces
            .get(id)
            .filter(|ws| ws["archivedAt"].is_null() && ws["cwd"].is_string())
            .ok_or_else(|| {
                ToolError::new("WORKSPACE_NOT_FOUND", "Active workspace was not found")
            })?;
        // The dispatcher locks and checks the directory again on admission.
        agent["config"]["cwd"] = args.get("cwd").unwrap_or(&workspace["cwd"]).clone();
        agent["workspaceId"] = json!(id);
        agent["type"] = json!("agent.create.request");
        agent["requestId"] = json!(tool_request_id());
        Ok(agent)
    } else {
        // An unowned RPC agent would be absent from directory list results.
        // Reuse the directory layer's locked find-or-create path instead.
        crate::dispatch::initial_prompt(&agent)
            .map_err(|error| ToolError::new(error.code, error.message))?;
        let cwd =
            PersistentDirectory::canonical_directory(args["cwd"].as_str().expect("validated cwd"))
                .await
                .map_err(|error| ToolError::new(error.code, error.message))?;
        let workspace = dispatcher
            .ensure_workspace_for_cwd(&cwd)
            .await
            .map_err(|error| ToolError::new(error.code, error.message))?;
        agent["config"]["cwd"] = json!(cwd);
        agent["workspaceId"] = workspace["id"].clone();
        agent["type"] = json!("agent.create.request");
        agent["requestId"] = json!(tool_request_id());
        Ok(agent)
    }
}

fn missing_agent() -> ToolError {
    ToolError::new("AGENT_NOT_FOUND", "Agent was not found")
}

fn invalid_response() -> ToolError {
    ToolError::new("DAEMON_ERROR", "Invalid daemon response")
}

pub(super) fn visible_agent<'a>(
    dispatcher: &SessionDispatcher,
    args: &'a Value,
) -> Result<&'a str, ToolError> {
    let id = args["agentId"].as_str().expect("validated agentId");
    // In particular, do not let a cancellation create a queue hold for a
    // nonexistent agent, or bypass directory visibility via a timeline lookup.
    dispatcher
        .storage()
        .agents
        .get(id)
        .filter(|record| record.extra.get("internal") != Some(&Value::Bool(true)))
        .map(|_| id)
        .ok_or_else(missing_agent)
}

fn page_limit(args: &Value, default: u64) -> u64 {
    // Schema bounds make this exact, including the JSON integer spelling 1.0.
    args["limit"].as_f64().map_or(default, |n| n as u64)
}

fn list_item(agent: &Value) -> Value {
    let provider = agent["provider"].as_str().unwrap_or_default();
    let model = agent["runtimeInfo"]["model"]
        .as_str()
        .or_else(|| agent["model"].as_str());
    let provider = match model.filter(|name| !name.is_empty()) {
        Some(model) => format!("{provider}/{model}"),
        None => provider.to_owned(),
    };
    let mut item = json!({"agentId":agent["id"],"title":agent["title"].as_str().unwrap_or_default(),
        "status":agent["status"],"provider":provider,"cwd":agent["cwd"],"updatedAt":agent["updatedAt"]});
    for key in [
        "workspaceId",
        "attentionReason",
        "archivedAt",
        "waitingOn",
        "requiresAttention",
        "background",
    ] {
        if !agent[key].is_null() && agent[key] != false && agent[key] != 0 {
            item[key] = agent[key].clone();
        }
    }
    if let Some(labels) = agent["labels"].as_object() {
        for (key, value) in labels {
            if !key.starts_with("paseo.open-agent-tab.") {
                item["labels"][key] = value.clone();
            }
        }
    }
    item
}

fn activity_summary(entries: &[Value], has_older: bool) -> String {
    let n = entries.len();
    let scope = if has_older { "latest" } else { "all" };
    let noun = if n == 1 { "activity" } else { "activities" };
    let mut content = format!("Showing {scope} {n} {noun}\n");
    let mut displayed = false;
    for entry in entries {
        let item = &entry["item"];
        let (label, key) = match item["type"].as_str() {
            Some("user_message") => ("User", "text"),
            Some("assistant_message") => ("Assistant", "text"),
            Some("reasoning") => ("Reasoning", "text"),
            Some("error") => ("Error", "message"),
            Some("tool_call") => ("Tool", "name"),
            _ => continue,
        };
        if let Some(text) = item[key].as_str() {
            content.push_str(&format!("\n[{label}] {}", text.trim()));
            displayed = true;
        }
    }
    if !displayed {
        content.push_str("\nNo activity to display.");
    }
    content
}

#[cfg(test)]
#[path = "projection_boundary_tests.rs"]
mod projection_boundary_tests;
