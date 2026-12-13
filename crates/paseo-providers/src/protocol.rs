//! Pi's internal labels never cross the schema boundary.
use std::{collections::HashMap, path::PathBuf};

use paseo_protocol::{
    AgentStreamEvent, AgentStreamEventTimeline, AgentStreamEventTimelineType, AgentTimelineItem,
    Optional,
};
use serde_json::{Value, json};

use crate::{
    ProviderError, ProviderEvent, TurnStatus,
    images::{Image, split_images},
};

#[derive(Default)]
pub struct PiProtocolAdapter {
    calls: HashMap<String, (String, Value)>,
    pending_error: Option<String>,
    attachment_dir: Option<PathBuf>,
    turn_id: Option<String>,
    message_id: Option<String>,
}

impl PiProtocolAdapter {
    pub fn new(attachment_dir: PathBuf) -> Self {
        Self {
            attachment_dir: Some(attachment_dir),
            ..Self::default()
        }
    }

    pub fn set_turn_id(&mut self, turn_id: String) {
        self.turn_id = Some(turn_id);
    }

    /// Materialize images off the Tokio worker before returning ordered timeline events.
    pub async fn translate_all(
        &mut self,
        mut event: ProviderEvent,
    ) -> Result<Vec<AgentStreamEvent>, ProviderError> {
        let final_result = matches!(event, ProviderEvent::ToolResult { .. });
        let images = match &mut event {
            ProviderEvent::ToolResult { result, .. } | ProviderEvent::ToolUpdate { result, .. } => {
                split_images(result)
            }
            _ => vec![],
        };
        let mut events: Vec<_> = self.translate(event)?.into_iter().collect();
        // Partial updates must not publish duplicate images; their final result owns attachments.
        for image in images.into_iter().filter(|_| final_result) {
            let text = self.render_image(image).await;
            events.push(self.decode(json!({"type":"timeline", "provider":"pi",
                "item":{"type":"assistant_message", "text":text}}))?);
        }
        Ok(events)
    }

    async fn render_image(&self, image: Image) -> String {
        if let Some(directory) = self.attachment_dir.clone()
            && let Ok(Ok(path)) =
                tokio::task::spawn_blocking(move || crate::images::materialize(&directory, image))
                    .await
        {
            return format!(
                "\n\n![Image](file://{})\n\n",
                crate::images::encode_path(&path)
            );
        }
        "Image output was omitted because it was not available as a file path or URL.".into()
    }

    /// One schema-validated event. Call translate_all for image materialization.
    pub fn translate(
        &mut self,
        event: ProviderEvent,
    ) -> Result<Option<AgentStreamEvent>, ProviderError> {
        let value = match event {
            ProviderEvent::MessageStart { message_id } => {
                self.message_id = message_id;
                None
            }
            ProviderEvent::Text { text, .. } if !text.is_empty() => {
                let mut item = json!({"type":"assistant_message", "text":text});
                if let Some(id) = &self.message_id {
                    item["messageId"] = json!(id);
                }
                Some(json!({"type":"timeline", "provider":"pi", "item":item}))
            }
            ProviderEvent::Thinking { text, .. } if !text.is_empty() => Some(json!({
                "type":"timeline", "provider":"pi", "item":{"type":"reasoning", "text":text}
            })),
            ProviderEvent::Text { .. } | ProviderEvent::Thinking { .. } => None,
            ProviderEvent::ToolCall {
                call_id,
                name,
                arguments,
            } => {
                let detail = tool_detail(&name, &arguments, &Value::Null);
                self.calls
                    .insert(call_id.clone(), (name.clone(), arguments));
                Some(timeline_tool(
                    &call_id,
                    &name,
                    detail,
                    "running",
                    Value::Null,
                ))
            }
            ProviderEvent::ToolUpdate {
                call_id,
                mut result,
            } => {
                split_images(&mut result);
                self.calls.get(&call_id).map(|(name, args)| {
                    timeline_tool(
                        &call_id,
                        name,
                        tool_detail(name, args, &result),
                        "running",
                        Value::Null,
                    )
                })
            }
            ProviderEvent::ToolResult {
                call_id,
                name,
                mut result,
                is_error,
            } => {
                split_images(&mut result);
                let (name, args) = self.calls.remove(&call_id).unwrap_or((name, Value::Null));
                let detail = tool_detail(&name, &args, &result);
                let error = if is_error {
                    if result.is_null() {
                        json!("Tool failed")
                    } else {
                        result
                    }
                } else {
                    Value::Null
                };
                Some(timeline_tool(
                    &call_id,
                    &name,
                    detail,
                    if is_error { "failed" } else { "completed" },
                    error,
                ))
            }
            ProviderEvent::Error { message } => {
                self.pending_error = Some(message);
                None
            }
            ProviderEvent::TurnEnd { status } => {
                self.calls.clear();
                let error = self.pending_error.take();
                Some(match status {
                    TurnStatus::Completed => json!({"type":"turn_completed", "provider":"pi"}),
                    TurnStatus::Failed => {
                        json!({"type":"turn_failed", "provider":"pi", "error":error.unwrap_or_else(|| "Pi request failed".into())})
                    }
                    TurnStatus::Canceled => {
                        json!({"type":"turn_canceled", "provider":"pi", "reason":"aborted"})
                    }
                })
            }
        };
        value.map(|value| self.decode(value)).transpose()
    }

    fn decode(&self, mut value: Value) -> Result<AgentStreamEvent, ProviderError> {
        let invalid =
            || ProviderError::Protocol("internal event did not match Paseo schema".into());
        if value["type"] == "timeline" {
            // This private builder owns the constant pi/timeline envelope. Validate the
            // concrete payload once instead of recursively validating it at every
            // envelope/untagged-union layer and retrying unrelated item variants.
            let item = value["item"].take();
            let item = match item["type"].as_str() {
                Some("assistant_message") => serde_json::from_value(item)
                    .map(|item| AgentTimelineItem::Variant2(Box::new(item))),
                Some("reasoning") => serde_json::from_value(item)
                    .map(|item| AgentTimelineItem::Variant3(Box::new(item))),
                Some("tool_call") => serde_json::from_value(item)
                    .map(|item| AgentTimelineItem::Variant4(Box::new(item))),
                _ => return Err(invalid()),
            }
            .map_err(|_| invalid())?;
            return Ok(AgentStreamEvent::Timeline(Box::new(
                AgentStreamEventTimeline {
                    r#type: AgentStreamEventTimelineType::Timeline,
                    provider: "pi".into(),
                    item,
                    turn_metrics: Optional::Missing,
                    turn_id: self
                        .turn_id
                        .clone()
                        .map(Optional::Present)
                        .unwrap_or_default(),
                },
            )));
        }
        if let Some(id) = &self.turn_id {
            value["turnId"] = json!(id);
        }
        serde_json::from_value(value).map_err(|_| invalid())
    }
}

fn timeline_tool(call_id: &str, name: &str, detail: Value, status: &str, error: Value) -> Value {
    json!({"type":"timeline", "provider":"pi", "item":{
        "type":"tool_call", "callId":call_id, "name":name, "detail":detail, "status":status, "error":error
    }})
}

// Match parseToolArgs/mapToolDetail v0.18.2 exactly: invalid builtin arguments stay unknown.
// In particular missing optional fields must be absent rather than null on the wire.
fn tool_detail(name: &str, input: &Value, output: &Value) -> Value {
    let unknown = || json!({"type":"unknown", "input":input, "output":output});
    let Some(args) = input.as_object() else {
        return unknown();
    };
    let required = match name {
        "bash" => &["command"][..],
        "read" | "edit" => &["path"][..],
        "write" => &["path", "content"][..],
        "find" | "grep" => &["pattern"][..],
        "ls" => &[][..],
        _ => return unknown(),
    };
    if required
        .iter()
        .any(|key| !args.get(*key).is_some_and(Value::is_string))
    {
        return unknown();
    }
    let optional_numbers: &[&str] = match name {
        "bash" => &["timeout"],
        "read" => &["offset", "limit"],
        "find" | "ls" => &["limit"],
        "grep" => &["context", "limit"],
        _ => &[],
    };
    if optional_numbers.iter().any(|key| {
        args.get(*key)
            .is_some_and(|v| !v.is_null() && !v.is_number())
    }) {
        return unknown();
    }
    for (key, kind) in match name {
        "find" | "ls" => &[("path", "string")][..],
        "grep" => &[
            ("path", "string"),
            ("glob", "string"),
            ("ignoreCase", "bool"),
            ("literal", "bool"),
        ][..],
        _ => &[],
    } {
        if args.get(*key).is_some_and(|v| {
            !v.is_null()
                && if *kind == "bool" {
                    !v.is_boolean()
                } else {
                    !v.is_string()
                }
        }) {
            return unknown();
        }
    }
    let mut detail = match name {
        "bash" => {
            let mut detail = json!({"type":"shell", "command":input["command"]});
            if let Some(text) = result_text(output) {
                detail["output"] = json!(text);
            }
            if output.is_object() {
                detail["exitCode"] = output
                    .get("exitCode")
                    .filter(|v| v.is_number())
                    .or_else(|| output.get("code").filter(|v| v.is_number()))
                    .cloned()
                    .unwrap_or(Value::Null);
            }
            detail
        }
        "read" => {
            let mut detail = json!({"type":"read", "filePath":input["path"]});
            if let Some(text) = result_text(output) {
                detail["content"] = json!(text);
            }
            detail
        }
        "edit" => {
            let edits = if let Some(edits) = input.get("edits").and_then(Value::as_array)
                && edits
                    .iter()
                    .all(|e| e["oldText"].is_string() && e["newText"].is_string())
            {
                edits.clone()
            } else {
                let old = input
                    .get("old_string")
                    .or_else(|| input.get("oldString"))
                    .and_then(Value::as_str);
                let new = input
                    .get("new_string")
                    .or_else(|| input.get("newString"))
                    .and_then(Value::as_str);
                match (old, new) {
                    (Some(old), Some(new)) if !old.is_empty() => {
                        vec![json!({"oldText":old, "newText":new})]
                    }
                    _ => return unknown(),
                }
            };
            let mut detail = json!({"type":"edit", "filePath":input["path"]});
            if let Some(first) = edits.first() {
                detail["oldString"] = first["oldText"].clone();
                detail["newString"] = first["newText"].clone();
            }
            if let Some(diff) = output["details"]["diff"].as_str() {
                detail["unifiedDiff"] = json!(diff);
            }
            detail
        }
        "write" => json!({"type":"write", "filePath":input["path"], "content":input["content"]}),
        "find" | "grep" | "ls" => {
            let query = if name == "ls" {
                input["path"].as_str().unwrap_or("ls")
            } else {
                input["pattern"].as_str().unwrap()
            };
            let mut detail = json!({"type":"search", "query":query});
            if name != "ls" {
                detail["toolName"] = json!(if name == "find" { "search" } else { "grep" });
            }
            if let Some(text) = output.as_str() {
                detail["content"] = json!(text);
            }
            detail
        }
        _ => unreachable!(),
    };
    if name == "read" {
        for key in ["offset", "limit"] {
            if let Some(value) = args.get(key).filter(|v| !v.is_null()) {
                detail[key] = value.clone();
            }
        }
    }
    detail
}

fn result_text(result: &Value) -> Option<String> {
    if let Some(text) = result.as_str() {
        return Some(text.into());
    }
    for key in ["output", "stdout", "text"] {
        // JS uses ?? to select directText, then checks its truthiness.
        if let Some(text) = result.get(key).filter(|v| !v.is_null()) {
            if let Some(text) = text.as_str().filter(|s| !s.is_empty()) {
                return Some(text.into());
            }
            break;
        }
    }
    let parts: Vec<_> = result
        .get("content")?
        .as_array()?
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}
