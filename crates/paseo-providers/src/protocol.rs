//! Pi's internal labels never cross the schema boundary.
use std::{collections::HashMap, path::PathBuf};

use paseo_protocol::{
    self as wire, AgentPermissionRequestDetail as ToolDetail, AgentStreamEvent,
    AgentStreamEventTimeline, AgentStreamEventTimelineType, AgentTimelineItem, Nullable, Optional,
};
use serde_json::Value;

use crate::{
    ProviderError, ProviderEvent, TurnStatus,
    images::{Image, split_images},
};

#[derive(Default)]
pub struct PiProtocolAdapter {
    calls: HashMap<String, (String, Value)>,
    pending_error: Option<String>,
    pending_recovery: Option<crate::PiToolRecovery>,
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
            events.push(self.assistant_message(text, Optional::Missing));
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

    /// Build a wire event directly from Pi data. Call translate_all for image materialization.
    pub fn translate(
        &mut self,
        event: ProviderEvent,
    ) -> Result<Option<AgentStreamEvent>, ProviderError> {
        let event = match event {
            ProviderEvent::MessageStart { message_id } => {
                self.message_id = message_id;
                None
            }
            ProviderEvent::Text { text, .. } if !text.is_empty() => {
                Some(self.assistant_message(text, optional(self.message_id.clone())))
            }
            ProviderEvent::Thinking { text, .. } if !text.is_empty() => Some(self.timeline(
                AgentTimelineItem::Variant3(Box::new(wire::AgentTimelineItemVariant3 {
                    r#type: wire::AgentTimelineItemVariant3Type::Reasoning,
                    text,
                })),
            )),
            ProviderEvent::Text { .. } | ProviderEvent::Thinking { .. } => None,
            ProviderEvent::ToolCall {
                call_id,
                name,
                arguments,
            } => {
                let detail = tool_detail(&name, &arguments, &Value::Null);
                self.calls
                    .insert(call_id.clone(), (name.clone(), arguments));
                Some(self.timeline(tool_item(call_id, name, detail, ToolOutcome::Running)))
            }
            ProviderEvent::ToolUpdate {
                call_id,
                mut result,
            } => {
                split_images(&mut result);
                self.calls.get(&call_id).map(|(name, args)| {
                    self.timeline(tool_item(
                        call_id,
                        name.clone(),
                        tool_detail(name, args, &result),
                        ToolOutcome::Running,
                    ))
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
                let outcome = if is_error {
                    ToolOutcome::Failed(tool_error(result))
                } else {
                    ToolOutcome::Completed
                };
                Some(self.timeline(tool_item(call_id, name, detail, outcome)))
            }
            ProviderEvent::IncompleteToolCall { recovery } => {
                self.pending_error = Some(crate::PiToolRecovery::MESSAGE.into());
                self.pending_recovery = Some(recovery);
                None
            }
            ProviderEvent::Error { message } => {
                self.pending_recovery = None;
                self.pending_error = Some(message);
                None
            }
            ProviderEvent::TurnEnd { status } => {
                self.calls.clear();
                let error = self.pending_error.take();
                let recovery = self.pending_recovery.take();
                let turn_id = optional(self.turn_id.clone());
                Some(match status {
                    TurnStatus::Completed => AgentStreamEvent::TurnCompleted(Box::new(
                        wire::AgentStreamEventTurnCompleted {
                            r#type: wire::AgentStreamEventTurnCompletedType::TurnCompleted,
                            provider: "pi".into(),
                            turn_id,
                            usage: Optional::Missing,
                            metrics: Optional::Missing,
                            next_turn_pending: Optional::Missing,
                        },
                    )),
                    TurnStatus::Failed => {
                        AgentStreamEvent::TurnFailed(Box::new(wire::AgentStreamEventTurnFailed {
                            r#type: wire::AgentStreamEventTurnFailedType::TurnFailed,
                            provider: "pi".into(),
                            turn_id,
                            error: error.unwrap_or_else(|| "Pi request failed".into()),
                            code: optional(recovery.map(|_| crate::PiToolRecovery::CODE.into())),
                            diagnostic: optional(recovery.map(|r| {
                                serde_json::to_string(&r).expect("closed tool diagnostic")
                            })),
                        }))
                    }
                    TurnStatus::Canceled => AgentStreamEvent::TurnCanceled(Box::new(
                        wire::AgentStreamEventTurnCanceled {
                            r#type: wire::AgentStreamEventTurnCanceledType::TurnCanceled,
                            provider: "pi".into(),
                            turn_id,
                            reason: "aborted".into(),
                            next_turn_pending: Optional::Missing,
                        },
                    )),
                })
            }
        };
        Ok(event)
    }

    fn assistant_message(&self, text: String, message_id: Optional<String>) -> AgentStreamEvent {
        self.timeline(AgentTimelineItem::Variant2(Box::new(
            wire::AgentTimelineItemVariant2 {
                r#type: wire::AgentTimelineItemVariant2Type::AssistantMessage,
                text,
                message_id,
            },
        )))
    }

    fn timeline(&self, item: AgentTimelineItem) -> AgentStreamEvent {
        AgentStreamEvent::Timeline(Box::new(AgentStreamEventTimeline {
            r#type: AgentStreamEventTimelineType::Timeline,
            provider: "pi".into(),
            item,
            turn_metrics: Optional::Missing,
            turn_id: optional(self.turn_id.clone()),
        }))
    }
}

fn optional<T>(value: Option<T>) -> Optional<T> {
    value.map(Optional::Present).unwrap_or_default()
}

enum ToolOutcome {
    Running,
    Completed,
    Failed(wire::AgentTimelineItemVariant4FailedError),
}

fn tool_item(
    call_id: String,
    name: String,
    detail: ToolDetail,
    outcome: ToolOutcome,
) -> AgentTimelineItem {
    let item = match outcome {
        ToolOutcome::Running => wire::AgentTimelineItemVariant4::Running(Box::new(
            wire::AgentTimelineItemVariant4Running {
                agent_message: Optional::Missing,
                r#type: wire::AgentTimelineItemVariant4RunningType::ToolCall,
                call_id,
                name,
                mcp: Optional::Missing,
                detail,
                metadata: Optional::Missing,
                status: wire::AgentTimelineItemVariant4RunningStatus::Running,
                error: (),
            },
        )),
        ToolOutcome::Completed => wire::AgentTimelineItemVariant4::Completed(Box::new(
            wire::AgentTimelineItemVariant4Completed {
                agent_message: Optional::Missing,
                r#type: wire::AgentTimelineItemVariant4RunningType::ToolCall,
                call_id,
                name,
                mcp: Optional::Missing,
                detail,
                metadata: Optional::Missing,
                status: wire::AgentTimelineItemVariant4CompletedStatus::Completed,
                error: (),
            },
        )),
        ToolOutcome::Failed(error) => wire::AgentTimelineItemVariant4::Failed(Box::new(
            wire::AgentTimelineItemVariant4Failed {
                agent_message: Optional::Missing,
                r#type: wire::AgentTimelineItemVariant4RunningType::ToolCall,
                call_id,
                name,
                mcp: Optional::Missing,
                detail,
                metadata: Optional::Missing,
                status: wire::AgentTimelineItemVariant4FailedStatus::Failed,
                error,
            },
        )),
    };
    AgentTimelineItem::Variant4(Box::new(item))
}

// These unions are JSON values whose object branch strips only the top-level
// __proto__ key, as Zod does for passthrough objects. Opaque nested values remain intact.
fn tool_input(value: Value) -> wire::AgentPermissionRequestDetailUnknownInput {
    use wire::AgentPermissionRequestDetailUnknownInput as Input;
    match value {
        Value::Null => Input::Variant1(Box::new(())),
        Value::Bool(value) => Input::Variant2(Box::new(value)),
        Value::Number(value) => Input::Variant3(Box::new(value.as_f64().expect("JSON number"))),
        Value::String(value) => Input::Variant4(Box::new(value)),
        Value::Array(value) => Input::Variant5(Box::new(value)),
        Value::Object(mut value) => {
            value.remove("__proto__");
            Input::Variant6(Box::new(
                wire::AgentPermissionRequestDetailUnknownInputVariant6 {
                    extra: value.into_iter().collect(),
                },
            ))
        }
    }
}

fn tool_error(value: Value) -> wire::AgentTimelineItemVariant4FailedError {
    use wire::{
        AgentPermissionRequestDetailUnknownInput as Input,
        AgentTimelineItemVariant4FailedError as Error,
    };
    match tool_input(value) {
        Input::Variant1(_) => Error::Variant3(Box::new("Tool failed".into())),
        Input::Variant2(value) => Error::Variant1(value),
        Input::Variant3(value) => Error::Variant2(value),
        Input::Variant4(value) => Error::Variant3(value),
        Input::Variant5(value) => Error::Variant4(value),
        Input::Variant6(value) => Error::Variant5(value),
    }
}

// Match parseToolArgs/mapToolDetail v0.18.2 exactly: invalid builtin arguments stay unknown.
// In particular missing optional fields must be absent rather than null on the wire.
fn tool_detail(name: &str, input: &Value, output: &Value) -> ToolDetail {
    let unknown = || {
        ToolDetail::Unknown(Box::new(wire::AgentPermissionRequestDetailUnknown {
            r#type: wire::AgentPermissionRequestDetailUnknownType::Unknown,
            input: tool_input(input.clone()),
            output: tool_input(output.clone()),
        }))
    };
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
    match name {
        "bash" => ToolDetail::Shell(Box::new(wire::AgentPermissionRequestDetailShell {
            r#type: wire::AgentPermissionRequestDetailShellType::Shell,
            command: input["command"].as_str().unwrap().into(),
            cwd: Optional::Missing,
            output: optional(result_text(output)),
            exit_code: if output.is_object() {
                Optional::Present(
                    output
                        .get("exitCode")
                        .and_then(Value::as_f64)
                        .or_else(|| output.get("code").and_then(Value::as_f64))
                        .map(Nullable::Value)
                        .unwrap_or(Nullable::Null),
                )
            } else {
                Optional::Missing
            },
        })),
        "read" => ToolDetail::Read(Box::new(wire::AgentPermissionRequestDetailRead {
            r#type: wire::AgentPermissionRequestDetailReadType::Read,
            file_path: input["path"].as_str().unwrap().into(),
            content: optional(result_text(output)),
            offset: optional(input.get("offset").and_then(Value::as_f64)),
            limit: optional(input.get("limit").and_then(Value::as_f64)),
        })),
        "edit" => {
            let (old_string, new_string) = if let Some(edits) =
                input.get("edits").and_then(Value::as_array)
                && edits
                    .iter()
                    .all(|e| e["oldText"].is_string() && e["newText"].is_string())
            {
                let first = edits.first();
                (
                    first.map(|e| e["oldText"].as_str().unwrap().into()),
                    first.map(|e| e["newText"].as_str().unwrap().into()),
                )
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
                        (Some(old.into()), Some(new.into()))
                    }
                    _ => return unknown(),
                }
            };
            ToolDetail::Edit(Box::new(wire::AgentPermissionRequestDetailEdit {
                r#type: wire::AgentPermissionRequestDetailEditType::Edit,
                file_path: input["path"].as_str().unwrap().into(),
                old_string: optional(old_string),
                new_string: optional(new_string),
                unified_diff: optional(output["details"]["diff"].as_str().map(str::to_owned)),
            }))
        }
        "write" => ToolDetail::Write(Box::new(wire::AgentPermissionRequestDetailWrite {
            r#type: wire::AgentPermissionRequestDetailWriteType::Write,
            file_path: input["path"].as_str().unwrap().into(),
            content: Optional::Present(input["content"].as_str().unwrap().into()),
        })),
        "find" | "grep" | "ls" => {
            let query = if name == "ls" {
                input["path"].as_str().unwrap_or("ls")
            } else {
                input["pattern"].as_str().unwrap()
            };
            ToolDetail::Search(Box::new(wire::AgentPermissionRequestDetailSearch {
                r#type: wire::AgentPermissionRequestDetailSearchType::Search,
                query: query.into(),
                tool_name: match name {
                    "find" => {
                        Optional::Present(wire::AgentPermissionRequestDetailSearchToolName::Search)
                    }
                    "grep" => {
                        Optional::Present(wire::AgentPermissionRequestDetailSearchToolName::Grep)
                    }
                    _ => Optional::Missing,
                },
                content: optional(output.as_str().map(str::to_owned)),
                file_paths: Optional::Missing,
                web_results: Optional::Missing,
                annotations: Optional::Missing,
                num_files: Optional::Missing,
                num_matches: Optional::Missing,
                duration_ms: Optional::Missing,
                duration_seconds: Optional::Missing,
                truncated: Optional::Missing,
                mode: Optional::Missing,
            }))
        }
        _ => unreachable!(),
    }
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

#[cfg(test)]
#[path = "pi_protocol_boundary_tests.rs"]
mod boundary_tests;
