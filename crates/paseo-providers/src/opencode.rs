//! OpenCode Agent Client Protocol (ACP v1) over newline-delimited stdio.
//! The daemon owns the transcript. session/load replays history before replying,
//! so only forward updates while our own session/prompt is pending.
use crate::contract::*;
use paseo_protocol::ListProviderModelsResponsePayloadModelsItem as Model;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

pub fn isolate_home(spec: &mut SessionSpec, home: &Path) {
    for (key, sub) in [
        ("HOME", ""),
        ("XDG_CONFIG_HOME", ".config"),
        ("XDG_DATA_HOME", ".local/share"),
        ("XDG_CACHE_HOME", ".cache"),
        ("XDG_STATE_HOME", ".local/state"),
    ] {
        spec.env
            .insert(key.into(), home.join(sub).display().to_string());
    }
}

/// Model names can themselves contain slashes. Split only the provider prefix.
pub fn valid_model_id(s: &str) -> bool {
    s.len() <= 1024
        && s.split_once('/')
            .is_some_and(|(provider, model)| !provider.is_empty() && !model.is_empty())
        && !s.chars().any(|c| c.is_control() || c.is_whitespace())
}

pub async fn models(
    spec: &SessionSpec,
    limits: &crate::ProviderLimits,
) -> std::result::Result<Vec<Model>, crate::ProviderError> {
    if spec.provider != ProviderKind::OpenCode || !spec.args.is_empty() {
        return Err(crate::ProviderError::Config(
            "Invalid OpenCode catalog".into(),
        ));
    }
    let data = crate::catalog_probe::probe(spec, limits, "models").await?;
    let mut seen = HashSet::new();
    let mut result = vec![];
    for line in std::str::from_utf8(&data)
        .map_err(|_| crate::ProviderError::InvalidFrame)?
        .lines()
    {
        let id = line.trim();
        if id.is_empty() || !seen.insert(id) {
            continue;
        }
        if !valid_model_id(id) || result.len() >= 8192 {
            return Err(crate::ProviderError::InvalidFrame);
        }
        result.push(
            serde_json::from_value(json!({"id":id,"label":id,"provider":"opencode"}))
                .map_err(|_| crate::ProviderError::InvalidFrame)?,
        );
    }
    Ok(result)
}

#[derive(Default, PartialEq, Eq)]
enum Phase {
    #[default]
    New,
    Initialize,
    Open,
    Mode,
    Model,
    Ready,
    Prompt,
    Closed,
}

struct Permission {
    id: Value,
    tool_id: String,
    allow: String,
    deny: Option<String>,
}

#[derive(Default)]
pub struct OpenCodeCodec {
    phase: Phase,
    seq: u64,
    cwd: PathBuf,
    session: String,
    mode: &'static str,
    model: Option<String>,
    turn: String,
    permissions: HashMap<String, Permission>,
    tools: HashMap<String, Value>,
    cancelling: bool,
}

fn invalid(reason: &str) -> ProviderError {
    ProviderError::Protocol(format!("OpenCode: {reason}"))
}
fn field<'a>(obj: &'a Value, key: &str) -> Result<&'a str> {
    obj[key]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 1024 && !s.chars().any(char::is_control))
        .ok_or_else(|| invalid("invalid ACP identifier"))
}
fn answer(id: Value, option: Option<String>) -> Action {
    let outcome = match option {
        Some(option) => json!({"outcome":"selected","optionId":option}),
        None => json!({"outcome":"cancelled"}),
    };
    Action::WriteJson(json!({"jsonrpc":"2.0","id":id,"result":{"outcome":outcome}}))
}

impl OpenCodeCodec {
    fn request(&mut self, phase: Phase, method: &str, params: Value) -> Action {
        self.phase = phase;
        self.seq += 1;
        Action::WriteJson(json!({"jsonrpc":"2.0","id":self.seq,"method":method,"params":params}))
    }

    fn ready(&mut self) -> Vec<Action> {
        self.phase = Phase::Ready;
        vec![
            Action::Emit(ProviderEvent::PersistenceUpdated(ResumeHandle {
                provider: ProviderKind::OpenCode,
                native_id: self.session.clone(),
                cwd: self.cwd.clone(),
            })),
            Action::Emit(ProviderEvent::Ready),
        ]
    }

    fn cancel_permissions(&mut self, tool: Option<&str>, reply: bool) -> Vec<Action> {
        let mut actions = vec![];
        for (request_id, permission) in self
            .permissions
            .extract_if(|_, p| tool.is_none_or(|id| p.tool_id == id))
        {
            if reply {
                actions.push(answer(permission.id, None));
            }
            actions.push(Action::Emit(ProviderEvent::PermissionCancelled {
                request_id,
            }));
        }
        actions
    }

    fn finish(&mut self, outcome: TurnOutcome) -> Vec<Action> {
        self.phase = Phase::Ready;
        self.tools.clear();
        self.cancelling = false;
        let mut actions = self.cancel_permissions(None, false);
        actions.push(Action::Emit(ProviderEvent::TurnFinished {
            turn_id: std::mem::take(&mut self.turn),
            outcome,
        }));
        actions
    }

    fn response(&mut self, frame: &Value) -> Result<Vec<Action>> {
        if frame["id"].as_u64() != Some(self.seq) {
            return Err(invalid("unexpected response ID"));
        }
        let result = &frame["result"];
        if self.phase == Phase::Prompt {
            let outcome = match result["stopReason"].as_str() {
                _ if self.cancelling => TurnOutcome::Interrupted,
                _ if !frame["error"].is_null() => TurnOutcome::Failed {
                    message: "OpenCode prompt failed".into(),
                },
                Some("cancelled") => TurnOutcome::Interrupted,
                Some("end_turn") => TurnOutcome::Completed,
                Some("max_tokens") => TurnOutcome::Failed {
                    message: "OpenCode token limit reached".into(),
                },
                _ => TurnOutcome::Failed {
                    message: "OpenCode prompt failed or stopped early".into(),
                },
            };
            return Ok(self.finish(outcome));
        }
        if !result.is_object() || !frame["error"].is_null() {
            return Err(invalid(match self.phase {
                Phase::Mode => "mode rejected",
                Phase::Model => "model rejected",
                Phase::Open => "session open failed",
                _ => "initialization failed",
            }));
        }
        match self.phase {
            Phase::Initialize => {
                if result["protocolVersion"] != 1 {
                    return Err(invalid("unsupported ACP version"));
                }
                let mut params = json!({"cwd":self.cwd,"mcpServers":[]});
                let method = if self.session.is_empty() {
                    "session/new"
                } else {
                    if result["agentCapabilities"]["loadSession"] != true {
                        return Err(invalid("session load unsupported"));
                    }
                    params["sessionId"] = json!(self.session);
                    "session/load"
                };
                Ok(vec![self.request(Phase::Open, method, params)])
            }
            Phase::Open => {
                if self.session.is_empty() {
                    self.session = field(result, "sessionId")?.into();
                } else if let Some(id) = result.get("sessionId")
                    && id != &self.session
                {
                    return Err(invalid("session identity mismatch"));
                }
                Ok(vec![self.request(
                    Phase::Mode,
                    "session/set_mode",
                    json!({"sessionId":self.session,"modeId":self.mode}),
                )])
            }
            Phase::Mode => {
                if let Some(model) = self.model.take() {
                    Ok(vec![self.request(
                        Phase::Model,
                        "session/set_model",
                        json!({"sessionId":self.session,"modelId":model}),
                    )])
                } else {
                    Ok(self.ready())
                }
            }
            Phase::Model => Ok(self.ready()),
            _ => Err(invalid("unexpected ACP response")),
        }
    }

    fn permission(&mut self, id: Value, params: &Value) -> Result<Vec<Action>> {
        // A second reply to the same RPC could resolve a different tool.
        if self.permissions.values().any(|p| p.id == id) {
            return Err(invalid("duplicate permission request ID"));
        }
        if self.phase != Phase::Prompt
            || self.cancelling
            || params["sessionId"] != self.session
            || self.permissions.len() >= 32
        {
            return Ok(vec![answer(id, None)]);
        }
        let tool = &params["toolCall"];
        let (Ok(tool_id), Some(options)) =
            (field(tool, "toolCallId"), params["options"].as_array())
        else {
            return Ok(vec![answer(id, None)]);
        };
        // The peer selects by optionId, not by kind. Never send an ID that
        // could also mean allow_always, even in response to a denial.
        let once = |kind: &str| {
            let mut matches = options.iter().filter(|o| o["kind"] == kind);
            let option = field(matches.next()?, "optionId").ok()?;
            (matches.next().is_none()
                && options.iter().filter(|o| o["optionId"] == option).count() == 1)
                .then(|| option.to_owned())
        };
        let Some(allow) = once("allow_once") else {
            return Ok(vec![answer(id, None)]);
        };
        // OpenCode 1.19 sends the arguments in the in_progress update, then
        // repeats the empty pending input in its permission RPC.
        let input = if tool["rawInput"].is_null()
            || tool["rawInput"].as_object().is_some_and(|m| m.is_empty())
        {
            self.tools.get(tool_id).unwrap_or(&tool["rawInput"])
        } else {
            &tool["rawInput"]
        };
        let request_id = uuid::Uuid::new_v4().to_string();
        self.permissions.insert(
            request_id.clone(),
            Permission {
                id,
                tool_id: tool_id.to_owned(),
                allow,
                deny: once("reject_once"),
            },
        );
        Ok(vec![Action::Emit(ProviderEvent::PermissionRequest {
            request_id,
            turn_id: Some(self.turn.clone()),
            tool_name: tool["title"].as_str().unwrap_or("OpenCode").into(),
            input: input.clone(),
        })])
    }

    fn update(&mut self, params: &Value) -> Result<Vec<Action>> {
        if self.phase != Phase::Prompt || params["sessionId"] != self.session || self.cancelling {
            return Ok(vec![]);
        }
        let u = &params["update"];
        let turn_id = self.turn.clone();
        let mut actions = vec![];
        match u["sessionUpdate"].as_str() {
            Some(kind @ ("agent_message_chunk" | "agent_thought_chunk"))
                if u["content"]["type"] == "text" =>
            {
                let text = u["content"]["text"]
                    .as_str()
                    .ok_or_else(|| invalid("invalid text chunk"))?
                    .to_owned();
                let message_id = u["messageId"].as_str().map(str::to_owned);
                actions.push(Action::Emit(if kind == "agent_message_chunk" {
                    ProviderEvent::TextDelta {
                        turn_id,
                        message_id,
                        text,
                    }
                } else {
                    ProviderEvent::ThinkingDelta {
                        turn_id,
                        message_id,
                        text,
                    }
                }));
            }
            Some("tool_call" | "tool_call_update") => {
                let tool_id = field(u, "toolCallId")?.to_owned();
                // A pending frame often has no arguments yet. Publish one call
                // with the first populated input, paired with one terminal result.
                let input = &u["rawInput"];
                let has_input =
                    !input.is_null() && !input.as_object().is_some_and(|m| m.is_empty());
                if u["status"] == "pending" && !has_input {
                    return Ok(vec![]);
                }
                if has_input && serde_json::to_vec(input).map_or(true, |v| v.len() > 1024 * 1024) {
                    return Err(invalid("tool input exceeds limit"));
                }
                if let Some(prev) = self.tools.get_mut(&tool_id) {
                    if has_input {
                        *prev = input.clone();
                    }
                } else {
                    if self.tools.len() >= 32 {
                        return Err(invalid("too many active tools"));
                    }
                    self.tools.insert(tool_id.clone(), input.clone());
                    let name = u["title"]
                        .as_str()
                        .or_else(|| u["kind"].as_str())
                        .unwrap_or("tool");
                    actions.push(Action::Emit(ProviderEvent::ToolCall {
                        turn_id: turn_id.clone(),
                        tool_id: tool_id.clone(),
                        name: name.into(),
                        input: u["rawInput"].clone(),
                    }));
                }
                if matches!(u["status"].as_str(), Some("completed" | "failed")) {
                    self.tools.remove(&tool_id);
                    // A terminal update can race a pending approval. Other tools
                    // in the same prompt may still need their own decisions.
                    actions.extend(self.cancel_permissions(Some(&tool_id), true));
                    actions.push(Action::Emit(ProviderEvent::ToolResult {
                        turn_id,
                        tool_id,
                        result: u.get("rawOutput").unwrap_or(&u["content"]).clone(),
                        is_error: u["status"] == "failed",
                    }));
                }
            }
            _ => {}
        }
        Ok(actions)
    }
}

impl Codec for OpenCodeCodec {
    fn configure(&self, spec: &mut SessionSpec) -> Result<()> {
        if spec.provider != ProviderKind::OpenCode
            || !spec.args.is_empty()
            || spec.effort.is_some()
            || !spec.add_dirs.is_empty()
            || spec.model.as_deref().is_some_and(|s| !valid_model_id(s))
            || !matches!(
                spec.permission_mode,
                PermissionMode::Default | PermissionMode::Plan
            )
        {
            return Err(invalid("unsupported options or invalid provider/model"));
        }
        spec.args.push("acp".into());
        Ok(())
    }
    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>> {
        spec.validate()?;
        if self.phase != Phase::New || spec.provider != ProviderKind::OpenCode {
            return Err(invalid("invalid session"));
        }
        self.cwd = spec.cwd.clone();
        if let Some(handle) = &spec.resume {
            self.session = handle.native_id.clone();
        }
        self.model = spec.model.clone();
        self.mode = match spec.permission_mode {
            PermissionMode::Default => "build",
            PermissionMode::Plan => "plan",
            _ => return Err(invalid("unsupported mode")),
        };
        Ok(vec![self.request(Phase::Initialize,"initialize",json!({"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"rust-paseo","version":env!("CARGO_PKG_VERSION")}}))])
    }
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        match command {
            Command::Send { turn_id, text } => {
                if self.phase != Phase::Ready {
                    return Err(ProviderError::Backpressure("OpenCode turn"));
                }
                self.turn = turn_id.clone();
                Ok(vec![
                    self.request(
                        Phase::Prompt,
                        "session/prompt",
                        json!({"sessionId":self.session,"prompt":[{"type":"text","text":text}]}),
                    ),
                    Action::TurnStarted { turn_id },
                ])
            }
            Command::ReplyPermission {
                request_id,
                decision,
            } => {
                if self.cancelling {
                    return Err(invalid("turn cancelled"));
                }
                if matches!(
                    decision,
                    PermissionDecision::Allow {
                        updated_input: Some(_)
                    }
                ) {
                    return Err(invalid("edited permission input unsupported"));
                }
                let p = self
                    .permissions
                    .remove(&request_id)
                    .ok_or_else(|| invalid("unknown permission request"))?;
                let choice = match decision {
                    PermissionDecision::Allow { .. } => Some(p.allow),
                    PermissionDecision::Deny { .. } => p.deny,
                    PermissionDecision::Cancel => None,
                };
                Ok(vec![answer(p.id, choice)])
            }
            Command::Interrupt if self.phase == Phase::Prompt && !self.cancelling => {
                self.cancelling = true;
                let mut actions = vec![Action::WriteJson(
                    json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":self.session}}),
                )];
                actions.extend(self.cancel_permissions(None, true));
                Ok(actions)
            }
            Command::Interrupt => Ok(vec![]),
            Command::Close => {
                let mut actions = if self.phase == Phase::Prompt {
                    self.finish(TurnOutcome::Interrupted)
                } else {
                    vec![]
                };
                self.phase = Phase::Closed;
                actions.push(Action::Close);
                Ok(actions)
            }
            Command::ReadPromptHistory { request_id } => Ok(vec![Action::PromptHistoryComplete {
                request_id,
                result: Err(PromptHistoryFailure::Unsupported),
            }]),
            Command::RewindConversation { request_id, .. } => Ok(vec![Action::RewindComplete {
                request_id,
                result: Err(RewindFailure::NotApplied),
            }]),
            _ => Err(ProviderError::Unsupported("OpenCode command".into())),
        }
    }
    fn on_frame(&mut self, frame: Value) -> Result<Vec<Action>> {
        if frame["jsonrpc"] != "2.0" {
            return Err(invalid("invalid JSON-RPC envelope"));
        }
        match (frame["method"].as_str(), frame.get("id")) {
            (Some("session/update"), None) => self.update(&frame["params"]),
            (Some("session/request_permission"), Some(id)) if id.is_string() || id.is_number() => {
                self.permission(id.clone(), &frame["params"])
            }
            (Some(_), Some(id)) => Ok(vec![Action::WriteJson(
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not supported"}}),
            )]),
            (Some(_), None) => Ok(vec![]),
            (None, Some(_)) => self.response(&frame),
            _ => Err(invalid("invalid JSON-RPC message")),
        }
    }
    fn on_exit(&mut self, _: Option<i32>) -> Result<Vec<Action>> {
        let mut actions = vec![];
        if self.phase == Phase::Prompt {
            actions = self.finish(if self.cancelling {
                TurnOutcome::Interrupted
            } else {
                TurnOutcome::Failed {
                    message: "OpenCode process exited".into(),
                }
            });
        } else if self.phase != Phase::Closed {
            actions.push(Action::Emit(ProviderEvent::SessionFailed {
                message: "OpenCode process exited".into(),
            }));
        }
        self.phase = Phase::Closed;
        Ok(actions)
    }
    fn pending_count(&self) -> usize {
        self.permissions.len()
    }
}
