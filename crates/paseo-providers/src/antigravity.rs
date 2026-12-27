//! Native agy print NDJSON, as documented at
//! <https://antigravity.google/docs/cli/headless/> (core PRD §5.2).
//!
//! The discriminator is `event`, not Claude's `type`. Print mode cannot service
//! permission callbacks or mid-turn control RPCs. Do not send those frames: agy
//! rejects them and exits. Interrupt closes this session's process group; resume
//! the saved conversation in a new session. ACP is a different transport.
use crate::contract::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf};

fn protocol(message: impl Into<String>) -> ProviderError {
    ProviderError::Protocol(format!("Antigravity: {}", message.into()))
}
fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| protocol(format!("{key} must be a string")))
}
fn check_id(id: &str) -> Result<()> {
    if id.is_empty() || id.len() > 1024 {
        return Err(protocol("IDs must be nonempty and at most 1024 bytes"));
    }
    Ok(())
}

pub fn permission_to_mode(mode: PermissionMode) -> (&'static str, bool) {
    match mode {
        PermissionMode::Default | PermissionMode::AutoReview => ("auto", false),
        PermissionMode::AcceptEdits => ("accept-edits", false),
        PermissionMode::Plan => ("plan", false),
        PermissionMode::Bypass => ("auto", true),
    }
}
pub fn permission_from_mode(mode: &str, bypass: bool) -> Result<PermissionMode> {
    let policy = match mode {
        "auto" => PermissionMode::Default,
        "accept-edits" => PermissionMode::AcceptEdits,
        "plan" => PermissionMode::Plan,
        _ => return Err(protocol("unknown execution mode")),
    };
    Ok(if bypass {
        PermissionMode::Bypass
    } else {
        policy
    })
}

/// Native print capabilities, not properties inferred from the generic contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AntigravityCapabilities {
    pub permission_requests: bool,
    pub cooperative_cancel: bool,
    /// Optional thinking_delta extensions are accepted, but native print does not
    /// document thinking text; usage.thinking_tokens is never rendered as text.
    pub thinking_text: bool,
}

#[derive(Debug, Default)]
struct Step {
    done: bool,
    text: String,
    tool: Option<(String, Value)>,
}
#[derive(Debug)]
struct Turn {
    id: String,
    steps: BTreeMap<u64, Step>,
    last_response: Option<u64>,
    bytes: usize,
    limit: usize,
}
impl Turn {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes > self.limit {
            return Err(protocol("turn exceeds state limit"));
        }
        Ok(())
    }
    fn ensure_step(&mut self, index: u64) -> Result<()> {
        if self.steps.len() >= 1024 && !self.steps.contains_key(&index) {
            return Err(protocol("too many steps"));
        }
        self.steps.entry(index).or_default();
        Ok(())
    }
    fn emit_text(&self, index: Option<u64>, text: &str, thinking: bool, actions: &mut Vec<Action>) {
        if text.is_empty() {
            return;
        }
        let message_id = index.map(|n| format!("agy-step-{n}"));
        actions.push(Action::Emit(if thinking {
            ProviderEvent::ThinkingDelta {
                turn_id: self.id.clone(),
                message_id,
                text: text.into(),
            }
        } else {
            ProviderEvent::TextDelta {
                turn_id: self.id.clone(),
                message_id,
                text: text.into(),
            }
        }));
    }
    fn step(&mut self, payload: &Value) -> Result<Vec<Action>> {
        let index = payload["step_index"]
            .as_u64()
            .ok_or_else(|| protocol("invalid step_index"))?;
        let state = string(payload, "state")?;
        if !matches!(state, "ACTIVE" | "DONE" | "ERROR") {
            return Err(protocol("unknown step state"));
        }
        let kind = string(payload, "step_type")?;
        self.ensure_step(index)?;
        if self.steps[&index].done {
            return Ok(vec![]);
        }
        let mut actions = vec![];
        if kind == "agent_response" {
            if let Some(text) = payload.get("text_delta") {
                let text = text
                    .as_str()
                    .ok_or_else(|| protocol("invalid text_delta"))?;
                self.charge(text.len())?;
                self.steps.get_mut(&index).unwrap().text.push_str(text);
                self.emit_text(Some(index), text, false, &mut actions);
                self.last_response = Some(index);
            }
            if let Some(text) = payload.get("thinking_delta") {
                let text = text
                    .as_str()
                    .ok_or_else(|| protocol("invalid thinking_delta extension"))?;
                self.charge(text.len())?;
                self.emit_text(Some(index), text, true, &mut actions);
            }
        }
        // Some agy versions change a tool step into finish/subagent on DONE.
        // Keep the original tool identity and deliver its final result, if present.
        if kind == "tool" || self.steps[&index].tool.is_some() {
            let info = payload.get("tool_info");
            if self.steps[&index].tool.is_none() {
                let info = info.ok_or_else(|| protocol("tool step requires tool_info"))?;
                let name = info
                    .get("name")
                    .or_else(|| payload.get("tool_name"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| protocol("missing tool name"))?;
                check_id(name)?;
                let input = info.get("parameters").cloned().unwrap_or(json!({}));
                if !input.is_object() {
                    return Err(protocol("tool parameters must be an object"));
                }
                self.charge(name.len() + input.to_string().len())?;
                self.steps.get_mut(&index).unwrap().tool = Some((name.into(), input.clone()));
                actions.push(Action::Emit(ProviderEvent::ToolCall {
                    turn_id: self.id.clone(),
                    tool_id: format!("agy-step-{index}"),
                    name: name.into(),
                    input,
                }));
            } else if let Some(info) = info {
                let (name, input) = self.steps[&index].tool.as_ref().unwrap();
                if info
                    .get("name")
                    .is_some_and(|v| v.as_str() != Some(name.as_str()))
                    || info.get("parameters").is_some_and(|v| v != input)
                {
                    return Err(protocol("tool identity changed during a step"));
                }
            }
            if state != "ACTIVE" {
                let error = info.and_then(|v| v.get("error")).filter(|e| !e.is_null());
                let result = error
                    .or_else(|| info.and_then(|v| v.get("output")))
                    .cloned()
                    .unwrap_or(Value::Null);
                actions.push(Action::Emit(ProviderEvent::ToolResult {
                    turn_id: self.id.clone(),
                    tool_id: format!("agy-step-{index}"),
                    result,
                    is_error: state == "ERROR" || error.is_some(),
                }));
            }
        }
        if state != "ACTIVE" {
            self.steps.get_mut(&index).unwrap().done = true;
        }
        Ok(actions)
    }
    fn final_text(&mut self, text: &str, actions: &mut Vec<Action>) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        let all: String = self.steps.values().map(|step| step.text.as_str()).collect();
        let last = self
            .last_response
            .and_then(|i| self.steps.get(&i))
            .map_or("", |step| step.text.as_str());
        let suffix = text
            .strip_prefix(&all)
            .or_else(|| text.strip_prefix(last))
            .ok_or_else(|| protocol("result response conflicts with streamed text"))?;
        self.charge(suffix.len())?;
        self.emit_text(self.last_response, suffix, false, actions);
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct AntigravityCodec {
    started: bool,
    closed: bool,
    cwd: PathBuf,
    native_id: Option<String>,
    turn: Option<Turn>,
    native_count: Option<u64>,
    state_limit: usize,
}
impl AntigravityCodec {
    pub const CAPABILITIES: AntigravityCapabilities = AntigravityCapabilities {
        permission_requests: false,
        cooperative_cancel: false,
        thinking_text: false,
    };
    pub fn new() -> Self {
        Self::default()
    }
    fn session(
        &mut self,
        payload: &Value,
        allow_empty: bool,
        actions: &mut Vec<Action>,
    ) -> Result<()> {
        let Some(id) = payload.get("conversation_id") else {
            return Ok(());
        };
        let id = id
            .as_str()
            .ok_or_else(|| protocol("conversation_id must be a string"))?;
        if id.is_empty() && allow_empty {
            return Ok(());
        }
        check_id(id)?;
        if let Some(previous) = &self.native_id {
            if previous != id {
                return Err(protocol("conversation ID changed or resume mismatch"));
            }
        } else {
            self.native_id = Some(id.into());
            actions.push(Action::Emit(ProviderEvent::PersistenceUpdated(
                ResumeHandle {
                    provider: ProviderKind::Antigravity,
                    native_id: id.into(),
                    cwd: self.cwd.clone(),
                },
            )));
        }
        Ok(())
    }
    fn finish(&mut self, outcome: TurnOutcome, actions: &mut Vec<Action>) {
        if let Some(turn) = self.turn.take() {
            actions.push(Action::Emit(ProviderEvent::TurnFinished {
                turn_id: turn.id,
                outcome,
            }));
        }
    }
    fn result(&mut self, result: &Value) -> Result<Vec<Action>> {
        let status = string(result, "status")?;
        let response = string(result, "response")?;
        let count = result["num_turns"]
            .as_u64()
            .ok_or_else(|| protocol("invalid cumulative num_turns"))?;
        let mut actions = vec![];
        self.session(result, status != "SUCCESS", &mut actions)?;
        if status == "SUCCESS" && self.native_count.is_some_and(|previous| count <= previous) {
            return Ok(actions);
        }
        if self.native_count.is_some_and(|previous| count < previous) {
            return Err(protocol("cumulative num_turns regressed"));
        }
        let message = || {
            result
                .get("error")
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| v.to_string())
                })
                .unwrap_or_else(|| format!("Antigravity result status {status}"))
        };
        let outcome = match status {
            "SUCCESS" => TurnOutcome::Completed,
            "CANCELED" | "INTERRUPTED" => TurnOutcome::Interrupted,
            "ERROR" | "INVALID" | "WAITING" | "RUNNING" => {
                TurnOutcome::Failed { message: message() }
            }
            _ => return Err(protocol("unknown result status")),
        };
        let Some(turn) = self.turn.as_mut() else {
            // Authentication / invalid model can fail before init and before Send.
            if !matches!(outcome, TurnOutcome::Completed) {
                self.closed = true;
                actions.push(Action::Emit(ProviderEvent::SessionFailed {
                    message: message(),
                }));
                actions.push(Action::Close);
            }
            return Ok(actions);
        };
        if matches!(outcome, TurnOutcome::Completed) {
            turn.final_text(response, &mut actions)?;
            // A successful result can be the only response to a print prompt.
            if turn.steps.is_empty() {
                actions.push(Action::TurnStarted {
                    turn_id: turn.id.clone(),
                });
            }
        }
        if let Some(denials) = result.get("denied_actions") {
            for denial in denials
                .as_array()
                .ok_or_else(|| protocol("invalid denied_actions"))?
            {
                let action = string(denial, "action")?;
                check_id(action)?;
                let display_name = denial
                    .get("display_name")
                    .map(|v| v.as_str().ok_or_else(|| protocol("invalid denial name")))
                    .transpose()?
                    .map(str::to_owned);
                actions.push(Action::Emit(ProviderEvent::PermissionDenied {
                    turn_id: turn.id.clone(),
                    action: action.into(),
                    display_name,
                }));
            }
        }
        self.native_count = Some(count);
        self.finish(outcome, &mut actions);
        Ok(actions)
    }
}
impl Codec for AntigravityCodec {
    fn configure(&self, spec: &mut SessionSpec) -> Result<()> {
        spec.validate()?;
        if spec.provider != ProviderKind::Antigravity {
            return Err(protocol("wrong provider kind"));
        }
        for arg in &spec.args {
            let flag = arg.split('=').next().unwrap_or(arg);
            if matches!(
                flag,
                "--" | "-p"
                    | "-i"
                    | "-c"
                    | "-r"
                    | "--print"
                    | "--prompt"
                    | "--prompt-interactive"
                    | "--input-format"
                    | "--output-format"
                    | "--model"
                    | "--effort"
                    | "--mode"
                    | "--dangerously-skip-permissions"
                    | "--conversation"
                    | "--resume"
                    | "--continue"
                    | "--add-dir"
                    | "--settings"
                    | "--remote-agent"
                    | "--remote-control"
                    | "--agent"
                    | "--project"
                    | "--new-project"
            ) || (!flag.starts_with("--")
                && ["-p", "-i", "-c", "-r"]
                    .iter()
                    .any(|alias| flag.starts_with(alias)))
            {
                return Err(protocol("extra arguments override a managed option"));
            }
        }
        if let Some(effort) = &spec.effort
            && !matches!(effort.as_str(), "low" | "medium" | "high" | "xhigh" | "max")
        {
            return Err(protocol(
                "invalid effort (expected low|medium|high|xhigh|max)",
            ));
        }
        if spec
            .model
            .as_ref()
            .is_some_and(|m| m.is_empty() || m.contains('\0'))
        {
            return Err(protocol("model must be nonempty and contain no NUL"));
        }
        if spec
            .add_dirs
            .iter()
            .any(|p| p.as_os_str().is_empty() || p.to_str().is_none_or(|s| s.contains('\0')))
        {
            return Err(protocol(
                "workspace paths must be nonempty UTF-8 without NUL",
            ));
        }
        spec.args.extend(
            [
                // agy accepts an optional prompt argument. Bind it explicitly
                // so it cannot consume --input-format as the inline prompt.
                "--print=",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--mode",
            ]
            .map(str::to_owned),
        );
        let (mode, bypass) = permission_to_mode(spec.permission_mode);
        spec.args.push(mode.into());
        if bypass {
            spec.args.push("--dangerously-skip-permissions".into());
        }
        if let Some(model) = &spec.model {
            spec.args.extend(["--model".into(), model.clone()]);
        }
        if let Some(effort) = &spec.effort {
            spec.args.extend(["--effort".into(), effort.clone()]);
        }
        if let Some(handle) = &spec.resume {
            spec.args
                .extend(["--conversation".into(), handle.native_id.clone()]);
        }
        for path in &spec.add_dirs {
            spec.args
                .extend(["--add-dir".into(), path.to_str().unwrap().into()]);
        }
        Ok(())
    }
    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>> {
        spec.validate()?;
        if spec.provider != ProviderKind::Antigravity || self.started || self.closed {
            return Err(protocol("invalid codec start"));
        }
        self.started = true;
        self.cwd = spec.cwd.clone();
        self.native_id = spec.resume.as_ref().map(|h| h.native_id.clone());
        self.state_limit = spec.max_frame_bytes;
        // No undocumented initialization RPC. This is local transport readiness.
        Ok(vec![Action::Emit(ProviderEvent::Ready)])
    }
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        if !self.started {
            return Err(protocol("command before start"));
        }
        if self.closed {
            return Err(ProviderError::Closed);
        }
        match command {
            Command::ReadPromptHistory { request_id } => Ok(vec![Action::PromptHistoryComplete {
                request_id,
                result: Err(crate::contract::PromptHistoryFailure::Unsupported),
            }]),
            Command::RewindConversation { request_id, .. } => Ok(vec![Action::RewindComplete {
                request_id,
                result: Err(crate::contract::RewindFailure::NotApplied),
            }]),
            Command::Send { turn_id, text } => {
                if self.turn.is_some() {
                    return Err(ProviderError::Backpressure("Antigravity turn"));
                }
                check_id(&turn_id)?;
                self.turn = Some(Turn {
                    id: turn_id,
                    steps: BTreeMap::new(),
                    last_response: None,
                    bytes: 0,
                    limit: self.state_limit,
                });
                Ok(vec![Action::WriteJson(
                    json!({"event":"user", "message":{"content":text}}),
                )])
            }
            Command::ReplyPermission { .. } => Err(protocol(
                "print stream does not support permission replies; use ACP for interactive permissions",
            )),
            Command::Steer { .. } | Command::SteerQuestion { .. } => Err(ProviderError::Protocol(
                "Steer not supported by this provider".into(),
            )),
            Command::Interrupt => {
                if self.turn.is_none() {
                    return Ok(vec![]);
                }
                let mut actions = vec![];
                self.finish(TurnOutcome::Interrupted, &mut actions);
                self.closed = true;
                actions.push(Action::Close);
                Ok(actions)
            }
            Command::Close => {
                let mut actions = vec![];
                self.finish(TurnOutcome::Interrupted, &mut actions);
                self.closed = true;
                actions.push(Action::Close);
                Ok(actions)
            }
        }
    }
    fn on_frame(&mut self, frame: Value) -> Result<Vec<Action>> {
        if self.closed {
            return Ok(vec![]);
        }
        if !self.started {
            return Err(protocol("frame before start"));
        }
        match string(&frame, "event")? {
            "init" => {
                let mut actions = vec![];
                self.session(&frame, false, &mut actions)?;
                Ok(actions)
            }
            "step_update" => {
                let payload = &frame["step_update"];
                if !payload.is_object() {
                    return Err(protocol("step_update must be an object"));
                }
                let mut actions = vec![];
                self.session(payload, false, &mut actions)?;
                if let Some(turn) = self.turn.as_mut() {
                    // init can precede the user frame. The first validated step
                    // establishes admission even when it has no visible text.
                    let first = turn.steps.is_empty();
                    actions.extend(turn.step(payload)?);
                    if first {
                        actions.push(Action::TurnStarted {
                            turn_id: turn.id.clone(),
                        });
                    }
                }
                Ok(actions)
            }
            "result" => self.result(&frame["result"]),
            // Unknown extensions and command_result are not new assistant text.
            _ => Ok(vec![]),
        }
    }
    fn on_exit(&mut self, code: Option<i32>) -> Result<Vec<Action>> {
        if self.closed {
            return Ok(vec![]);
        }
        let mut actions = vec![];
        let message = format!("Antigravity process exited ({code:?})");
        self.finish(
            TurnOutcome::Failed {
                message: message.clone(),
            },
            &mut actions,
        );
        actions.push(Action::Emit(ProviderEvent::SessionFailed { message }));
        self.closed = true;
        Ok(actions)
    }
    fn pending_count(&self) -> usize {
        usize::from(self.turn.is_some())
    }
}

#[cfg(test)]
#[path = "antigravity_boundary_tests.rs"]
mod boundary_tests;
