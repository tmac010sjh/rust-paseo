//! Codex app-server bidirectional RPC state machine (Paseo core PRD, W2.2).
//!
//! Client responses, notifications, and server requests have separate dispatch paths.
//! No transition waits for I/O: the actor can keep draining stdout during an RPC.
use crate::contract::{
    Action, Codec, Command, PermissionDecision, PermissionMode, ProviderError,
    ProviderEvent as Event, ProviderKind, Result, ResumeHandle, SessionSpec, TurnOutcome,
};
use crate::native_catalog::{codex_home, read_codex_profiles};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};

#[path = "codex_questions.rs"]
mod questions;
use questions::Request;
pub use questions::question_timeline_item;

#[path = "codex_rewind.rs"]
mod rewind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexState {
    New,
    Initializing,
    LoadingThread,
    Ready,
    StartingTurn,
    Running,
    Interrupting,
    Failed,
    Closed,
}
#[derive(Debug)]
enum Pending {
    Rewind,
    Initialize,
    Thread { resume: Option<String> },
    Turn { local: String },
    Compact,
    Steer,
    SteerQuestion,
    Interrupt { local: String },
}
#[derive(Debug)]
struct Turn {
    local: String,
    native: Option<String>,
    interrupt: bool,
    buffered: VecDeque<Value>,
    buffered_bytes: usize,
    text: HashMap<String, String>,
    tools: HashSet<String>,
    async_items: HashSet<String>,
    bytes: usize,
}
#[derive(Debug)]
struct Approval {
    request: Request,
    id: Value,
    local: String,
}

pub struct CodexCodec {
    state: CodexState,
    spec: Option<SessionSpec>,
    next_id: u64,
    pending: HashMap<u64, Pending>,
    approvals: HashMap<String, Approval>,
    thread: Option<String>,
    turn: Option<Turn>,
    // Native turn IDs from a resume transcript must never bind to a new local turn.
    retired: VecDeque<String>,
    rewind: Option<rewind::Rewind>,
    rollback_available: bool,
}
impl Default for CodexCodec {
    fn default() -> Self {
        Self::new()
    }
}
fn split_provider_model(raw: &str) -> (Option<&str>, &str) {
    if let Some((provider, model)) = raw.split_once('/') {
        let provider = provider.trim();
        let model = model.trim();
        if !provider.is_empty() && !model.is_empty() {
            return (Some(provider), model);
        }
    }
    (None, raw)
}

const MODEL_CONTEXT_WINDOW: &str = "model_context_window";

fn profile_context_window(spec: &SessionSpec, provider: &str, model: &str) -> Option<i64> {
    let home = codex_home(spec)?;
    read_codex_profiles(&home).find_map(|content| {
        let profile = content.parse::<toml::Table>().ok()?;
        if profile.get("model_provider")?.as_str()? != provider
            || profile.get("model")?.as_str()? != model
        {
            return None;
        }
        profile
            .get(MODEL_CONTEXT_WINDOW)?
            .as_integer()
            .filter(|&window| window > 0)
    })
}

impl CodexCodec {
    pub fn new() -> Self {
        Self {
            state: CodexState::New,
            spec: None,
            next_id: 1,
            pending: HashMap::new(),
            approvals: HashMap::new(),
            thread: None,
            turn: None,
            retired: VecDeque::new(),
            rewind: None,
            rollback_available: true,
        }
    }
    pub fn state(&self) -> CodexState {
        self.state
    }
    pub fn thread_id(&self) -> Option<&str> {
        self.thread.as_deref()
    }
    fn rpc(&mut self, method: &str, params: Value, kind: Pending) -> Action {
        let id = self.next_id;
        self.next_id += 1;
        self.pending.insert(id, kind);
        Action::WriteJson(json!({"id":id,"method":method,"params":params}))
    }
    fn reviewer(&self) -> &'static str {
        if self.spec.as_ref().unwrap().permission_mode == PermissionMode::AutoReview {
            "auto_review"
        } else {
            "user"
        }
    }
    fn policy(&self) -> (&'static str, &'static str, Value) {
        match self.spec.as_ref().unwrap().permission_mode {
            PermissionMode::Bypass => (
                "never",
                "danger-full-access",
                json!({"type":"dangerFullAccess"}),
            ),
            PermissionMode::Plan => ("on-request", "read-only", json!({"type":"readOnly"})),
            PermissionMode::Default | PermissionMode::AcceptEdits | PermissionMode::AutoReview => (
                "on-request",
                "workspace-write",
                json!({"type":"workspaceWrite","networkAccess":false,"writableRoots":[],
                    "excludeSlashTmp":false,"excludeTmpdirEnvVar":false}),
            ),
        }
    }
    fn load_thread(&mut self) -> Action {
        self.state = CodexState::LoadingThread;
        let spec = self.spec.as_ref().unwrap();
        let resume = spec.resume.as_ref().map(|h| h.native_id.clone());
        let (approval, sandbox, _) = self.policy();
        let mut params = json!({"cwd":spec.cwd,"approvalPolicy":approval,"approvalsReviewer":self.reviewer(),"sandbox":sandbox});
        if let Some(raw_cfg) = spec.env.get("CODEX_THREAD_CONFIG_JSON")
            && let Ok(cfg @ Value::Object(_)) = serde_json::from_str::<Value>(raw_cfg)
        {
            params["config"] = cfg;
        }
        if let Some(model) = &spec.model {
            let (provider, bare_model) = split_provider_model(model);
            params["model"] = json!(bare_model);
            if let Some(provider) = provider {
                params["modelProvider"] = json!(provider);
                if params["config"].get(MODEL_CONTEXT_WINDOW).is_none()
                    && let Some(window) = profile_context_window(spec, provider, bare_model)
                {
                    params["config"][MODEL_CONTEXT_WINDOW] = json!(window);
                }
            }
        }
        let method = if let Some(id) = &resume {
            params["threadId"] = json!(id);
            // Include history IDs so delayed old-turn notifications can be rejected.
            "thread/resume"
        } else {
            "thread/start"
        };
        self.rpc(method, params, Pending::Thread { resume })
    }
    fn cancel_approvals(&mut self) -> Vec<Action> {
        self.approvals
            .drain()
            .map(|(_, p)| Action::WriteJson(json!({"id":p.id,"result":p.request.result(&PermissionDecision::Cancel).expect("cancellation")})))
            .collect()
    }
    fn retire(&mut self, id: String) {
        if !self.retired.contains(&id) {
            self.retired.push_back(id);
        }
        if self.retired.len() > 256 {
            self.retired.pop_front();
        }
    }
    fn finish(&mut self, outcome: TurnOutcome) -> Vec<Action> {
        let Some(turn) = self.turn.take() else {
            return vec![];
        };
        if let Some(native) = turn.native {
            self.retire(native);
        }
        let mut actions = self.cancel_approvals();
        if let Some(id) = self
            .pending
            .iter()
            .find_map(|(id, p)| matches!(p, Pending::SteerQuestion).then_some(*id))
        {
            self.pending.remove(&id);
            actions.push(Action::QuestionSteered { accepted: false });
        }
        // A terminal notification also settles RPCs whose replies are still in flight.
        self.pending.retain(|_, p| !matches!(p, Pending::Turn { local } | Pending::Interrupt { local } if *local == turn.local));
        self.state = CodexState::Ready;
        actions.push(Action::Emit(Event::TurnFinished {
            turn_id: turn.local,
            outcome,
        }));
        actions
    }
    fn fail(&mut self, message: impl Into<String>) -> Vec<Action> {
        let message = message.into();
        let mut actions = self.finish(TurnOutcome::Failed {
            message: message.clone(),
        });
        actions.extend(self.cancel_approvals());
        self.pending.clear();
        self.state = CodexState::Failed;
        actions.push(Action::Emit(Event::SessionFailed { message }));
        actions.push(Action::Close);
        actions
    }
    fn interrupt_rpc(&mut self) -> Vec<Action> {
        let Some(turn) = &self.turn else {
            return vec![];
        };
        let Some(native) = &turn.native else {
            return vec![];
        };
        if self
            .pending
            .values()
            .any(|p| matches!(p, Pending::Interrupt { .. }))
        {
            return vec![];
        }
        let local = turn.local.clone();
        let params = json!({"threadId":self.thread,"turnId":native});
        self.state = CodexState::Interrupting;
        let mut actions = self.cancel_approvals();
        actions.push(self.rpc("turn/interrupt", params, Pending::Interrupt { local }));
        actions
    }
    fn response(&mut self, frame: Value) -> Result<Vec<Action>> {
        // Typed IDs matter: server string "1" is not client numeric 1.
        let Some(id) = frame.get("id").and_then(Value::as_u64) else {
            return Ok(vec![]);
        };
        let Some(pending) = self.pending.remove(&id) else {
            return Ok(vec![]);
        };
        if frame.get("error").is_some() && matches!(pending, Pending::Rewind) {
            return Ok(self.rewind_failed());
        }
        if matches!(pending, Pending::SteerQuestion) {
            return Ok(vec![Action::QuestionSteered {
                accepted: frame.get("error").is_none()
                    && native_turn_id(&frame["result"])
                        .and_then(Value::as_str)
                        .is_some_and(|id| {
                            self.turn.as_ref().and_then(|t| t.native.as_deref()) == Some(id)
                        }),
            }]);
        }
        if frame.get("error").is_some() && matches!(pending, Pending::Steer) {
            return Ok(vec![]);
        }
        if let Some(error) = frame.get("error") {
            let method = match &pending {
                Pending::Rewind | Pending::Steer | Pending::SteerQuestion => {
                    unreachable!("handled earlier")
                }
                Pending::Initialize => "initialize",
                Pending::Thread { resume: Some(_) } => "thread/resume",
                Pending::Thread { .. } => "thread/start",
                Pending::Turn { .. } => "turn/start",
                Pending::Compact => "thread/compact/start",
                Pending::Interrupt { .. } => "turn/interrupt",
            };
            let code = error.get("code").and_then(Value::as_i64).unwrap_or(0);
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown RPC error");
            return Ok(self.fail(format!("Codex {method} RPC error {code}: {message}")));
        }
        let Some(result) = frame.get("result") else {
            if matches!(pending, Pending::Rewind) {
                return Ok(self.rewind_failed());
            }
            return Ok(self.fail("Codex response missing result/error"));
        };
        match pending {
            Pending::Rewind => self.rewind_response(result),
            Pending::Initialize => {
                if self.state != CodexState::Initializing {
                    return Ok(self.fail("unexpected initialize response"));
                }
                self.rollback_available = rewind::rollback_available(result["userAgent"].as_str());
                let initialized = Action::WriteJson(json!({"method":"initialized","params":{}}));
                let load = self.load_thread();
                Ok(vec![initialized, load])
            }
            Pending::Thread { resume } => {
                let Some(thread) = result.get("thread") else {
                    return Ok(self.fail("Codex thread response missing thread"));
                };
                let Some(id) = nonempty(thread.get("id")) else {
                    return Ok(self.fail("Codex thread response missing native ID"));
                };
                if resume.as_ref().is_some_and(|expected| expected != id) {
                    return Ok(
                        self.fail("Codex thread/resume returned a different native thread ID")
                    );
                }
                let spec = self.spec.as_ref().unwrap();
                if let Some(cwd) = result
                    .get("cwd")
                    .or_else(|| thread.get("cwd"))
                    .and_then(Value::as_str)
                    && std::path::Path::new(cwd) != spec.cwd
                {
                    return Ok(self.fail("Codex resumed thread cwd mismatch"));
                }
                let cwd = spec.cwd.clone();
                if let Some(turns) = thread.get("turns").and_then(Value::as_array) {
                    for turn in turns.iter().rev().take(256).rev() {
                        if let Some(id) = nonempty(turn.get("id")) {
                            self.retire(id.into());
                        }
                    }
                }
                let handle = ResumeHandle {
                    provider: ProviderKind::Codex,
                    native_id: id.into(),
                    cwd,
                };
                self.thread = Some(id.into());
                self.state = CodexState::Ready;
                Ok(vec![
                    Action::Emit(Event::PersistenceUpdated(handle)),
                    Action::Emit(Event::Ready),
                ])
            }
            Pending::Turn { local } => {
                if self.turn.as_ref().is_none_or(|t| t.local != local) {
                    return Ok(vec![]);
                }
                let Some(native) = result.get("turn").and_then(|t| nonempty(t.get("id"))) else {
                    return Ok(self.fail("Codex turn/start response missing native turn ID"));
                };
                if self.retired.iter().any(|id| id == native) {
                    return Ok(self.fail("Codex reused a retired native turn ID"));
                }
                self.turn.as_mut().unwrap().native = Some(native.into());
                self.state = CodexState::Running;
                let buffered = std::mem::take(&mut self.turn.as_mut().unwrap().buffered);
                self.turn.as_mut().unwrap().buffered_bytes = 0;
                let mut actions = vec![Action::TurnStarted { turn_id: local }];
                for frame in buffered {
                    actions.extend(self.dispatch(frame)?);
                    if self.turn.is_none() {
                        break;
                    }
                }
                if self.turn.as_ref().is_some_and(|t| t.interrupt) {
                    actions.extend(self.interrupt_rpc());
                }
                Ok(actions)
            }
            Pending::Compact => Ok(vec![]),
            Pending::Steer => Ok(vec![]),
            Pending::SteerQuestion => unreachable!("handled earlier"),
            Pending::Interrupt { local } => {
                // Ack is not a terminal event: await turn/completed (or fail on exit).
                if self.turn.as_ref().is_some_and(|t| t.local == local) {
                    self.state = CodexState::Interrupting;
                }
                Ok(vec![])
            }
        }
    }
    fn server_request(&mut self, frame: Value) -> Result<Vec<Action>> {
        let id = frame["id"].clone();
        let method = frame["method"].as_str().unwrap_or("");
        let params = &frame["params"];
        let mcp = method == "mcpServer/elicitation/request";
        let question = matches!(
            method,
            "item/tool/requestUserInput" | "tool/requestUserInput"
        );
        if !mcp
            && !question
            && !matches!(
                method,
                "item/commandExecution/requestApproval" | "item/fileChange/requestApproval"
            )
        {
            return Ok(vec![Action::WriteJson(
                json!({"id":id,"error":{"code":-32601,"message":"Unsupported Codex server request"}}),
            )]);
        }
        let scoped = self.matches_turn(params)
            || (mcp
                && (params["turnId"].is_null() || params["turnId"] == "")
                && self.matches_thread(params)
                && self.turn.as_ref().is_some_and(|t| t.native.is_some()));
        if !scoped || self.state == CodexState::Interrupting {
            let result = if mcp {
                json!({"action":"cancel","content":null,"_meta":null})
            } else if question {
                json!({"answers":{}})
            } else {
                json!({"decision":"cancel"})
            };
            return Ok(vec![Action::WriteJson(json!({"id":id,"result":result}))]);
        }
        if self.approvals.values().any(|pending| pending.id == id) {
            return Ok(vec![]);
        }
        let local = self.turn.as_ref().unwrap().local.clone();
        let (key, request, event) = if question || mcp {
            let parsed = if question {
                questions::question_request(params)
            } else {
                questions::elicitation(params)
            };
            let Some((kind, request)) = parsed else {
                let result = if mcp {
                    json!({"action":"decline","content":null,"_meta":null})
                } else {
                    json!({"answers":{}})
                };
                return Ok(vec![Action::WriteJson(json!({"id":id,"result":result}))]);
            };
            (
                request["id"].as_str().unwrap().to_owned(),
                kind,
                Event::InteractiveRequest {
                    turn_id: local.clone(),
                    request,
                },
            )
        } else {
            let key = format!("codex:{id}");
            let event = Event::PermissionRequest {
                request_id: key.clone(),
                turn_id: Some(local.clone()),
                tool_name: if method == "item/commandExecution/requestApproval" {
                    "CodexBash"
                } else {
                    "CodexFileChange"
                }
                .into(),
                input: params.clone(),
            };
            (key, Request::Approval, event)
        };
        if self.approvals.contains_key(&key) {
            return Ok(vec![Action::WriteJson(
                json!({"id":id,"result":{"answers":{}}}),
            )]);
        }
        if self.approvals.len() >= self.spec.as_ref().unwrap().queue_capacity {
            return Ok(self.fail("Codex approval queue overflow"));
        }
        self.approvals.insert(key, Approval { id, local, request });
        Ok(vec![Action::Emit(event)])
    }
    fn matches_thread(&self, params: &Value) -> bool {
        // Older app-server notifications may omit the root thread context. This
        // transport owns one root thread; an explicit foreign/invalid ID never routes.
        params.get("threadId").is_none_or(|id| {
            id.as_str()
                .is_some_and(|id| Some(id) == self.thread.as_deref())
        })
    }
    fn matches_turn(&self, params: &Value) -> bool {
        let Some(native) = self.turn.as_ref().and_then(|turn| turn.native.as_deref()) else {
            return false;
        };
        self.matches_thread(params)
            && native_turn_id(params).is_none_or(|id| id.as_str() == Some(native))
    }
    fn notification(&mut self, frame: Value) -> Result<Vec<Action>> {
        let method = frame["method"].as_str().unwrap_or("");
        let params = &frame["params"];
        if method == "serverRequest/resolved" && self.matches_thread(params) {
            let Some(key) = self.approvals.iter().find_map(|(key, p)| {
                (matches!(p.request, Request::Elicitation) && p.id == params["requestId"])
                    .then(|| key.clone())
            }) else {
                return Ok(vec![]);
            };
            let mut actions = self.on_command(Command::ReplyPermission {
                request_id: key.clone(),
                decision: PermissionDecision::Cancel,
            })?;
            actions.push(Action::Emit(Event::PermissionCancelled { request_id: key }));
            return Ok(actions);
        }
        if method == "turn/started" {
            if self.state == CodexState::StartingTurn
                && self.turn.as_ref().is_some_and(|t| t.native.is_none())
                && self.matches_thread(params)
                && let Some(native) = params.get("turn").and_then(|t| nonempty(t.get("id")))
                && !self.retired.iter().any(|id| id == native)
            {
                let local = self.turn.as_ref().unwrap().local.clone();
                self.turn.as_mut().unwrap().native = Some(native.into());
                self.state = CodexState::Running;
                let buffered = std::mem::take(&mut self.turn.as_mut().unwrap().buffered);
                self.turn.as_mut().unwrap().buffered_bytes = 0;
                let mut actions = vec![Action::TurnStarted { turn_id: local }];
                for frame in buffered {
                    actions.extend(self.dispatch(frame)?);
                    if self.turn.is_none() {
                        break;
                    }
                }
                if self.turn.as_ref().is_some_and(|t| t.interrupt) {
                    actions.extend(self.interrupt_rpc());
                }
                return Ok(actions);
            }
            return Ok(vec![]);
        }
        if !self.matches_turn(params) {
            return Ok(vec![]);
        }
        let local = self.turn.as_ref().unwrap().local.clone();
        let message_id = params
            .get("itemId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let event = match method {
            "item/agentMessage/delta"
            | "item/reasoning/summaryTextDelta"
            | "item/reasoning/textDelta" => {
                let Some(text) = params.get("delta").and_then(Value::as_str) else {
                    return Ok(self.fail("Codex delta is not text"));
                };
                let turn = self.turn.as_mut().unwrap();
                turn.bytes = turn.bytes.saturating_add(text.len());
                if turn.bytes > self.spec.as_ref().unwrap().max_frame_bytes {
                    return Ok(self.fail("Codex turn content exceeds state limit"));
                }
                if method == "item/agentMessage/delta" {
                    if let Some(id) = &message_id {
                        if id.len() > 1024 {
                            return Ok(self.fail("Codex message ID exceeds limit"));
                        }
                        turn.text.entry(id.clone()).or_default().push_str(text);
                        if turn.text.len()
                            > self.spec.as_ref().unwrap().queue_capacity.saturating_mul(4)
                        {
                            return Ok(self.fail("Codex message state overflow"));
                        }
                    }
                    Event::TextDelta {
                        turn_id: local,
                        message_id,
                        text: text.into(),
                    }
                } else {
                    Event::ThinkingDelta {
                        turn_id: local,
                        message_id,
                        text: text.into(),
                    }
                }
            }
            "item/started" => {
                let item = &params["item"];
                let name = match item["type"].as_str().unwrap_or("") {
                    "commandExecution" => "CodexBash",
                    "fileChange" => "CodexFileChange",
                    "mcpToolCall" => "mcp",
                    "webSearch" => "web_search",
                    _ => return Ok(vec![]),
                };
                let Some(id) = nonempty(item.get("id")) else {
                    return Ok(self.fail("Codex tool missing item ID"));
                };
                let turn = self.turn.as_mut().unwrap();
                if !turn.tools.insert(id.into()) {
                    return Ok(vec![]);
                }
                if turn.tools.len() > self.spec.as_ref().unwrap().queue_capacity.saturating_mul(4) {
                    return Ok(self.fail("Codex tool state overflow"));
                }
                Event::ToolCall {
                    turn_id: local,
                    tool_id: id.into(),
                    name: name.into(),
                    input: item.clone(),
                }
            }
            "item/completed" => {
                let item = &params["item"];
                match item["type"].as_str().unwrap_or("") {
                    "agentMessage"
                        if item["delivery"] == "async"
                            && let Some(request) = questions::async_request(item) =>
                    {
                        let turn = self.turn.as_mut().unwrap();
                        if !turn
                            .async_items
                            .insert(request["id"].as_str().unwrap().into())
                        {
                            return Ok(vec![]);
                        }
                        if turn.async_items.len() > self.spec.as_ref().unwrap().queue_capacity {
                            return Ok(self.fail("Codex question state overflow"));
                        }
                        Event::InteractiveRequest {
                            turn_id: local,
                            request,
                        }
                    }
                    "agentMessage" => {
                        let (Some(id), Some(text)) =
                            (nonempty(item.get("id")), item["text"].as_str())
                        else {
                            return Ok(self.fail("Codex completed message missing ID/text"));
                        };
                        let turn = self.turn.as_mut().unwrap();
                        if !turn.text.contains_key(id)
                            && turn.text.len()
                                >= self.spec.as_ref().unwrap().queue_capacity.saturating_mul(4)
                        {
                            return Ok(self.fail("Codex message state overflow"));
                        }
                        let previous = turn.text.entry(id.into()).or_default();
                        let Some(suffix) = text.strip_prefix(previous.as_str()) else {
                            if previous.starts_with(text) {
                                return Ok(vec![]);
                            }
                            return Ok(self
                                .fail("Codex completed message conflicts with streamed content"));
                        };
                        let suffix = suffix.to_owned();
                        turn.bytes = turn.bytes.saturating_add(suffix.len());
                        if turn.bytes > self.spec.as_ref().unwrap().max_frame_bytes {
                            return Ok(self.fail("Codex turn content exceeds state limit"));
                        }
                        *previous = text.into();
                        if suffix.is_empty() {
                            return Ok(vec![]);
                        }
                        Event::TextDelta {
                            turn_id: local,
                            message_id: Some(id.into()),
                            text: suffix,
                        }
                    }
                    "commandExecution" | "fileChange" | "mcpToolCall" | "webSearch" => {
                        let Some(id) = nonempty(item.get("id")) else {
                            return Ok(vec![]);
                        };
                        let is_error = matches!(
                            item["status"].as_str(),
                            Some("failed" | "declined" | "canceled")
                        ) || item["exitCode"].as_i64().is_some_and(|code| code != 0)
                            || item.get("error").is_some_and(|e| !e.is_null());
                        Event::ToolResult {
                            turn_id: local,
                            tool_id: id.into(),
                            result: codex_tool_result(item),
                            is_error,
                        }
                    }
                    _ => return Ok(vec![]),
                }
            }
            "error" if params["willRetry"] == true => {
                let raw = params["error"]["message"]
                    .as_str()
                    .unwrap_or("reconnecting")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                let detail = truncate_utf8(&raw, 200);
                Event::ThinkingDelta {
                    turn_id: local,
                    message_id: None,
                    text: format!("[Codex retrying: {detail}]\n"),
                }
            }
            "error" => {
                return Ok(self.finish(TurnOutcome::Failed {
                    message: params["error"]["message"]
                        .as_str()
                        .unwrap_or("Codex turn error")
                        .into(),
                }));
            }
            "turn/completed" => {
                let turn = &params["turn"];
                let outcome = match turn["status"].as_str() {
                    Some("completed") => TurnOutcome::Completed,
                    Some("interrupted") => TurnOutcome::Interrupted,
                    Some("failed") => TurnOutcome::Failed {
                        message: turn["error"]["message"]
                            .as_str()
                            .unwrap_or("Codex turn failed")
                            .into(),
                    },
                    _ => return Ok(self.fail("Codex terminal turn has invalid status")),
                };
                return Ok(self.finish(outcome));
            }
            _ => return Ok(vec![]),
        };
        Ok(vec![Action::Emit(event)])
    }
    fn dispatch(&mut self, frame: Value) -> Result<Vec<Action>> {
        if frame.get("method").is_some() {
            if frame.get("id").is_some() {
                self.server_request(frame)
            } else {
                self.notification(frame)
            }
        } else {
            self.response(frame)
        }
    }
}
fn native_turn_id(params: &Value) -> Option<&Value> {
    params
        .get("turnId")
        .or_else(|| params.get("turn").and_then(|turn| turn.get("id")))
}
fn nonempty(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty() && s.len() <= 1024)
}
const MAX_CODEX_TOOL_OUTPUT_BYTES: usize = 32 * 1024;
fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}
fn codex_tool_result(item: &Value) -> Value {
    let mut out = item.clone();
    if let Some(obj) = out.as_object_mut()
        && let Some(agg) = obj
            .get("aggregatedOutput")
            .and_then(Value::as_str)
            .filter(|s| s.len() > MAX_CODEX_TOOL_OUTPUT_BYTES)
    {
        let truncated = truncate_utf8(agg, MAX_CODEX_TOOL_OUTPUT_BYTES);
        obj.insert("aggregatedOutput".into(), Value::String(truncated));
    }
    out
}
impl Codec for CodexCodec {
    fn configure(&self, spec: &mut SessionSpec) -> Result<()> {
        spec.validate()?;
        if spec.provider != ProviderKind::Codex {
            return Err(ProviderError::Protocol("Codex provider mismatch".into()));
        }
        if !spec.args.iter().any(|a| a == "app-server") {
            spec.args.push("app-server".into());
        }
        Ok(())
    }
    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>> {
        spec.validate()?;
        if spec.provider != ProviderKind::Codex || self.state != CodexState::New {
            return Err(ProviderError::Protocol(
                "invalid Codex session start".into(),
            ));
        }
        self.spec = Some(spec.clone());
        self.state = CodexState::Initializing;
        Ok(vec![self.rpc("initialize", json!({"clientInfo":{"name":"rust-paseo","title":"Paseo","version":env!("CARGO_PKG_VERSION")},
            "capabilities":{"experimentalApi":true,"mcpServerOpenaiFormElicitation":true}}), Pending::Initialize)])
    }
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        if matches!(self.state, CodexState::Closed | CodexState::Failed) {
            return Err(ProviderError::Closed);
        }
        match command {
            Command::ReadPromptHistory { request_id } => Ok(self.begin_prompt_history(request_id)),
            Command::RewindConversation {
                request_id,
                message_id,
            } => Ok(self.begin_rewind(request_id, message_id)),
            Command::Send { turn_id, text } => {
                if self.rewind.is_some() {
                    return Err(ProviderError::Protocol("Codex rewind is in flight".into()));
                }
                if self.state != CodexState::Ready || self.turn.is_some() {
                    return Err(ProviderError::Protocol(
                        "Codex session is not ready for a new turn".into(),
                    ));
                }
                if turn_id.is_empty() || turn_id.len() > 1024 {
                    return Err(ProviderError::Protocol(
                        "Codex local turn ID must be nonempty and at most 1024 bytes".into(),
                    ));
                }
                let spec = self.spec.as_ref().unwrap();
                let (approval, _, sandbox) = self.policy();
                let mut params = json!({"threadId":self.thread,"cwd":spec.cwd,"input":[{"type":"text","text":text,"text_elements":[]}],
                    "approvalPolicy":approval,"approvalsReviewer":self.reviewer(),"sandboxPolicy":sandbox});
                if let Some(model) = &spec.model {
                    let (_, bare_model) = split_provider_model(model);
                    params["model"] = json!(bare_model);
                }
                if let Some(effort) = spec
                    .effort
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    params["effort"] = json!(effort);
                }
                self.turn = Some(Turn {
                    local: turn_id.clone(),
                    native: None,
                    interrupt: false,
                    buffered: VecDeque::new(),
                    buffered_bytes: 0,
                    text: HashMap::new(),
                    tools: HashSet::new(),
                    async_items: HashSet::new(),
                    bytes: 0,
                });
                self.state = CodexState::StartingTurn;
                if text.trim() == "/compact" {
                    return Ok(vec![self.rpc(
                        "thread/compact/start",
                        json!({"threadId": self.thread}),
                        Pending::Compact,
                    )]);
                }
                Ok(vec![self.rpc(
                    "turn/start",
                    params,
                    Pending::Turn { local: turn_id },
                )])
            }
            Command::ReplyPermission {
                request_id,
                decision,
            } => {
                let pending = self.approvals.get(&request_id).ok_or_else(|| {
                    ProviderError::Protocol("unknown Codex approval request".into())
                })?;
                if self.turn.as_ref().is_none_or(|t| t.local != pending.local) {
                    return Err(ProviderError::Protocol("stale Codex approval".into()));
                }
                let result = pending.request.result(&decision)?;
                let pending = self.approvals.remove(&request_id).unwrap();
                Ok(vec![Action::WriteJson(
                    json!({"id":pending.id,"result":result}),
                )])
            }
            command @ (Command::Steer { .. } | Command::SteerQuestion { .. }) => {
                let (text, kind) = match command {
                    Command::Steer { text } => (text, Pending::Steer),
                    Command::SteerQuestion { text } => (text, Pending::SteerQuestion),
                    _ => unreachable!(),
                };
                if self.state == CodexState::Running
                    && let Some(native) = self.turn.as_ref().and_then(|t| t.native.clone())
                {
                    let params = json!({
                        "threadId": self.thread,
                        "expectedTurnId": native,
                        "input": [{"type": "text", "text": text, "text_elements": []}],
                    });
                    return Ok(vec![self.rpc("turn/steer", params, kind)]);
                }
                if matches!(kind, Pending::SteerQuestion) {
                    return Err(ProviderError::Protocol(
                        "The active Codex turn changed. Retry sending your answer.".into(),
                    ));
                }
                Ok(vec![])
            }
            Command::Interrupt => {
                if let Some(turn) = &mut self.turn {
                    turn.interrupt = true;
                    Ok(self.interrupt_rpc())
                } else {
                    Ok(vec![])
                }
            }
            Command::Close => {
                let mut actions = self.finish(TurnOutcome::Interrupted);
                actions.extend(self.cancel_approvals());
                self.pending.clear();
                self.state = CodexState::Closed;
                actions.push(Action::Close);
                Ok(actions)
            }
        }
    }
    fn on_frame(&mut self, frame: Value) -> Result<Vec<Action>> {
        if matches!(self.state, CodexState::Closed | CodexState::Failed) {
            return Ok(vec![]);
        }
        if !frame.is_object() {
            return Ok(self.fail("Codex frame must be a JSON object"));
        }
        if frame.get("id").is_some_and(|id| {
            id.as_u64().is_none()
                && id.as_i64().is_none()
                && !id.as_str().is_some_and(|id| id.len() <= 1024)
        }) {
            return Ok(
                self.fail("Codex RPC ID must be an integer or a string of at most 1024 bytes")
            );
        }
        // The start response remains authoritative even when notifications omit
        // turnId (as permitted by the original transport's notification schemas).
        // Buffer supported turn traffic only; optional extension noise must not
        // consume this budget. Foreign explicit IDs are still rejected on replay.
        if self.turn.as_ref().is_some_and(|t| t.native.is_none())
            && matches!(
                frame["method"].as_str(),
                Some(
                    "item/agentMessage/delta"
                        | "item/reasoning/summaryTextDelta"
                        | "item/reasoning/textDelta"
                        | "item/started"
                        | "item/completed"
                        | "error"
                        | "turn/completed"
                        | "item/commandExecution/requestApproval"
                        | "item/fileChange/requestApproval"
                        | "item/tool/requestUserInput"
                        | "tool/requestUserInput"
                        | "mcpServer/elicitation/request"
                        | "serverRequest/resolved"
                )
            )
            && self.matches_thread(&frame["params"])
            && !self.retired.iter().any(|id| {
                Some(id.as_str()) == native_turn_id(&frame["params"]).and_then(Value::as_str)
            })
        {
            let turn = self.turn.as_mut().unwrap();
            let bytes = frame.to_string().len();
            if turn.buffered.len() >= self.spec.as_ref().unwrap().queue_capacity
                || turn.buffered_bytes.saturating_add(bytes)
                    > self.spec.as_ref().unwrap().max_frame_bytes
            {
                return Ok(self.fail("Codex pre-response event buffer overflow"));
            }
            turn.buffered_bytes += bytes;
            turn.buffered.push_back(frame);
            return Ok(vec![]);
        }
        self.dispatch(frame)
    }
    fn on_exit(&mut self, code: Option<i32>) -> Result<Vec<Action>> {
        if matches!(self.state, CodexState::Closed | CodexState::Failed) {
            self.pending.clear();
            self.approvals.clear();
            return Ok(vec![]);
        }
        if self.turn.is_some() || !self.pending.is_empty() || code != Some(0) {
            return Ok(self.fail(format!("Codex app-server exited ({code:?})")));
        }
        self.state = CodexState::Closed;
        Ok(vec![])
    }
    fn pending_count(&self) -> usize {
        self.pending.len() + self.approvals.len()
    }
}

#[cfg(test)]
mod provider_model_tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn profile_context_window_requires_exact_top_level_fields_and_a_positive_integer() {
        let home = tempfile::tempdir().unwrap();
        let mut spec = SessionSpec::new(ProviderKind::Codex, "codex", home.path());
        spec.env
            .insert("CODEX_HOME".into(), home.path().to_str().unwrap().into());
        let path = home.path().join("relay.config.toml");
        let selection = "model_provider = \"relay\"\nmodel = \"model-a\"\n";
        for value in [
            "",
            "model_context_window = 0",
            "model_context_window = -1",
            "model_context_window = 500000.0",
            "model_context_window = \"500000\"",
            "model_context_window = true",
            "model_context_window = 9223372036854775808",
            "[model_providers.relay]\nmodel_context_window = 500000",
            "description = '''\nmodel_context_window = 500000\n'''",
        ] {
            std::fs::write(&path, format!("{selection}{value}\n")).unwrap();
            assert_eq!(profile_context_window(&spec, "relay", "model-a"), None);
        }
        std::fs::write(
            &path,
            format!("{selection}model_context_window = 500000 # tokens\n"),
        )
        .unwrap();
        assert_eq!(
            profile_context_window(&spec, "relay", "model-a"),
            Some(500_000)
        );
        assert_eq!(profile_context_window(&spec, "Relay", "model-a"), None);
        assert_eq!(profile_context_window(&spec, "relay", "model-A"), None);

        let fallback = home.path().join(".codex");
        std::fs::create_dir(&fallback).unwrap();
        std::fs::rename(&path, fallback.join("relay.config.toml")).unwrap();
        spec.env
            .insert("HOME".into(), home.path().to_str().unwrap().into());
        assert_eq!(profile_context_window(&spec, "relay", "model-a"), None);
        spec.env.remove("CODEX_HOME");
        assert_eq!(
            profile_context_window(&spec, "relay", "model-a"),
            Some(500_000)
        );
    }

    #[test]
    fn splits_provider_model_and_forwards_effort() {
        assert_eq!(
            split_provider_model("relay/model-a"),
            (Some("relay"), "model-a")
        );
        assert_eq!(split_provider_model("model-a"), (None, "model-a"));
        assert_eq!(split_provider_model("/model-a"), (None, "/model-a"));

        let mut codec = CodexCodec::new();
        let mut spec = SessionSpec::new(
            ProviderKind::Codex,
            PathBuf::from("codex"),
            PathBuf::from("/tmp"),
        );
        spec.model = Some("relay/model-a".into());
        spec.effort = Some("max".into());
        let _ = codec.start(&spec).unwrap();
        let actions = codec
            .on_frame(json!({"id": 1, "result": {"userAgent": "codex-test"}}))
            .unwrap();
        let thread_start = actions
            .iter()
            .find_map(|a| match a {
                Action::WriteJson(v) if v["method"] == "thread/start" => Some(v),
                _ => None,
            })
            .expect("thread/start RPC");
        assert_eq!(thread_start["params"]["modelProvider"], "relay");
        assert_eq!(thread_start["params"]["model"], "model-a");

        let _ = codec
            .on_frame(json!({"id": 2, "result": {"thread": {"id": "th-1"}}}))
            .unwrap();
        let send_actions = codec
            .on_command(Command::Send {
                turn_id: "t-1".into(),
                text: "hi".into(),
            })
            .unwrap();
        let turn_start = send_actions
            .iter()
            .find_map(|a| match a {
                Action::WriteJson(v) if v["method"] == "turn/start" => Some(v),
                _ => None,
            })
            .expect("turn/start RPC");
        assert_eq!(turn_start["params"]["model"], "model-a");
        assert_eq!(turn_start["params"]["effort"], "max");
    }

    #[test]
    fn thread_config_steer_and_compact_rpc() {
        let mut codec = CodexCodec::new();
        let mut spec = SessionSpec::new(
            ProviderKind::Codex,
            PathBuf::from("codex"),
            PathBuf::from("/tmp"),
        );
        spec.model = Some("custom/model-b".into());
        spec.env.insert(
            "CODEX_THREAD_CONFIG_JSON".into(),
            "{\"model_auto_compact_token_limit\":2000000000}".into(),
        );
        let _ = codec.start(&spec).unwrap();
        let actions = codec
            .on_frame(json!({"id": 1, "result": {"userAgent": "codex-test"}}))
            .unwrap();
        let ts = actions
            .iter()
            .find_map(|a| match a {
                Action::WriteJson(v) if v["method"] == "thread/start" => Some(v),
                _ => None,
            })
            .expect("thread/start");
        assert_eq!(
            ts["params"]["config"]["model_auto_compact_token_limit"],
            2_000_000_000u64
        );

        let _ = codec
            .on_frame(json!({"id": 2, "result": {"thread": {"id": "th-c"}}}))
            .unwrap();
        let _ = codec
            .on_command(Command::Send {
                turn_id: "t1".into(),
                text: "work".into(),
            })
            .unwrap();
        let _ = codec
            .on_frame(json!({"id": 3, "result": {"turn": {"id": "nt-1"}}}))
            .unwrap();
        let steer_actions = codec
            .on_command(Command::Steer {
                text: "wrap up".into(),
            })
            .unwrap();
        let steer_rpc = steer_actions
            .iter()
            .find_map(|a| match a {
                Action::WriteJson(v) if v["method"] == "turn/steer" => Some(v),
                _ => None,
            })
            .expect("turn/steer RPC");
        assert_eq!(steer_rpc["params"]["expectedTurnId"], "nt-1");
        let _ = codec.on_frame(json!({"id": 4, "result": {}})).unwrap();
        let _ = codec.on_frame(json!({"method": "turn/completed", "params": {"threadId": "th-c", "turn": {"id": "nt-1", "status": "completed"}}})).unwrap();

        let cmp_actions = codec
            .on_command(Command::Send {
                turn_id: "t2".into(),
                text: "/compact".into(),
            })
            .unwrap();
        let cmp_rpc = cmp_actions
            .iter()
            .find_map(|a| match a {
                Action::WriteJson(v) if v["method"] == "thread/compact/start" => Some(v),
                _ => None,
            })
            .expect("thread/compact/start RPC");
        assert_eq!(cmp_rpc["params"]["threadId"], "th-c");
        let _ = codec.on_frame(json!({"id": 5, "result": {}})).unwrap();
        let started = codec.on_frame(json!({"method": "turn/started", "params": {"threadId": "th-c", "turn": {"id": "nt-cmp"}}})).unwrap();
        assert!(
            started
                .iter()
                .any(|a| matches!(a, Action::TurnStarted { turn_id } if turn_id == "t2"))
        );
        let done = codec.on_frame(json!({"method": "turn/completed", "params": {"threadId": "th-c", "turn": {"id": "nt-cmp", "status": "completed"}}})).unwrap();
        assert!(done.iter().any(|a| matches!(a, Action::Emit(Event::TurnFinished { turn_id, outcome: TurnOutcome::Completed }) if turn_id == "t2")));
    }

    #[test]
    fn emits_tool_result_on_completed_tool_items_and_retry_notice() {
        let mut codec = CodexCodec::new();
        let spec = SessionSpec::new(
            ProviderKind::Codex,
            PathBuf::from("codex"),
            PathBuf::from("/tmp"),
        );
        let _ = codec.start(&spec).unwrap();
        let _ = codec.on_frame(json!({"id": 1, "result": {}})).unwrap();
        let _ = codec
            .on_frame(json!({"id": 2, "result": {"thread": {"id": "th-r"}}}))
            .unwrap();
        let _ = codec
            .on_command(Command::Send {
                turn_id: "t-r".into(),
                text: "run".into(),
            })
            .unwrap();
        let _ = codec
            .on_frame(json!({"id": 3, "result": {"turn": {"id": "nt-r"}}}))
            .unwrap();

        let retry = codec
            .on_frame(json!({
                "method": "error",
                "params": {
                    "threadId": "th-r",
                    "turnId": "nt-r",
                    "willRetry": true,
                    "error": {"message": "stream disconnected, retrying"}
                }
            }))
            .unwrap();
        assert!(matches!(
            retry.as_slice(),
            [Action::Emit(Event::ThinkingDelta { turn_id, text, .. })]
                if turn_id == "t-r" && text.contains("stream disconnected, retrying")
        ));
        assert_eq!(codec.state(), CodexState::Running);

        let completed = codec
            .on_frame(json!({
                "method": "item/completed",
                "params": {
                    "threadId": "th-r",
                    "turnId": "nt-r",
                    "item": {
                        "type": "commandExecution",
                        "id": "exec-1",
                        "status": "completed",
                        "exitCode": 0,
                        "aggregatedOutput": "ok\n"
                    }
                }
            }))
            .unwrap();
        assert!(matches!(
            completed.as_slice(),
            [Action::Emit(Event::ToolResult { turn_id, tool_id, is_error: false, result })]
                if turn_id == "t-r" && tool_id == "exec-1" && result["aggregatedOutput"] == "ok\n"
        ));

        let failed = codec
            .on_frame(json!({
                "method": "item/completed",
                "params": {
                    "threadId": "th-r",
                    "turnId": "nt-r",
                    "item": {
                        "type": "commandExecution",
                        "id": "exec-2",
                        "status": "failed",
                        "exitCode": 127,
                        "aggregatedOutput": "rg: not found\n"
                    }
                }
            }))
            .unwrap();
        assert!(matches!(
            failed.as_slice(),
            [Action::Emit(Event::ToolResult { turn_id, tool_id, is_error: true, .. })]
                if turn_id == "t-r" && tool_id == "exec-2"
        ));
    }
}

#[cfg(test)]
#[path = "codex_questions_tests.rs"]
mod question_tests;

#[cfg(test)]
#[path = "codex_session_tests.rs"]
mod session_tests;
