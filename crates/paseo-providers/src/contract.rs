//! Shared provider contract. Codecs are synchronous state machines; the runtime owns all I/O.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, path::PathBuf, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderKind {
    Claude,
    Codex,
    Antigravity,
    OpenCode,
}
impl std::str::FromStr for ProviderKind {
    type Err = ProviderError;
    fn from_str(value: &str) -> Result<Self> {
        match value {
            "opencode" => Ok(Self::OpenCode),
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            "antigravity" | "agy" => Ok(Self::Antigravity),
            _ => Err(ProviderError::Unsupported(value.into())),
        }
    }
}
impl TryFrom<&str> for ProviderKind {
    type Error = ProviderError;
    fn try_from(value: &str) -> Result<Self> {
        value.parse()
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeHandle {
    pub provider: ProviderKind,
    pub native_id: String,
    pub cwd: PathBuf,
}
pub type PersistenceHandle = ResumeHandle;
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    #[default]
    Default,
    AcceptEdits,
    AutoReview,
    Plan,
    Bypass,
}
#[derive(Debug, Clone)]
pub struct SessionSpec {
    pub provider: ProviderKind,
    pub binary: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub clear_env: bool,
    pub model: Option<String>,
    /// Provider-specific reasoning effort; currently consumed by Antigravity.
    pub effort: Option<String>,
    /// Additional workspace roots; currently consumed by Antigravity.
    pub add_dirs: Vec<PathBuf>,
    pub permission_mode: PermissionMode,
    pub resume: Option<ResumeHandle>,
    /// A new Claude UUID reserved without a transcript; mutually exclusive with resume.
    /// This is an expected identity, not an observed persistence event.
    pub fresh_session_id: Option<String>,
    pub queue_capacity: usize,
    pub max_frame_bytes: usize,
    pub handshake_timeout: Duration,
    pub shutdown_timeout: Duration,
    /// Deadline for a native history/rewind transaction; never an unbounded RPC wait.
    pub request_timeout: Duration,
    /// Maximum silence while a turn is active; stdout activity refreshes this deadline.
    pub turn_idle_timeout: Duration,
    /// Trusted host launcher, applied after the codec prepares its argv.
    pub supervisor: Option<crate::ProcessSupervisor>,
}
impl SessionSpec {
    pub fn new(
        provider: ProviderKind,
        binary: impl Into<PathBuf>,
        cwd: impl Into<PathBuf>,
    ) -> Self {
        Self {
            provider,
            binary: binary.into(),
            args: vec![],
            cwd: cwd.into(),
            env: BTreeMap::new(),
            clear_env: true,
            model: None,
            effort: None,
            add_dirs: vec![],
            permission_mode: PermissionMode::Default,
            resume: None,
            fresh_session_id: None,
            queue_capacity: 64,
            max_frame_bytes: match provider {
                ProviderKind::Claude | ProviderKind::Antigravity | ProviderKind::OpenCode => {
                    4 * 1024 * 1024
                }
                ProviderKind::Codex => 128 * 1024 * 1024,
            },
            handshake_timeout: Duration::from_secs(2),
            shutdown_timeout: Duration::from_secs(2),
            request_timeout: Duration::from_secs(15),
            turn_idle_timeout: Duration::from_secs(420),
            supervisor: None,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.queue_capacity == 0
            || self.max_frame_bytes == 0
            || self.request_timeout.is_zero()
            || self.turn_idle_timeout.is_zero()
        {
            return Err(ProviderError::Protocol(
                "queue/frame limits and request/turn idle timeouts must be positive".into(),
            ));
        }
        if let Some(id) = &self.fresh_session_id
            && (self.provider != ProviderKind::Claude
                || self.resume.is_some()
                || !uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == *id))
        {
            return Err(ProviderError::Protocol(
                "fresh session requires an exclusive canonical Claude UUID".into(),
            ));
        }
        if let Some(h) = &self.resume
            && (h.provider != self.provider
                || h.native_id.is_empty()
                || h.native_id.len() > 1024
                || h.cwd != self.cwd)
        {
            return Err(ProviderError::Protocol(
                "resume provider/native ID/cwd mismatch".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PermissionDecision {
    Allow { updated_input: Option<Value> },
    Deny { message: Option<String> },
    Cancel,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConversationRewindCut {
    AtTarget {},
    After {
        #[serde(rename = "retainedMessageId")]
        retained_message_id: Option<String>,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RewindResult {
    pub cut: ConversationRewindCut,
    pub persistence: ResumeHandle,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RewindFailure {
    #[error("Native rewind was not applied")]
    NotApplied,
    #[error("Native rewind outcome is unknown; resume and inspect provider history")]
    Unknown,
}
/// Complete native prompt index used to judge an interrupted rewind. No text or tool data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativePrompt {
    pub message_id: String,
    pub turn_id: Option<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PromptHistoryFailure {
    #[error("Native prompt history unavailable")]
    Unavailable,
    #[error("Native session is busy")]
    Busy,
    #[error("Native prompt history is unsupported")]
    Unsupported,
}
/// Complete native history with separate contracts for fork planning and recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativePromptHistory {
    /// Codex's globally unique fork index and latest native turn IDs.
    /// Claude supplies replay_prompt_ids only; it has no native turn index here.
    pub prompts: Vec<NativePrompt>,
    /// Manager replay order: removes consecutive duplicates only. Use this for judgment.
    pub replay_prompt_ids: Vec<String>,
}
pub type PromptHistoryResult = std::result::Result<NativePromptHistory, PromptHistoryFailure>;
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    ReadPromptHistory {
        request_id: u64,
    },
    RewindConversation {
        request_id: u64,
        message_id: String,
    },
    Send {
        turn_id: String,
        text: String,
    },
    Steer {
        text: String,
    },
    SteerQuestion {
        text: String,
    },
    ReplyPermission {
        request_id: String,
        decision: PermissionDecision,
    },
    Interrupt,
    Close,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TurnOutcome {
    Completed,
    Interrupted,
    Failed { message: String },
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ProviderEvent {
    Ready,
    TextDelta {
        turn_id: String,
        message_id: Option<String>,
        text: String,
    },
    ThinkingDelta {
        turn_id: String,
        message_id: Option<String>,
        text: String,
    },
    ToolCall {
        turn_id: String,
        tool_id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        turn_id: String,
        tool_id: String,
        result: Value,
        is_error: bool,
    },
    /// Headless policies denied an action; this is informational, not a replyable request.
    PermissionDenied {
        turn_id: String,
        action: String,
        display_name: Option<String>,
    },
    /// Structured Paseo question or MCP elicitation, including display metadata.
    InteractiveRequest {
        turn_id: String,
        request: Value,
    },
    PermissionCancelled {
        request_id: String,
    },
    PermissionRequest {
        request_id: String,
        turn_id: Option<String>,
        tool_name: String,
        input: Value,
    },
    TurnFinished {
        turn_id: String,
        outcome: TurnOutcome,
    },
    SessionFailed {
        message: String,
    },
    /// Native child event; the daemon persists it on the parent run's writer.
    ProviderSubagent {
        turn_id: String,
        event: Value,
    },
    PersistenceUpdated(ResumeHandle),
}
pub type Event = ProviderEvent;
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Internal admission acknowledgement; deliberately absent from public events.
    TurnStarted {
        turn_id: String,
    },
    /// Internal prompt identity after the input frame enters the bounded write queue.
    PromptSubmitted {
        turn_id: String,
        message_id: String,
    },
    /// A bounded file effect, executed off the codec and Tokio worker.
    ReadClaudePromptHistory {
        request_id: u64,
        session_id: String,
    },
    PromptHistoryComplete {
        request_id: u64,
        result: PromptHistoryResult,
    },
    RewindComplete {
        request_id: u64,
        result: std::result::Result<RewindResult, RewindFailure>,
    },
    QuestionSteered {
        accepted: bool,
    },
    WriteJson(Value),
    Emit(ProviderEvent),
    Close,
}
pub trait Codec: Send + 'static {
    /// Called before spawn. Append provider-specific arguments here; do not perform I/O.
    fn configure(&self, _spec: &mut SessionSpec) -> Result<()> {
        Ok(())
    }
    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>>;
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>>;
    fn on_frame(&mut self, frame: Value) -> Result<Vec<Action>>;
    fn on_line(&mut self, line: &[u8]) -> Result<Vec<Action>> {
        let frame = serde_json::from_slice(line)
            .map_err(|e| ProviderError::Protocol(format!("invalid JSON frame: {e}")))?;
        self.on_frame(frame)
    }
    fn on_exit(&mut self, code: Option<i32>) -> Result<Vec<Action>>;
    fn pending_count(&self) -> usize {
        0
    }
}
#[derive(Debug)]
pub enum ProviderError {
    Io(std::io::Error),
    Protocol(String),
    /// Admission failed before TurnStarted. Never carry the upstream message here.
    TurnRejected(crate::startup::StartupCategory),
    Unsupported(String),
    Closed,
    Timeout(&'static str),
    Backpressure(&'static str),
}
impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "{e}"),
            Self::Protocol(s) => write!(f, "protocol: {s}"),
            Self::TurnRejected(_) => f.write_str("protocol: provider rejected turn admission"),
            Self::Unsupported(s) => write!(f, "unsupported provider: {s}"),
            Self::Closed => write!(f, "session closed"),
            Self::Timeout(s) => write!(f, "{s} deadline exceeded"),
            Self::Backpressure(s) => write!(f, "{s} queue is full"),
        }
    }
}
impl std::error::Error for ProviderError {}
impl From<std::io::Error> for ProviderError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
pub type Result<T> = std::result::Result<T, ProviderError>;
