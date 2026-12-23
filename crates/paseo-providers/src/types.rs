//! Provider-neutral contracts. These are internal events, not Paseo wire labels.
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum ProviderError {
    #[error("{0}")]
    Startup(Box<crate::startup::StartupFailure>),
    #[error("invalid provider configuration: {0}")]
    Config(String),
    #[error("provider I/O failed: {0}")]
    Io(String),
    #[error("invalid Pi JSONL frame")]
    InvalidFrame,
    #[error("provider event could not be represented by the Paseo protocol: {0}")]
    Protocol(String),
    #[error("Pi frame exceeded the configured limit")]
    FrameTooLarge,
    #[error("Pi request timed out")]
    Timeout,
    #[error("Pi request failed: {0}")]
    Rpc(String),
    #[error("Pi exited before completing its response (code {0:?})")]
    EarlyExit(Option<i32>),
    #[error("provider task stopped")]
    TaskStopped,
}

impl From<std::io::Error> for ProviderError {
    fn from(value: std::io::Error) -> Self {
        if crate::startup::StartupFailure::is_fd_exhaustion(&value) {
            let mut failure = crate::startup::StartupFailure::spawn(&value);
            failure.stage = crate::startup::StartupStage::Preparation;
            Self::Startup(Box::new(failure))
        } else {
            Self::Io(value.to_string())
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PiMode {
    Json,
    #[default]
    Rpc,
}

impl PiMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Rpc => "rpc",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub cwd: PathBuf,
    /// Explicit home for reproducible, isolated launches; never inferred from Paseo storage.
    pub home: PathBuf,
    pub env: BTreeMap<String, String>,
    pub upstream_provider: Option<String>,
    pub model: Option<String>,
    pub thinking: Option<String>,
    pub mode: PiMode,
    pub prompt: String,
    pub session_file: Option<PathBuf>,
    /// Trusted host launcher, never derived from an Agent request or resume record.
    pub supervisor: Option<crate::ProcessSupervisor>,
}

impl SessionConfig {
    /// Recover a formal Paseo handle using a separately supplied home and environment.
    /// Only provider launch metadata is persisted, never credentials or inherited environment.
    pub fn from_resume(
        handle: &paseo_protocol::ResumeAgentRequestHandle,
        home: impl Into<PathBuf>,
    ) -> Result<Self, ProviderError> {
        let value = serde_json::to_value(handle).map_err(|_| ProviderError::InvalidFrame)?;
        if value["provider"] != "pi" {
            return Err(ProviderError::Config("resume handle is not for Pi".into()));
        }
        let file = value["nativeHandle"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                ProviderError::Config("Pi resume requires a native session file".into())
            })?;
        let cwd = value["metadata"]["cwd"]
            .as_str()
            .ok_or_else(|| ProviderError::Config("Pi resume requires an explicit cwd".into()))?;
        if !std::path::Path::new(file).is_absolute() || !std::path::Path::new(cwd).is_absolute() {
            return Err(ProviderError::Config(
                "Pi resume paths must be absolute".into(),
            ));
        }
        let mut config = Self::new(cwd, home, "");
        config.session_file = Some(file.into());
        config.model = value["metadata"]["model"].as_str().map(str::to_owned);
        config.thinking = value["metadata"]["thinkingOptionId"]
            .as_str()
            .map(str::to_owned);
        Ok(config)
    }

    pub fn new(
        cwd: impl Into<PathBuf>,
        home: impl Into<PathBuf>,
        prompt: impl Into<String>,
    ) -> Self {
        Self {
            cwd: cwd.into(),
            home: home.into(),
            env: BTreeMap::new(),
            upstream_provider: None,
            model: None,
            thinking: None,
            mode: PiMode::Rpc,
            prompt: prompt.into(),
            session_file: None,
            supervisor: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProviderLimits {
    pub max_frame_bytes: usize,
    pub event_capacity: usize,
    pub request_timeout: Duration,
    /// Maximum silence while a turn is active; stdout activity refreshes this deadline.
    pub turn_idle_timeout: Duration,
    pub shutdown_grace: Duration,
    pub catalog_ttl: Duration,
    pub catalog_error_ttl: Duration,
}

impl Default for ProviderLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 1024 * 1024,
            event_capacity: 128,
            request_timeout: Duration::from_secs(15),
            turn_idle_timeout: Duration::from_secs(300),
            shutdown_grace: Duration::from_millis(150),
            catalog_ttl: Duration::from_secs(300),
            catalog_error_ttl: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeInfo {
    pub provider: String,
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub thinking_option_id: Option<String>,
}

impl Default for RuntimeInfo {
    fn default() -> Self {
        Self {
            provider: "pi".into(),
            session_id: None,
            model: None,
            thinking_option_id: None,
        }
    }
}

impl RuntimeInfo {
    /// Exact daemon snapshot runtimeInfo schema, including nulls for unknown fields.
    pub fn as_protocol(&self) -> Result<paseo_protocol::AgentSnapshotRuntimeInfo, ProviderError> {
        let mut value = serde_json::to_value(self).map_err(|_| ProviderError::InvalidFrame)?;
        value["modeId"] = Value::Null;
        serde_json::from_value(value).map_err(|_| {
            ProviderError::Protocol("runtime inspect did not match Paseo schema".into())
        })
    }

    pub fn from_state(state: &Value) -> Self {
        let model = state.get("model").and_then(|m| {
            let provider = m.get("provider")?.as_str()?;
            let id = m.get("id")?.as_str()?;
            if provider.is_empty() || id.is_empty() {
                return None;
            }
            Some(format!("{provider}/{id}"))
        });
        Self {
            provider: "pi".into(),
            session_id: state
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::to_owned),
            model,
            thinking_option_id: state
                .get("thinkingLevel")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Completed,
    Failed,
    Canceled,
}

/// Only closed sets of labels cross the provider/daemon diagnostic boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PiToolRecovery {
    pub phase: PiToolPhase,
    pub stream_end: PiStreamEnd,
    pub stop_reason: PiStopReason,
}

impl PiToolRecovery {
    pub const CODE: &str = "INCOMPLETE_TOOL_CALL";
    pub const MESSAGE: &str = "Pi tool call incomplete; verify the effect manually before retrying";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PiToolPhase {
    Arguments,
    ToolCallCompletion,
    ExecutionResult,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PiStreamEnd {
    Eof,
    StreamError,
    ProviderError,
    PromptRejected,
    TerminalEvent,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PiStopReason {
    #[default]
    Unknown,
    Error,
    ToolUse,
    Stop,
    Length,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ProviderEvent {
    /// Ordered assistant message identity, consumed by the protocol adapter.
    MessageStart {
        message_id: Option<String>,
    },
    Text {
        content_index: usize,
        text: String,
    },
    Thinking {
        content_index: usize,
        text: String,
    },
    ToolCall {
        call_id: String,
        name: String,
        arguments: Value,
    },
    ToolUpdate {
        call_id: String,
        result: Value,
    },
    ToolResult {
        call_id: String,
        name: String,
        result: Value,
        is_error: bool,
    },
    Error {
        message: String,
    },
    IncompleteToolCall {
        recovery: PiToolRecovery,
    },
    TurnEnd {
        status: TurnStatus,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PiModel {
    pub provider: String,
    pub id: String,
    /// Preserve provider-specific model capabilities for the final schema adapter.
    #[serde(flatten)]
    pub metadata: BTreeMap<String, Value>,
}

impl PiModel {
    pub fn qualified_id(&self) -> String {
        format!("{}/{}", self.provider, self.id)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderCatalog {
    pub models: Vec<PiModel>,
    pub runtime: RuntimeInfo,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionExit {
    pub status: TurnStatus,
    pub exit_code: Option<i32>,
}
