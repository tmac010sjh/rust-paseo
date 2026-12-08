//! Provider-neutral contracts. These are internal events, not Paseo wire labels.
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum ProviderError {
    #[error("invalid provider configuration: {0}")]
    Config(String),
    #[error("provider I/O failed: {0}")]
    Io(String),
    #[error("invalid Pi JSONL frame")]
    InvalidFrame,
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
        Self::Io(value.to_string())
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
}

impl SessionConfig {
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
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProviderLimits {
    pub max_frame_bytes: usize,
    pub event_capacity: usize,
    pub request_timeout: Duration,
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ProviderEvent {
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
    ToolResult {
        call_id: String,
        name: String,
        result: Value,
        is_error: bool,
    },
    Error {
        message: String,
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
