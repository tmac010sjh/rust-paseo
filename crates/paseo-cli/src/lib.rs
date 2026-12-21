//! CLI-owned contracts, independent of the daemon wire schema.
//! See docs/prd/rp-3c-rust-cli.md for the pre-research integration boundary.
pub mod activity;
pub mod args;
pub mod client;
pub mod execute;
pub mod lifecycle;
pub mod model;
pub mod output;
pub mod password;
pub mod structured;
pub mod target;
pub mod timeline;

use serde::Serialize;
use std::fmt;

#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CliError {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
}

impl CliError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for CliError {}

/// Keep file I/O explicit: the parser and help/version paths never read a home.
pub fn read_prompt(args: &args::PromptArgs) -> Result<String, CliError> {
    let text = if let Some(path) = &args.prompt_file {
        std::fs::read_to_string(path).map_err(|_| {
            CliError::new("PROMPT_FILE_READ_ERROR", "Failed to read UTF-8 prompt file")
        })?
    } else {
        args.prompt_argument
            .as_ref()
            .or(args.prompt.as_ref())
            .cloned()
            .unwrap_or_default()
    };
    if text.trim().is_empty() {
        return Err(CliError::new("MISSING_PROMPT", "A prompt is required"));
    }
    Ok(text)
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod lib_tests;
