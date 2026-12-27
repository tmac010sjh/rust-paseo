//! Bounded, read-only Pi ancestry evidence for pending history recovery.
use std::{
    collections::{HashMap, HashSet},
    io::{BufRead, BufReader, Read},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
};

use serde_json::Value;

use crate::{ProviderError, contract::NativePromptHistory};

const FILE_BYTES: u64 = 16 * 1024 * 1024;
const LINE_BYTES: u64 = 1024 * 1024;
const ENTRIES: usize = 8192;

fn invalid() -> ProviderError {
    ProviderError::Protocol("Pi history is not complete recovery evidence".into())
}

/// Read complete, current-format Pi recovery evidence without starting Pi.
/// Older formats must be rejected before SessionManager can migrate the source.
pub async fn read(
    path: PathBuf,
    session_id: String,
    cwd: PathBuf,
) -> Result<NativePromptHistory, ProviderError> {
    tokio::task::spawn_blocking(move || read_file(path, &session_id, &cwd))
        .await
        .map_err(|_| invalid())?
}

struct Entry {
    id: String,
    parent: Option<String>,
    user: bool,
}

fn id(value: &Value) -> Result<&str, ProviderError> {
    value
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 1024)
        .ok_or_else(invalid)
}

fn valid_content(content: &Value) -> bool {
    content.is_string()
        || content.as_array().is_some_and(|parts| {
            parts.iter().all(|part| match part["type"].as_str() {
                Some("text") => part["text"].is_string(),
                Some("image") => part["data"].is_string() && part["mimeType"].is_string(),
                _ => false,
            })
        })
}

fn user_message(row: &Value) -> Result<bool, ProviderError> {
    if row["type"] != "message" {
        return Ok(false);
    }
    let message = &row["message"];
    let valid = match message["role"].as_str() {
        Some("user" | "custom") => valid_content(&message["content"]),
        Some("assistant") => message["content"].as_array().is_some_and(|parts| {
            parts.iter().all(|part| match part["type"].as_str() {
                Some("text") => part["text"].is_string(),
                Some("thinking") => part["thinking"].is_string(),
                Some("toolCall") => {
                    part["id"].is_string()
                        && part["name"].is_string()
                        && part.get("arguments").is_some()
                }
                _ => false,
            })
        }),
        Some("system") => message["content"].is_null() || valid_content(&message["content"]),
        Some("branchSummary" | "compactionSummary") => message["summary"].is_string(),
        Some("toolResult") => {
            message["toolCallId"].is_string()
                && message["toolName"].is_string()
                && message.get("content").is_some()
        }
        Some("bashExecution") => message["command"].is_string() && message["timestamp"].is_number(),
        _ => false,
    };
    if !valid {
        return Err(invalid());
    }
    Ok(message["role"] == "user")
}

fn read_file(
    path: PathBuf,
    session_id: &str,
    cwd: &std::path::Path,
) -> Result<NativePromptHistory, ProviderError> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| invalid())?;
    let meta = file.metadata().map_err(|_| invalid())?;
    if !meta.is_file() || meta.len() > FILE_BYTES {
        return Err(invalid());
    }
    let mut reader = BufReader::new(file.take(FILE_BYTES + 1));
    let mut line = Vec::new();
    let mut total = 0;
    let mut header = false;
    let mut entries = Vec::<Entry>::new();
    let mut by_id = HashMap::new();
    let mut idless_title = false;
    let mut rows = 0;
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(LINE_BYTES + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| invalid())?;
        if n == 0 {
            break;
        }
        total += n;
        if n as u64 > LINE_BYTES || total as u64 > FILE_BYTES {
            return Err(invalid());
        }
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let row: Value = serde_json::from_slice(&line).map_err(|_| invalid())?;
        if !header {
            if row["type"] != "session"
                || row["id"] != session_id
                || row["cwd"].as_str() != cwd.to_str()
                || row["version"].as_u64() != Some(3)
            {
                return Err(invalid());
            }
            header = true;
            continue;
        }
        rows += 1;
        if rows > ENTRIES || !row["type"].is_string() || row["type"] == "session" {
            return Err(invalid());
        }
        let title = row["type"] == "session_info"
            && row.get("id").is_none_or(|id| id.is_null() || id == "");
        if title {
            idless_title = true;
            continue;
        }
        let entry_id = id(&row["id"])?;
        let parent = match row.get("parentId") {
            Some(Value::Null) => None,
            Some(value) => Some(id(value)?.to_owned()),
            None if row["type"] == "model_change" || idless_title => None,
            _ => return Err(invalid()),
        };
        idless_title = false;
        if by_id.insert(entry_id.to_owned(), entries.len()).is_some() {
            return Err(invalid());
        }
        entries.push(Entry {
            id: entry_id.to_owned(),
            parent,
            user: user_message(&row)?,
        });
    }
    if !header {
        return Err(invalid());
    }
    let mut prompts = Vec::new();
    let mut seen = HashSet::new();
    let mut current = entries.last();
    while let Some(entry) = current {
        if !seen.insert(&entry.id) {
            return Err(invalid());
        }
        if entry.user {
            prompts.push(entry.id.clone());
        }
        current = match &entry.parent {
            Some(parent) => Some(&entries[*by_id.get(parent).ok_or_else(invalid)?]),
            None => None,
        };
    }
    prompts.reverse();
    Ok(NativePromptHistory {
        prompts: Vec::new(),
        replay_prompt_ids: prompts,
    })
}

#[cfg(test)]
#[path = "pi_history_tests.rs"]
mod boundary_tests;
