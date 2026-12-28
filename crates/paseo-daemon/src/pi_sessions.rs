//! Daemon-owned Pi session files. A switch never resumes the source file.
use std::{
    io::{BufRead, BufReader, Read},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use paseo_storage::AgentRecord;
use serde_json::{Value, json};

use crate::dispatch::{DispatchError, Result};

fn invalid() -> DispatchError {
    DispatchError::internal("Invalid Pi session persistence")
}

pub(crate) fn default_file(home: &Path, id: &str) -> PathBuf {
    home.join("provider-sessions").join(format!("{id}.jsonl"))
}

/// Normalize released Pi handles and our stored handle without accepting paths
/// outside this Agent's private files. This does not read the filesystem.
pub(crate) fn normalize_resume(home: &Path, id: &str, cwd: &str, handle: &Value) -> Result<Value> {
    let identity = handle["native_id"]
        .as_str()
        .or_else(|| handle["sessionId"].as_str())
        .filter(|value| !value.is_empty() && value.len() <= 1024)
        .ok_or_else(invalid)?;
    let file = handle["nativeHandle"].as_str().ok_or_else(invalid)?;
    let handle_cwd = handle["cwd"]
        .as_str()
        .or_else(|| handle["metadata"]["cwd"].as_str());
    if handle["provider"] != "pi" || handle_cwd != Some(cwd) {
        return Err(invalid());
    }
    let path = Path::new(file);
    let dir = home.join("provider-sessions");
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(invalid)?;
    let fresh = name
        .strip_prefix(&format!("{id}-"))
        .and_then(|name| name.strip_suffix(".jsonl"))
        .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok());
    if !path.is_absolute()
        || path.parent() != Some(dir.as_path())
        || path.components().any(|part| {
            matches!(
                part,
                std::path::Component::ParentDir | std::path::Component::CurDir
            )
        })
        || (name != format!("{id}.jsonl") && !fresh)
    {
        return Err(invalid());
    }
    Ok(json!({"provider":"pi","native_id":identity,"nativeHandle":file,"cwd":cwd}))
}

pub(crate) fn session_file(home: &Path, record: &AgentRecord) -> Result<PathBuf> {
    match record.extra.get("providerResume") {
        Some(handle) => Ok(PathBuf::from(
            normalize_resume(home, &record.id, &record.cwd, handle)?["nativeHandle"]
                .as_str()
                .expect("normalized path"),
        )),
        None => Ok(default_file(home, &record.id)),
    }
}

/// Reserve a private file before spawning Pi. Pi initializes an empty explicit
/// file with its real header during startup, so identity survives a pre-turn crash.
pub(crate) async fn prepare_file(path: PathBuf, fresh: bool, resume: bool) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let dir = path.parent().ok_or_else(invalid)?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|_| invalid())?;
        let meta = std::fs::symlink_metadata(dir).map_err(|_| invalid())?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err(invalid());
        }
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|_| invalid())?;
        let mut options = std::fs::OpenOptions::new();
        options
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        if fresh {
            options.create_new(true);
        } else if !resume {
            options.create(true);
        }
        let file = options.open(&path).map_err(|_| invalid())?;
        if !file.metadata().map_err(|_| invalid())?.is_file() {
            return Err(invalid());
        }
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|_| invalid())?;
        Ok(())
    })
    .await
    .map_err(|_| invalid())?
}

/// Recovery must not manufacture a replacement for a missing committed target.
pub(crate) async fn validate_resume_file(handle: &Value) -> Result<()> {
    let path = PathBuf::from(handle["nativeHandle"].as_str().ok_or_else(invalid)?);
    prepare_file(path.clone(), false, true).await?;
    let identity = handle["native_id"].as_str().ok_or_else(invalid)?.to_owned();
    let cwd = handle["cwd"].as_str().ok_or_else(invalid)?.to_owned();
    tokio::task::spawn_blocking(move || {
        let parent = path.parent().ok_or_else(invalid)?.to_owned();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| invalid())?;
        if !file.metadata().map_err(|_| invalid())?.is_file() {
            return Err(invalid());
        }
        let mut header = Vec::new();
        let reader_file = file;
        BufReader::new(&reader_file)
            .take(16 * 1024 + 1)
            .read_until(b'\n', &mut header)
            .map_err(|_| invalid())?;
        if header.len() > 16 * 1024 || header.last() != Some(&b'\n') {
            return Err(invalid());
        }
        let header: Value = serde_json::from_slice(&header).map_err(|_| invalid())?;
        if header["type"] != "session" || header["id"] != identity || header["cwd"] != cwd {
            return Err(invalid());
        }
        // The marker may become durable before any prompt is sent. Preserve
        // Pi's own native identity and the newly allocated directory entry first.
        reader_file.sync_all().map_err(|_| invalid())?;
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|_| invalid())?;
        Ok(())
    })
    .await
    .map_err(|_| invalid())?
}

#[cfg(test)]
#[path = "pi_session_boundary_tests.rs"]
mod pi_session_boundary_tests;
