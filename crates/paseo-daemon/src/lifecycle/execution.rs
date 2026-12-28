//! Explicit-home execution journal. Called under the foreground PID lock only.
use super::{open_regular, pid::ProcessIdentity, private_options};
use paseo_storage::{Storage, StorageError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

const JOURNAL: &str = "daemon-execution.json";
const MAX_BYTES: u64 = 16 * 1024;
pub const INTERRUPTED: &str = "Daemon interrupted before the session completed";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExecutionOwner {
    pub schema_version: u8,
    pub server_id: String,
    pub execution_id: String,
    pub process: ProcessIdentity,
}

impl ExecutionOwner {
    fn validate(&self) -> io::Result<()> {
        if self.schema_version != 1
            || uuid::Uuid::parse_str(&self.execution_id).is_err()
            || self.server_id.is_empty()
            || self.server_id.len() > 4096
            || self.process.pid == 0
            || self.process.pid > i32::MAX as u32
            || self.process.start_ticks.parse::<u64>().is_err()
            || self.process.boot_id.is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid execution journal",
            ));
        }
        Ok(())
    }
}

pub(crate) fn read(home: &Path) -> io::Result<Option<ExecutionOwner>> {
    let mut options = private_options();
    options.read(true);
    let file = match open_regular(&home.join(JOURNAL), &options) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "execution journal too large",
        ));
    }
    let journal: ExecutionOwner = serde_json::from_slice(&bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid execution journal"))?;
    journal.validate()?;
    Ok(Some(journal))
}
fn write(home: &Path, owner: &ExecutionOwner) -> io::Result<()> {
    owner.validate()?;
    let mut staged = tempfile::NamedTempFile::new_in(home)?;
    serde_json::to_writer(&mut staged, owner)?;
    staged.write_all(b"\n")?;
    staged.flush()?;
    staged.as_file().sync_all()?;
    staged
        .persist(home.join(JOURNAL))
        .map_err(|error| error.error)?;
    File::open(home)?.sync_all()
}
fn storage_error(_: io::Error) -> StorageError {
    StorageError::Invalid("execution ownership could not be verified or persisted")
}

/// Recover exactly the prior journal's running records before switching owner.
/// The caller must hold PidLock; normal dispatcher/test readers never invoke this.
pub(crate) async fn begin(storage: &Storage) -> Result<(ExecutionOwner, u64), StorageError> {
    let server_id = storage.home.get_or_create_server_id().await?;
    let home = storage.home.path().to_path_buf();
    let old = tokio::task::spawn_blocking(move || read(&home))
        .await
        .map_err(|_| StorageError::Invalid("execution reader failed"))?
        .map_err(storage_error)?;
    let process = super::pid::process_identity(std::process::id()).map_err(storage_error)?;
    let mut recovered = 0;
    if let Some(old) = old {
        if old.server_id != server_id {
            return Err(StorageError::Invalid(
                "execution journal belongs to another server",
            ));
        }
        if old.process != process {
            match super::pid::process_identity(old.process.pid) {
                Ok(observed) if observed == old.process => {
                    return Err(StorageError::Invalid("prior execution is still alive"));
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(storage_error(error)),
            }
        }
        let home = storage.home.path().to_path_buf();
        let previous = old.clone();
        tokio::task::spawn_blocking(move || super::supervisor::recover(&home, &previous))
            .await
            .map_err(|_| StorageError::Invalid("process recovery worker failed"))?
            .map_err(storage_error)?;
        for record in storage.agents.list_all() {
            if !matches_owner(&record, &old) {
                continue;
            }
            let old = old.clone();
            let changed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let updated = changed.clone();
            storage
                .agents
                .update(&record.id, move |record| {
                    // The storage's per-agent queue serializes this compare/update
                    // with all other mutations; do not patch a newer owner/status.
                    if matches_owner(record, &old) {
                        record.last_status = "error".into();
                        record.updated_at =
                            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                        record.extra.insert("lastError".into(), json!(INTERRUPTED));
                        updated.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    Ok(())
                })
                .await?;
            recovered += u64::from(changed.load(std::sync::atomic::Ordering::Relaxed));
        }
    }
    let owner = ExecutionOwner {
        schema_version: 1,
        server_id,
        execution_id: uuid::Uuid::new_v4().to_string(),
        process,
    };
    let home = storage.home.path().to_path_buf();
    let published = owner.clone();
    tokio::task::spawn_blocking(move || write(&home, &published))
        .await
        .map_err(|_| StorageError::Invalid("execution publisher failed"))?
        .map_err(storage_error)?;
    Ok((owner, recovered))
}
fn matches_owner(record: &paseo_storage::AgentRecord, owner: &ExecutionOwner) -> bool {
    record.last_status == "running"
        && record.archived_at.is_none()
        && record
            .extra
            .get("ownerExecutionId")
            .and_then(|value| value.as_str())
            == Some(&owner.execution_id)
        && record
            .extra
            .get("ownerServerId")
            .and_then(|value| value.as_str())
            == Some(&owner.server_id)
}

#[cfg(test)]
#[path = "execution_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "ownership_boundary_tests.rs"]
mod ownership_boundary_tests;
