//! Explicit-home, Node Paseo v0.18.2 compatible storage.
//!
//! Open one [`Storage`] per daemon home and share its cheap clones. All disk work
//! runs on Tokio's blocking pool. Reads use sharded memory indexes after open;
//! external edits become visible on reopen. No API defaults to `~/.paseo`.

// Only the unit-test executable has fault points. In a regular build these
// expand to the original operations, with no path checks or runtime switches.
#[cfg(test)]
mod io_recovery;
#[cfg(test)]
mod isolated_cleanup;

macro_rules! storage_io {
    ($site:expr, $operation:expr) => {{
        #[cfg(test)]
        {
            $crate::io_recovery::operation($site, || $operation)
        }
        #[cfg(not(test))]
        {
            $operation
        }
    }};
}

macro_rules! storage_publish {
    ($site:expr, $temp:expr, $path:expr) => {{
        #[cfg(test)]
        {
            $crate::io_recovery::publish($site, $temp, $path)
        }
        #[cfg(not(test))]
        {
            $temp.persist_noclobber($path)
        }
    }};
}

macro_rules! storage_write {
    ($site:expr, $writer:expr, $bytes:expr) => {{
        #[cfg(test)]
        {
            $crate::io_recovery::writer($site, &mut $writer).write_all($bytes)
        }
        #[cfg(not(test))]
        {
            $writer.write_all($bytes)
        }
    }};
}

mod agents;
mod atomic;
mod creations;
mod home;
mod index;
mod project_name;
mod registry;
mod timeline;
mod timeline_archive;
mod timeline_children;
mod timeline_claude_rewind;
pub mod timeline_content;
mod timeline_control;
mod timeline_identities;
mod timeline_index;
mod timeline_payload;
mod timeline_prompts;
pub mod timeline_reduce;
mod timeline_retirement;
mod timeline_rewind;
mod timeline_writer;
pub mod workspace_labels;

pub use agents::{AgentRecord, AgentStorage, LoadIssue};
pub use atomic::{write_file_atomic, write_json_atomic};
pub use creations::{
    CleanupHandle, CleanupReport, CreationLease, CreationRecord, CreationStore, TtlPolicy,
    creation_identity, request_fingerprint, resource_identity,
};
pub use home::{DaemonKeyPair, HomeStorage};
pub use registry::{
    BranchPatch, BranchPatchFence, BranchPatchResult, JsonRegistry, RegistryChange, RegistryCommit,
};
pub use timeline::{TailPage, TimelineEntry, TimelineRow, TimelineStore};
pub use timeline_archive::{
    ArchiveCleanupReport, ArchiveTtlPolicy, TimelineArchiveBlocks, TimelineArchiveChain,
    TimelineArchiveReport,
};
pub use timeline_children::{TimelineChildren, TimelineChildrenRef};
pub use timeline_control::{
    ProviderSwitchInput, ProviderSwitchIntent, ProviderSwitchPhase, TimelineControl,
    TimelineRewindIntent,
};
pub use timeline_index::TimelineIndexStats;

pub use timeline_claude_rewind::{
    TimelineClaudeRewindInput, TimelineClaudeRewindRedo, TimelineClaudeSession,
};
pub use timeline_identities::TimelinePromptIdentityRef;
pub use timeline_retirement::{TimelineRetirement, TimelineSnapshot};
pub use timeline_writer::{TIMELINE_BATCH_ROWS, TimelineWriter};
pub use workspace_labels::{
    WorkspaceLabelAssignment, WorkspaceLabelColor, WorkspaceLabelDefinition, WorkspaceLabelEdit,
    WorkspaceLabelError, WorkspaceLabelStore,
};

pub use timeline_rewind::{TimelineRewindCut, TimelineRewindVerdict};

use std::{io, path::Path};

pub const PROJECTED_TIMELINE_PAGE_BYTES: usize = 2 * 1024 * 1024;
pub const STORAGE_MODULE: &str = "paseo-storage";
pub type Result<T> = std::result::Result<T, StorageError>;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("storage IO: {0}")]
    Io(#[from] io::Error),
    #[error("invalid storage JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid storage value: {0}")]
    Invalid(&'static str),
    #[error("another timeline provider switch is pending")]
    TimelineSwitchPending,
    #[error("another timeline rewind is pending")]
    TimelineRewindPending,
    #[error("timeline rewind target not found")]
    TimelineRewindTarget,
    #[error("timeline rewind target belongs to a previous provider segment")]
    TimelineRewindSegmentBoundary,
    #[error("provider rewind boundary does not match the conversation")]
    TimelineRewindBoundary,
    #[error("creation request key conflict")]
    RequestConflict,
    #[error("creation resource ID conflict")]
    ResourceConflict,
    #[error("storage worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
}

pub(crate) async fn blocking<T, F>(f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f).await?
}

pub(crate) fn component(value: &str) -> Result<()> {
    if value.is_empty() || value == "." || value == ".." || value.contains(['/', '\\', '\0']) {
        return Err(StorageError::Invalid("unsafe path component"));
    }
    Ok(())
}

pub(crate) fn no_reserved_fields(
    extra: &std::collections::BTreeMap<String, serde_json::Value>,
    reserved: &[&str],
) -> Result<()> {
    if reserved.iter().any(|key| extra.contains_key(*key)) {
        return Err(StorageError::Invalid(
            "extension fields cannot override stored fields",
        ));
    }
    Ok(())
}

pub(crate) fn read_optional(path: &Path) -> Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn remove_optional(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Complete storage facade. Construction performs the only Agent directory scan.
#[derive(Clone)]
pub struct Storage {
    pub home: HomeStorage,
    pub agents: AgentStorage,
    pub projects: JsonRegistry,
    pub workspaces: JsonRegistry,
    pub timelines: TimelineStore,
    pub creations: CreationStore,
}

impl Storage {
    pub async fn open(home: impl AsRef<Path>) -> Result<Self> {
        let path = home.as_ref().to_path_buf();
        let (agents, projects, workspaces) = tokio::try_join!(
            AgentStorage::open(path.join("agents")),
            JsonRegistry::open(path.join("projects/projects.json"), "projectId"),
            JsonRegistry::open(path.join("projects/workspaces.json"), "workspaceId"),
        )?;
        Ok(Self {
            home: HomeStorage::new(&path),
            agents,
            projects,
            workspaces,
            timelines: TimelineStore::new(path.join("timelines")),
            creations: CreationStore::new(path.join("creations")),
        })
    }
}

#[cfg(test)]
mod recovery_matrix;
