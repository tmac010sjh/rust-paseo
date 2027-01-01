//! Authenticated directory and text reads from the opt-in v0.21 file protocol.
use super::{DispatchError, Result};
use crate::{
    auth_admission::OWNER_PERMISSIONS,
    discovery_query::trim,
    folder_list::{self, DirectoryListing, EntryKind},
    session_context::SessionContext,
};
use paseo_protocol::{
    DaemonPermission, Nullable,
    file::{
        FileExplorerDirectory, FileExplorerEntry, FileExplorerEntryKind, FileExplorerMode,
        FileExplorerResponsePayload, FileRequest, FileResponse,
    },
};
use serde_json::Value;
use std::path::Path;

pub(super) async fn route(
    home: &Path,
    context: Option<&SessionContext>,
    request: Value,
) -> Result<Value> {
    authorize(context)?;
    let Ok(FileRequest::Explorer(request)) = serde_json::from_value(request) else {
        return Err(DispatchError::invalid("Invalid file explorer request"));
    };
    if request.request_id.is_empty() || request.request_id.len() > 512 {
        return Err(DispatchError::invalid("Invalid file explorer request ID"));
    }
    let cwd = trim(&request.cwd);
    let mut payload = FileExplorerResponsePayload {
        cwd: if cwd.is_empty() {
            request.cwd
        } else {
            cwd.to_owned()
        },
        path: request.path.into_option().unwrap_or_else(|| ".".into()),
        mode: request.mode,
        directory: Nullable::Null,
        file: Nullable::Null,
        error: Nullable::Null,
        request_id: request.request_id,
    };
    if payload.mode == FileExplorerMode::File {
        let max = request
            .max_bytes
            .into_option()
            .map(|v| v.get())
            .unwrap_or(u64::MAX);
        match crate::file_observation::read(home, &payload.cwd, &payload.path, max).await {
            Ok(file) => payload.file = Nullable::Value(file),
            Err(error) => payload.error = Nullable::Value(error.to_owned()),
        }
        return serde_json::to_value(FileResponse::Explorer(payload))
            .map_err(|_| DispatchError::internal("Invalid file response"));
    }
    // The SDK throws payload.error for listing failures, not a generic RPC error.
    match list(home, &payload.cwd, &payload.path).await {
        Ok(listing) => {
            payload.path = listing.path.clone();
            payload.directory = Nullable::Value(listing.into());
        }
        Err(error) => payload.error = Nullable::Value(error.message.into_owned()),
    }
    serde_json::to_value(FileResponse::Explorer(payload))
        .map_err(|_| DispatchError::internal("Invalid file explorer response"))
}

async fn list(home: &Path, cwd: &str, path: &str) -> Result<DirectoryListing> {
    // Both the target and each child are checked by canonical path, even when
    // the configured home is itself an alias. Never fall back to an unchecked scan.
    let state = tokio::fs::canonicalize(home)
        .await
        .map_err(|_| DispatchError::internal("Daemon state lookup failed"))?;
    folder_list::list_directory(cwd, Some(path), |resolved| resolved.starts_with(&state)).await
}

impl From<DirectoryListing> for FileExplorerDirectory {
    fn from(listing: DirectoryListing) -> Self {
        Self {
            path: listing.path,
            entries: listing
                .entries
                .into_iter()
                .map(|entry| FileExplorerEntry {
                    name: entry.name,
                    path: entry.path,
                    kind: match entry.kind {
                        EntryKind::Directory => FileExplorerEntryKind::Directory,
                        EntryKind::File => FileExplorerEntryKind::File,
                    },
                    size: entry.size.into(),
                    modified_at: entry.modified_at,
                })
                .collect(),
        }
    }
}

pub(crate) fn authorize(context: Option<&SessionContext>) -> Result<()> {
    if !context.is_some_and(|session| {
        matches!(
            session.auth_method.get().copied(),
            Some("local_credential" | "password")
        ) && OWNER_PERMISSIONS.contains(&DaemonPermission::WorkspaceRead)
            && !*session.stopping.borrow()
    }) {
        return Err(DispatchError::coded(
            "access_denied",
            "Session is not authorized for file_explorer_request",
        ));
    }
    Ok(())
}
