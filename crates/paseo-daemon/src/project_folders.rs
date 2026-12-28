//! Web Add Project: host path completion and single-directory creation.
use super::{DispatchError, PersistentDirectory, Result, SessionDispatcher, reply, text};
use crate::{
    auth_admission::OWNER_PERMISSIONS,
    discovery_query::{match_class, trim},
    session_context::SessionContext,
};
use paseo_protocol::DaemonPermission;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, VecDeque},
    fs,
    io::ErrorKind,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

static SEARCHES: Semaphore = Semaphore::const_new(4);

pub(super) fn expand_home(path: &str) -> String {
    if (path == "~" || path.starts_with("~/"))
        && let Some(home) = std::env::home_dir()
    {
        return format!("{}{}", home.display(), &path[1..]);
    }
    path.to_owned()
}

pub(super) async fn route(
    dispatcher: &SessionDispatcher,
    session: Option<&SessionContext>,
    request: &Value,
) -> Result<Value> {
    let create = request["type"] == "project.create_directory.request";
    let permission = if create {
        DaemonPermission::WorkspaceManage
    } else {
        DaemonPermission::WorkspaceRead
    };
    if !session.is_some_and(|s| s.project_folders.get() == Some(&true) && !*s.stopping.borrow())
        || !OWNER_PERMISSIONS.contains(&permission)
    {
        return Err(DispatchError::coded(
            "access_denied",
            "Project folders require a protected session",
        ));
    }
    let id = text(request, "requestId")?;
    if id.is_empty() || id.len() > 512 {
        return Err(DispatchError::invalid("Invalid request ID"));
    }
    let state = tokio::fs::canonicalize(dispatcher.storage().home.path())
        .await
        .map_err(|_| DispatchError::internal("Daemon state lookup failed"))?;
    if create {
        let registry = dispatcher.directory.clone();
        let parent = expand_home(trim(text(request, "parentPath")?));
        let name = text(request, "name")?.to_owned();
        // Keep mkdir, registration and any rollback together if the client disconnects.
        let result =
            tokio::spawn(async move { create_project(&registry, &state, &parent, &name).await })
                .await
                .map_err(|_| DispatchError::internal("Project creation stopped"))?;
        let payload = match result {
            Ok((path, project)) => {
                json!({"requestId":id,"directoryPath":path,"project":project,"error":null,"errorCode":null})
            }
            Err(e) => {
                json!({"requestId":id,"directoryPath":null,"project":null,"error":e.message,"errorCode":e.code})
            }
        };
        return Ok(reply("project.create_directory.response", payload));
    }
    let request = request.clone();
    let permit = SEARCHES
        .acquire()
        .await
        .map_err(|_| DispatchError::internal("Search stopped"))?;
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        search(&state, &request)
    })
    .await
    .map_err(|_| DispatchError::internal("Directory search stopped"))?;
    let (entries, error) = match result {
        Ok(found) => (found, None),
        Err(msg) => (vec![], Some(msg)),
    };
    let directories: Vec<_> = entries
        .iter()
        .filter(|e| e["kind"] == "directory")
        .map(|e| &e["path"])
        .collect();
    Ok(reply(
        "directory_suggestions_response",
        json!({"requestId":id,"entries":entries,"directories":directories,"error":error}),
    ))
}

fn search(state: &Path, request: &Value) -> std::result::Result<Vec<Value>, &'static str> {
    let query = trim(request["query"].as_str().unwrap_or_default());
    let cwd = request["cwd"].as_str().map(trim).filter(|p| !p.is_empty());
    let dirs = request["includeDirectories"].as_bool().unwrap_or(true);
    let files = request["includeFiles"].as_bool().unwrap_or(false);
    let limit = request["limit"].as_i64().unwrap_or(30).clamp(1, 100) as usize;
    if (!dirs && !files) || (cwd.is_none() && query.is_empty()) {
        return Ok(vec![]);
    }
    if query.len() > 4096 || query.contains('\0') {
        return Err("Invalid search path");
    }
    let root =
        fs::canonicalize(expand_home(cwd.unwrap_or("~"))).map_err(|_| "Directory not found")?;
    let expanded = expand_home(query);
    let path = root.join(&expanded);
    let browse = query.is_empty() || query == "~" || query.ends_with('/');
    let scoped = browse || Path::new(&expanded).is_absolute() || query.contains('/');
    let (base, filter) = if browse {
        (path.as_path(), "")
    } else if scoped {
        (
            path.parent().ok_or("Invalid path")?,
            path.file_name()
                .and_then(|v| v.to_str())
                .ok_or("Invalid path")?,
        )
    } else {
        (root.as_path(), query)
    };
    let Ok(base) = fs::canonicalize(base) else {
        return Ok(vec![]);
    };
    if base.starts_with(state) || (cwd.is_some() && !base.starts_with(&root)) {
        return Err("Directory not accessible");
    }
    let mut queue = VecDeque::from([(base, 0usize)]);
    let mut best = BTreeSet::new();
    let mut budget = 24000usize;
    let until = Instant::now() + Duration::from_millis(600);
    let needle = filter.to_lowercase();
    let suffix = request["matchMode"] == "suffix";
    'walk: while let Some((dir, depth)) = queue.pop_front() {
        if Instant::now() >= until {
            break;
        }
        if !fs::canonicalize(&dir).is_ok_and(|real| real == dir && !real.starts_with(state)) {
            continue;
        }
        let Ok(children) = fs::read_dir(&dir) else {
            continue;
        };
        for item in children.flatten() {
            if budget == 0 || Instant::now() >= until {
                break 'walk;
            }
            budget -= 1;
            let Ok(name) = item.file_name().into_string() else {
                continue;
            };
            if name.starts_with('.') && !filter.starts_with('.') {
                continue;
            }
            let Ok(kind) = item.file_type() else { continue };
            let child = item.path();
            if child.starts_with(state) || kind.is_symlink() {
                continue;
            }
            if kind.is_dir()
                && !scoped
                && !name.starts_with('.')
                && depth < 11
                && !matches!(
                    name.as_str(),
                    "node_modules"
                        | "target"
                        | "dist"
                        | "build"
                        | "vendor"
                        | "__pycache__"
                        | "venv"
                        | "out"
                        | "coverage"
                )
            {
                queue.push_back((child.clone(), depth + 1));
            }
            if !(kind.is_dir() && dirs || kind.is_file() && files) {
                continue;
            }
            let display = if cwd.is_some() {
                child
                    .strip_prefix(&root)
                    .map_err(|_| "Directory not accessible")?
            } else {
                &child
            };
            let Some(display) = display.to_str().filter(|s| s.len() <= 4096) else {
                continue;
            };
            let lower = name.to_lowercase();
            let rank = if needle.is_empty() || lower == needle {
                0
            } else if suffix {
                continue;
            } else if lower.starts_with(&needle) {
                1
            } else if lower.contains(&needle) {
                2
            } else if match_class(&needle, &[&name]).is_some() {
                3
            } else {
                continue;
            };
            best.insert((rank, depth, lower, display.to_owned(), kind.is_dir()));
            if best.len() > limit {
                best.pop_last();
            }
        }
    }
    Ok(best
        .into_iter()
        .map(|(_, _, _, path, is_dir)| {
            let kind = if is_dir { "directory" } else { "file" };
            json!({"path":path,"kind":kind})
        })
        .collect())
}

fn filesystem_error(e: std::io::Error) -> DispatchError {
    match e.kind() {
        ErrorKind::AlreadyExists => {
            DispatchError::coded("directory_exists", "Directory already exists")
        }
        ErrorKind::NotFound | ErrorKind::NotADirectory => {
            DispatchError::coded("parent_directory_not_found", "Parent directory not found")
        }
        ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => {
            DispatchError::coded("permission_denied", "Permission denied")
        }
        _ => DispatchError::coded("filesystem_error", "Unable to create directory"),
    }
}

async fn create_project(
    registry: &PersistentDirectory,
    state: &Path,
    parent: &str,
    name: &str,
) -> Result<(PathBuf, Value)> {
    if name.is_empty()
        || name != trim(name)
        || matches!(name, "." | "..")
        || name.contains(['/', '\\', '\0'])
        || (name.as_bytes().get(1) == Some(&b':') && name.as_bytes()[0].is_ascii_alphabetic())
    {
        return Err(DispatchError::coded(
            "invalid_name",
            "Enter a single folder name",
        ));
    }
    if !Path::new(parent).is_absolute() {
        return Err(DispatchError::coded(
            "parent_directory_not_found",
            "Select an existing parent directory",
        ));
    }
    let parent = tokio::fs::canonicalize(parent)
        .await
        .map_err(filesystem_error)?;
    if parent.starts_with(state) {
        return Err(DispatchError::coded(
            "permission_denied",
            "Directory not accessible",
        ));
    }
    let path = parent.join(name);
    let cwd = path
        .to_str()
        .ok_or_else(|| DispatchError::coded("filesystem_error", "Invalid directory path"))?;
    tokio::fs::create_dir(&path)
        .await
        .map_err(filesystem_error)?;
    let created = tokio::fs::symlink_metadata(&path)
        .await
        .map_err(filesystem_error)?;
    if !created.is_dir()
        || tokio::fs::canonicalize(&path)
            .await
            .map_err(filesystem_error)?
            != path
    {
        return Err(DispatchError::coded(
            "filesystem_error",
            "Directory changed during creation",
        ));
    }
    match registry.add_project(cwd).await {
        Ok(project) => Ok((path, PersistentDirectory::project_descriptor(&project))),
        Err(_) => {
            if tokio::fs::symlink_metadata(&path)
                .await
                .is_ok_and(|current| {
                    current.dev() == created.dev() && current.ino() == created.ino()
                })
            {
                let _ = tokio::fs::remove_dir(&path).await;
            }
            Err(DispatchError::coded(
                "registration_failed",
                "Failed to register project",
            ))
        }
    }
}

#[cfg(test)]
#[path = "project_folder_tests.rs"]
mod project_folder_tests;
