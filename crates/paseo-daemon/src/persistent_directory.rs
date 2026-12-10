//! Node-compatible persisted directory records and wire projections.
//! Only the affected project's queue spans disk I/O; index guards never do.
use paseo_git::{GitError, GitService};
use paseo_storage::Storage;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

use crate::{
    dispatch::{DispatchError, Result, now, text},
    resource_locks::ResourceLocks,
};

pub(crate) struct PersistentDirectory {
    pub storage: Storage,
    pub(crate) git: GitService,
    locks: ResourceLocks,
}

impl PersistentDirectory {
    pub fn new(storage: Storage, git: GitService) -> Self {
        Self {
            storage,
            git,
            locks: ResourceLocks::default(),
        }
    }

    pub async fn canonical_directory(path: &str) -> Result<PathBuf> {
        let path = tokio::fs::canonicalize(path)
            .await
            .map_err(|_| DispatchError::not_found("Directory not found"))?;
        if !tokio::fs::metadata(&path)
            .await
            .map_err(|_| DispatchError::not_found("Directory not found"))?
            .is_dir()
        {
            return Err(DispatchError::not_found("Directory not found"));
        }
        Ok(path)
    }

    // Normalizes all aliases before selecting a project mutation queue.
    async fn placement(
        &self,
        cwd: &Path,
    ) -> Result<(String, bool, Option<String>, Option<String>)> {
        match self.git.probe(cwd).await {
            Ok(repo) => {
                let root = if repo.is_linked_worktree {
                    repo.common_dir.parent().unwrap_or(&repo.root)
                } else {
                    &repo.root
                };
                let branch = self
                    .git
                    .status(cwd)
                    .await
                    .map_err(|_| DispatchError::internal("Git status failed"))?
                    .branch
                    .clone();
                Ok((
                    root.to_string_lossy().into_owned(),
                    true,
                    branch,
                    repo.is_linked_worktree
                        .then(|| root.to_string_lossy().into_owned()),
                ))
            }
            Err(GitError::NotWorkingTree(_)) => {
                Ok((cwd.to_string_lossy().into_owned(), false, None, None))
            }
            Err(_) => Err(DispatchError::internal("Git repository lookup failed")),
        }
    }

    pub async fn add_project(&self, cwd: &str) -> Result<Value> {
        let cwd = Self::canonical_directory(cwd).await?;
        let (root, is_git, _, _) = self.placement(&cwd).await?;
        let _guard = self.locks.lock(root.clone()).await;
        self.ensure_project(&root, is_git).await
    }

    async fn ensure_project(&self, root: &str, is_git: bool) -> Result<Value> {
        if let Some(project) = self
            .storage
            .projects
            .list_active()
            .into_iter()
            .find(|p| p["rootPath"] == root)
        {
            return Ok((*project).clone());
        }
        let timestamp = now();
        let project = json!({
            "projectId": format!("prj_{}", Uuid::new_v4().simple()),
            "rootPath": root, "kind": if is_git { "git" } else { "non_git" },
            "displayName": display_name(root), "projectKey": root,
            "customName": null, "customIconRevision": null,
            "createdAt": timestamp, "updatedAt": timestamp, "archivedAt": null,
        });
        self.storage.projects.upsert(project.clone()).await?;
        Ok(project)
    }

    pub fn project(&self, id: &str) -> Result<Arc<Value>> {
        self.storage
            .projects
            .get(id)
            .filter(|p| p["archivedAt"].is_null())
            .ok_or_else(|| DispatchError::not_found("Project not found"))
    }

    pub async fn lock_project(&self, id: &str) -> Result<(OwnedMutexGuard<()>, Arc<Value>)> {
        let project = self.project(id)?;
        let guard = self
            .locks
            .lock(text(&project, "rootPath")?.to_owned())
            .await;
        // A delete may have completed while waiting for the queue.
        let current = self.project(id)?;
        Ok((guard, current))
    }

    pub async fn lock_workspace(&self, id: &str) -> Result<(OwnedMutexGuard<()>, Arc<Value>)> {
        let ws = self
            .storage
            .workspaces
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
        let (guard, _) = self.lock_project(text(&ws, "projectId")?).await?;
        let ws = self
            .storage
            .workspaces
            .get(id)
            .filter(|ws| ws["archivedAt"].is_null())
            .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
        Ok((guard, ws))
    }

    pub async fn create_workspace(&self, request: &Value) -> Result<Value> {
        if request.get("agent").is_some() {
            return Err(DispatchError::unsupported(
                "Workspace initial Agent is not integrated yet",
            ));
        }
        if request["source"]["kind"] != "directory" {
            return Err(DispatchError::unsupported(
                "Worktree provisioning is not integrated yet",
            ));
        }
        let cwd = Self::canonical_directory(text(&request["source"], "path")?).await?;
        let (root, is_git, branch, main_repo) = self.placement(&cwd).await?;
        let _guard = self.locks.lock(root.clone()).await;
        let project = if let Some(id) = request["source"]["projectId"].as_str() {
            let project = self.project(id)?;
            if project["rootPath"] != root {
                return Err(DispatchError::invalid(
                    "Directory belongs to a different project",
                ));
            }
            (*project).clone()
        } else {
            self.ensure_project(&root, is_git).await?
        };
        let cwd = cwd.to_string_lossy().into_owned();
        // Directory creation reuses the existing active placement, as Node does.
        if let Some(existing) = self
            .storage
            .workspaces
            .list_active()
            .into_iter()
            .find(|ws| ws["cwd"] == cwd)
        {
            if request["workspaceId"]
                .as_str()
                .is_some_and(|id| existing["workspaceId"] != id)
            {
                return Err(DispatchError::conflict(
                    "Directory already has a different workspace",
                ));
            }
            return self.workspace_descriptor(&existing);
        }
        let id = request["workspaceId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("wks_{}", Uuid::new_v4().simple()));
        // A caller supplied workspace ID may be used concurrently in another project.
        let _id_guard = self.locks.lock(format!("workspace-id:{id}")).await;
        if self.storage.workspaces.get(&id).is_some() {
            return Err(DispatchError::conflict("Workspace ID already exists"));
        }
        let timestamp = now();
        let ws = json!({
            "workspaceId": id, "projectId": project["projectId"], "cwd": cwd,
            "kind": if main_repo.is_some() { "worktree" } else if is_git { "local_checkout" } else { "directory" },
            "displayName": branch.as_deref().unwrap_or_else(|| display_name(&cwd)),
            "title": request.get("title").cloned().unwrap_or(Value::Null),
            "branch": branch, "worktreeRoot": if is_git { json!(cwd) } else { Value::Null },
            "baseBranch": null, "isPaseoOwnedWorktree": false, "mainRepoRoot": main_repo,
            "createdAt": timestamp, "updatedAt": timestamp, "archivedAt": null, "pinnedAt": null,
            "labels": [], "metadata": request.get("metadata").cloned().unwrap_or(json!({})),
            "internal": request.get("internal").cloned().unwrap_or(json!(false)),
            "background": request.get("background").cloned().unwrap_or(json!(false)),
        });
        self.storage.workspaces.upsert(ws.clone()).await?;
        self.workspace_descriptor(&ws)
    }

    // Called under the project queue after live Agent cancellation/archival.
    pub async fn archive_workspace_record(&self, id: &str, timestamp: &str) -> Result<()> {
        let timestamp = timestamp.to_owned();
        self.storage
            .workspaces
            .update(id, move |ws| {
                ws["archivedAt"] = json!(timestamp);
                ws["updatedAt"] = json!(timestamp);
                Ok(())
            })
            .await?
            .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
        Ok(())
    }

    pub fn project_descriptor(project: &Value) -> Value {
        json!({
            "projectId": project["projectId"], "projectKey": project["projectKey"].as_str().unwrap_or_else(|| project["rootPath"].as_str().unwrap_or("")),
            "projectDisplayName": project["displayName"], "projectCustomName": project["customName"],
            "projectCustomIconRevision": project["customIconRevision"],
            "projectRootPath": project["rootPath"], "projectKind": project["kind"],
        })
    }

    pub fn workspace_descriptor(&self, ws: &Value) -> Result<Value> {
        let project = self.project(text(ws, "projectId")?)?;
        let mut descriptor = Self::project_descriptor(&project);
        descriptor["id"] = ws["workspaceId"].clone();
        descriptor["workspaceDirectory"] = ws["cwd"].clone();
        descriptor["workspaceKind"] = ws["kind"].clone();
        descriptor["name"] = ws["title"]
            .as_str()
            .map(|title| json!(title))
            .unwrap_or_else(|| ws["displayName"].clone());
        for key in [
            "title",
            "pinnedAt",
            "labels",
            "metadata",
            "internal",
            "background",
            "createdAt",
        ] {
            if let Some(value) = ws.get(key) {
                descriptor[key] = value.clone();
            }
        }
        descriptor["archivingAt"] = Value::Null;
        descriptor["status"] = json!("done");
        descriptor["statusEnteredAt"] = Value::Null;
        descriptor["activityAt"] = ws["updatedAt"].clone();
        descriptor["scripts"] = json!([]);
        Ok(descriptor)
    }

    pub fn placement_for_agent(&self, agent: &paseo_storage::AgentRecord) -> Value {
        let cwd = &agent.cwd;
        let workspace = agent
            .workspace_id
            .as_deref()
            .and_then(|id| self.storage.workspaces.get(id));
        let project = workspace
            .as_ref()
            .and_then(|ws| ws["projectId"].as_str())
            .and_then(|id| self.storage.projects.get(id));
        let is_git = workspace
            .as_ref()
            .is_some_and(|ws| ws["kind"] != "directory");
        json!({
            "projectKey": project.as_ref().and_then(|p| p["projectKey"].as_str().or(p["rootPath"].as_str())).unwrap_or(cwd),
            "projectName": project.as_ref().and_then(|p| p["displayName"].as_str()).unwrap_or_else(|| display_name(cwd)),
            "workspaceName": workspace.as_ref().map(|ws| ws["displayName"].clone()).unwrap_or(Value::Null),
            "checkout": { "cwd": cwd, "isGit": is_git,
                "currentBranch": workspace.as_ref().map(|ws| ws["branch"].clone()).unwrap_or(Value::Null),
                "remoteUrl": null,
                "worktreeRoot": if is_git { json!(cwd) } else { Value::Null },
                "isPaseoOwnedWorktree": false,
                "mainRepoRoot": workspace.as_ref().map(|ws| ws["mainRepoRoot"].clone()).unwrap_or(Value::Null),
            }
        })
    }
}

fn display_name(path: &str) -> &str {
    Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(path)
}
