//! Node-compatible persisted directory records and wire projections.
//! Only the affected project's queue spans disk I/O; index guards never do.
use paseo_git::{GitError, GitService, WorktreeCheckout};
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
        match request["source"]["kind"].as_str() {
            Some("directory") => self.create_directory_workspace(request).await,
            Some("worktree") => self.create_worktree_workspace(request).await,
            _ => Err(DispatchError::invalid("Unsupported workspace source kind")),
        }
    }

    pub async fn ensure_workspace_for_cwd(
        &self,
        cwd: &Path,
        requested_workspace_id: Option<&str>,
    ) -> Result<Value> {
        if let Some(ws_id) = requested_workspace_id {
            let (_guard, ws) = self.lock_workspace(ws_id).await?;
            let cwd_str = cwd.to_string_lossy();
            if ws["cwd"].as_str() != Some(cwd_str.as_ref()) {
                return Err(DispatchError::invalid(
                    "Import directory does not match workspace",
                ));
            }
            return self.workspace_descriptor(&ws);
        }
        let req = json!({
            "source": {
                "kind": "directory",
                "path": cwd.to_string_lossy(),
            }
        });
        self.create_directory_workspace(&req).await
    }

    async fn create_directory_workspace(&self, request: &Value) -> Result<Value> {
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

    pub async fn create_worktree_workspace(&self, request: &Value) -> Result<Value> {
        let source = &request["source"];
        let action = source["action"].as_str().unwrap_or("branch-off");
        if action == "checkout_pr"
            || source.get("githubPrNumber").is_some_and(|v| !v.is_null())
            || source.get("checkoutSource").is_some_and(|v| !v.is_null())
        {
            return Err(DispatchError::unsupported(
                "PR worktree checkout is not integrated yet",
            ));
        }
        let repo_input = if let Some(cwd) = source["cwd"].as_str().filter(|s| !s.is_empty()) {
            Self::canonical_directory(cwd).await?
        } else if let Some(pid) = source["projectId"].as_str().filter(|s| !s.is_empty()) {
            let project = self.project(pid)?;
            Self::canonical_directory(text(&project, "rootPath")?).await?
        } else {
            return Err(DispatchError::invalid(
                "Worktree creation requires source.cwd or source.projectId",
            ));
        };
        let repo = self.git.probe(&repo_input).await.map_err(|err| match err {
            GitError::NotWorkingTree(_) => {
                DispatchError::invalid("Worktree creation requires a git repository")
            }
            _ => DispatchError::internal("Git repository lookup failed"),
        })?;
        let main_root = if repo.is_linked_worktree {
            repo.common_dir.parent().unwrap_or(&repo.root).to_path_buf()
        } else {
            repo.root.clone()
        };
        let root_str = main_root.to_string_lossy().into_owned();
        let _guard = self.locks.lock(root_str.clone()).await;
        let project = if let Some(pid) = source["projectId"].as_str().filter(|s| !s.is_empty()) {
            let project = self.project(pid)?;
            if project["rootPath"] != root_str {
                return Err(DispatchError::invalid(
                    "Directory belongs to a different project",
                ));
            }
            (*project).clone()
        } else {
            self.ensure_project(&root_str, true).await?
        };

        let explicit_slug = source["worktreeSlug"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(validate_worktree_slug)
            .transpose()?;
        let slug = explicit_slug.unwrap_or_else(|| {
            let candidate = source["branchName"]
                .as_str()
                .or_else(|| source["refName"].as_str())
                .map(sanitize_slug)
                .filter(|s| !s.is_empty());
            match candidate {
                Some(base) => format!("{base}-{}", &Uuid::new_v4().simple().to_string()[..6]),
                None => format!("wt-{}", &Uuid::new_v4().simple().to_string()[..8]),
            }
        });
        let base_branch = source["baseBranch"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let checkout = match action {
            "branch-off" | "branch_off" => {
                let branch_name = source["branchName"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("paseo/{slug}"));
                let start_point = base_branch.clone().or_else(|| {
                    source["refName"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                });
                WorktreeCheckout::NewBranch {
                    name: branch_name,
                    start_point,
                }
            }
            "checkout" | "checkout_branch" => {
                let name = source["refName"]
                    .as_str()
                    .or_else(|| source["branchName"].as_str())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        DispatchError::invalid("checkout requires refName or branchName")
                    })?
                    .to_owned();
                WorktreeCheckout::ExistingBranch { name }
            }
            _ => return Err(DispatchError::invalid("Unsupported worktree action")),
        };

        let id = request["workspaceId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("wks_{}", Uuid::new_v4().simple()));
        let _id_guard = self.locks.lock(format!("workspace-id:{id}")).await;
        if self.storage.workspaces.get(&id).is_some() {
            return Err(DispatchError::conflict("Workspace ID already exists"));
        }

        let project_id = text(&project, "projectId")?.to_owned();
        let parent_dir = self.storage.home.path().join("worktrees").join(&project_id);
        tokio::fs::create_dir_all(&parent_dir)
            .await
            .map_err(|_| DispatchError::internal("Worktree directory creation failed"))?;
        let destination = parent_dir.join(&slug);
        let created = self
            .git
            .create_worktree(&repo_input, &destination, checkout)
            .await
            .map_err(|err| match err {
                GitError::CommandFailed { stderr, .. }
                    if stderr.contains("already exists")
                        || stderr.contains("already used by worktree")
                        || stderr.contains("already checked out") =>
                {
                    DispatchError::conflict("Worktree path or branch already exists")
                }
                GitError::InvalidInput(_) => {
                    DispatchError::invalid("Invalid worktree or branch specification")
                }
                GitError::NotWorkingTree(_) => {
                    DispatchError::invalid("Worktree creation requires a git repository")
                }
                _ => DispatchError::internal("Git worktree creation failed"),
            })?;

        let wt_cwd = created.path.to_string_lossy().into_owned();
        let branch = created
            .branch
            .as_deref()
            .map(|b| b.strip_prefix("refs/heads/").unwrap_or(b).to_owned());
        let timestamp = now();
        let ws = json!({
            "workspaceId": id, "projectId": project_id, "cwd": wt_cwd,
            "kind": "worktree",
            "displayName": branch.as_deref().unwrap_or(&slug),
            "title": request.get("title").cloned().unwrap_or(Value::Null),
            "branch": branch, "worktreeRoot": wt_cwd,
            "baseBranch": base_branch, "isPaseoOwnedWorktree": true, "mainRepoRoot": root_str,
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
                "isPaseoOwnedWorktree": workspace.as_ref().and_then(|ws| ws["isPaseoOwnedWorktree"].as_bool()).unwrap_or(false),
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

fn validate_worktree_slug(slug: &str) -> Result<String> {
    if slug.is_empty()
        || slug.len() > 64
        || slug == "."
        || slug == ".."
        || slug.starts_with('-')
        || !slug
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(DispatchError::invalid("Invalid worktree slug"));
    }
    Ok(slug.to_owned())
}

fn sanitize_slug(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            out.push(ch);
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
        if out.len() >= 40 {
            break;
        }
    }
    out.trim_matches(['-', '.']).to_owned()
}
