//! Node-compatible persisted directory records and wire projections.
//! Only the affected project's queue spans disk I/O; index guards never do.
use paseo_git::{
    ChangeRequestCheckout, ChangeRequestForge, GitError, GitService, WorktreeCheckout,
};
use paseo_storage::Storage;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

use crate::{
    dispatch::{DirectoryStorage, DispatchError, Result, now, text},
    resource_locks::ResourceLocks,
};

// Only open_project may restore an archive. Explicit workspace creation
// always allocates, after the dispatcher has checked for a receipt replay.
enum DirectoryOperation {
    Open,
    Ensure,
    Create(Value),
}

#[derive(Clone)]
pub(crate) struct PersistentDirectory {
    pub storage: Arc<DirectoryStorage>,
    pub(crate) git: GitService,
    locks: Arc<ResourceLocks>,
}

impl PersistentDirectory {
    pub fn new(storage: Storage, git: GitService) -> Self {
        Self {
            storage: Arc::new(DirectoryStorage::new(storage)),
            git,
            locks: Arc::new(ResourceLocks::default()),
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
                // Branch is optional display metadata. Read the worktree's symbolic HEAD
                // directly instead of queuing a full index/worktree scan during creation.
                let branch = git_head_branch(&repo.git_dir).await;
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
            // Git metadata is advisory for a directory workspace. A transient
            // probe failure must not prevent the agent session from being created;
            // a later request can refresh the project kind after Git recovers.
            Err(_) => Ok((cwd.to_string_lossy().into_owned(), false, None, None)),
        }
    }

    pub async fn add_project(&self, cwd: &str) -> Result<Value> {
        let this = self.clone();
        let cwd = cwd.to_owned();
        // Keep allocation ownership through the atomic disk commit if the caller
        // disconnects. Otherwise a second request could allocate a second ID.
        tokio::spawn(async move {
            let cwd = Self::canonical_directory(&cwd).await?;
            let (_, is_git, _, _) = this.placement(&cwd).await?;
            let root = cwd.to_string_lossy().into_owned();
            let _guard = this.locks.lock(root.clone()).await;
            this.ensure_project(&root, is_git).await
        })
        .await
        .map_err(|_| DispatchError::internal("Project allocation worker stopped"))?
    }

    async fn ensure_project(&self, root: &str, is_git: bool) -> Result<Value> {
        let mut matches: Vec<_> = self
            .storage
            .projects
            .list_active()
            .into_iter()
            .filter(|p| p["rootPath"] == root)
            .collect();
        // Deterministic selection if an older registry already contains aliases.
        matches.sort_by(|a, b| {
            a["createdAt"]
                .as_str()
                .cmp(&b["createdAt"].as_str())
                .then_with(|| a["projectId"].as_str().cmp(&b["projectId"].as_str()))
        });
        let kind = if is_git { "git" } else { "non_git" };
        if let Some(project) = matches.first() {
            let mut project = (**project).clone();
            if project["kind"] != kind {
                project["kind"] = json!(kind);
                project["updatedAt"] = json!(now());
                self.storage.projects.upsert(project.clone()).await?;
            }
            return Ok(project);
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

    // Acquire before lock_workspace so a queued rename never holds the project
    // lock while an earlier rename waits for its session's directory observers.
    pub(crate) async fn lock_workspace_title(&self, id: &str) -> OwnedMutexGuard<()> {
        self.locks.lock(format!("workspace-title:{id}")).await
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
        self.provision_directory(cwd.to_owned(), DirectoryOperation::Ensure)
            .await
    }

    pub async fn open_project(&self, cwd: &str) -> Result<Value> {
        let expanded;
        let cwd = if (cwd == "~" || cwd.starts_with("~/"))
            && let Some(home) = std::env::home_dir()
        {
            expanded = format!("{}{}", home.display(), &cwd[1..]);
            &expanded
        } else {
            cwd
        };
        // Only validation failures are directory_not_found. A missing project FK
        // or a failed commit must not be reported as a missing directory.
        let cwd = Self::canonical_directory(cwd).await.map_err(|_| {
            DispatchError::coded("directory_not_found", format!("Directory not found: {cwd}"))
        })?;
        self.provision_directory(cwd, DirectoryOperation::Open)
            .await
    }

    async fn create_directory_workspace(&self, request: &Value) -> Result<Value> {
        let cwd = Self::canonical_directory(text(&request["source"], "path")?).await?;
        self.provision_directory(cwd, DirectoryOperation::Create(request.clone()))
            .await
    }

    async fn provision_directory(
        &self,
        cwd: PathBuf,
        operation: DirectoryOperation,
    ) -> Result<Value> {
        let this = self.clone();
        tokio::spawn(async move { this.provision_directory_inner(&cwd, operation).await })
            .await
            .map_err(|_| DispatchError::internal("Workspace allocation worker stopped"))?
    }

    // v0.21 path discovery is public-only and deterministic, unlike an explicit
    // workspace.create. A removed project must not be revived by an old workspace.
    fn public_workspace(&self, root: &str) -> Option<Arc<Value>> {
        self.storage
            .workspaces
            .list_all()
            .into_iter()
            .filter(|ws| ws["cwd"] == root && ws["background"] != true && ws["internal"] != true)
            .min_by(|a, b| {
                let key = |ws: &Value| {
                    (
                        !ws["archivedAt"].is_null(),
                        crate::discovery_page::timestamp(&ws["createdAt"]),
                    )
                };
                key(a)
                    .cmp(&key(b))
                    .then_with(|| a["workspaceId"].as_str().cmp(&b["workspaceId"].as_str()))
            })
            .filter(|ws| {
                ws["archivedAt"].is_null()
                    || self.project(ws["projectId"].as_str().unwrap_or("")).is_ok()
            })
    }

    async fn provision_directory_inner(
        &self,
        cwd: &Path,
        operation: DirectoryOperation,
    ) -> Result<Value> {
        let request = match &operation {
            DirectoryOperation::Create(request) => request,
            _ => &Value::Null,
        };
        let (repo_root, is_git, branch, main_repo) = self.placement(cwd).await?;
        let root = cwd.to_string_lossy().into_owned();
        // Shard iteration order changes on restart. Use the same stable public
        // selection for both path lookups, keeping the old project FK intact.
        let lookup = || match operation {
            DirectoryOperation::Open => self.public_workspace(&root),
            DirectoryOperation::Ensure => self
                .public_workspace(&root)
                .filter(|ws| ws["archivedAt"].is_null()),
            DirectoryOperation::Create(_) => None,
        };
        let opening = matches!(operation, DirectoryOperation::Open);
        let existing = lookup();
        let requested_project = request["source"]["projectId"].as_str();
        let project_id =
            requested_project.or_else(|| existing.as_ref().and_then(|ws| ws["projectId"].as_str()));
        let known_project = project_id.map(|id| self.project(id)).transpose()?;
        let lock_root = known_project
            .as_ref()
            .and_then(|p| p["rootPath"].as_str())
            .unwrap_or(&root);
        let _guard = self.locks.lock(lock_root.to_owned()).await;
        let known_project = project_id.map(|id| self.project(id)).transpose()?;
        if let Some(project) = &known_project
            && requested_project.is_some()
            && project["rootPath"] != root
        {
            return Err(DispatchError::invalid(
                "Directory belongs to a different project",
            ));
        }
        let kind = if main_repo.is_some() {
            "worktree"
        } else if is_git {
            "local_checkout"
        } else {
            "directory"
        };
        let checkout_root = if opening && main_repo.is_none() {
            &repo_root
        } else {
            &root
        };
        let worktree_root = if is_git {
            json!(checkout_root)
        } else {
            Value::Null
        };
        // Re-read after the queue: a concurrent create or archive may have won.
        if let Some(existing) = lookup() {
            if opening {
                // Reconcile placement without renaming the workspace or creating
                // new event traffic for an unchanged open.
                let mut ws = (*existing).clone();
                ws["archivedAt"] = Value::Null;
                ws["kind"] = json!(kind);
                ws["branch"] = json!(branch);
                ws["mainRepoRoot"] = json!(main_repo);
                ws["worktreeRoot"] = worktree_root;
                if main_repo.is_none() {
                    ws["isPaseoOwnedWorktree"] = json!(false);
                }
                return self.refresh_open_project(&existing, ws).await;
            }
            return self.workspace_descriptor(&existing);
        }
        let cwd = root.clone();
        let id = request["workspaceId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("wks_{}", Uuid::new_v4().simple()));
        // A caller supplied workspace ID may be used concurrently in another project.
        let _id_guard = self.locks.lock(format!("workspace-id:{id}")).await;
        if self.storage.workspaces.get(&id).is_some() {
            return Err(DispatchError::conflict("Workspace ID already exists"));
        }
        let project = match known_project {
            Some(project) => (*project).clone(),
            None => self.ensure_project(&root, is_git).await?,
        };
        let timestamp = now();
        let ws = json!({
            "workspaceId": id, "projectId": project["projectId"], "cwd": cwd,
            "kind": kind,
            "displayName": branch.as_deref().unwrap_or_else(|| display_name(&cwd)),
            "title": request.get("title").cloned().unwrap_or(Value::Null),
            "branch": branch, "worktreeRoot": worktree_root,
            "baseBranch": null, "isPaseoOwnedWorktree": false, "mainRepoRoot": main_repo,
            "createdAt": timestamp, "updatedAt": timestamp, "archivedAt": null, "pinnedAt": null,
            "labels": [], "metadata": request.get("metadata").cloned().unwrap_or(json!({})),
            "internal": request.get("internal").cloned().unwrap_or(json!(false)),
            "background": request.get("background").cloned().unwrap_or(json!(false)),
        });
        self.storage.workspaces.upsert(ws.clone()).await?;
        if opening {
            self.workspace_record_descriptor(&ws)
        } else {
            self.workspace_descriptor(&ws)
        }
    }

    async fn refresh_open_project(&self, previous: &Value, ws: Value) -> Result<Value> {
        let project = self.project(text(&ws, "projectId")?)?;
        let kind = if ws["kind"] == "directory" {
            "non_git"
        } else {
            "git"
        };
        if project["rootPath"] == ws["cwd"] && project["kind"] != kind {
            self.storage
                .projects
                .update(text(&project, "projectId")?, move |p| {
                    p["kind"] = json!(kind);
                    p["updatedAt"] = json!(now());
                    Ok(())
                })
                .await?;
        }
        if ws != *previous {
            // Placement was prepared before entering the workspace file queue.
            // Patch the current row so a racing label commit cannot be undone.
            let id = text(&ws, "workspaceId")?.to_owned();
            let current = self
                .storage
                .workspaces
                .update(&id, move |current| {
                    for field in [
                        "archivedAt",
                        "kind",
                        "branch",
                        "mainRepoRoot",
                        "worktreeRoot",
                        "isPaseoOwnedWorktree",
                    ] {
                        if let Some(value) = ws.get(field) {
                            current[field] = value.clone();
                        }
                    }
                    current["updatedAt"] = json!(now());
                    Ok(())
                })
                .await?
                .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
            return self.workspace_record_descriptor(&current);
        }
        self.workspace_record_descriptor(&ws)
    }

    // Open and directory snapshots share placement. Discovery adds live activity afterwards.
    pub(crate) fn workspace_record_descriptor(&self, ws: &Value) -> Result<Value> {
        let mut descriptor = self.workspace_descriptor(ws)?;
        for key in ["activityAt", "setupStatus", "diffStat"] {
            descriptor[key] = Value::Null;
        }
        for key in ["branch", "baseBranch", "updatedAt", "parentWorkspaceId"] {
            if let Some(value) = ws.get(key) {
                descriptor[key] = value.clone();
            }
        }
        let fields = descriptor.as_object_mut().expect("workspace descriptor");
        fields.remove("internal");
        if ws["labels"].as_array().is_none_or(Vec::is_empty) {
            fields.remove("labels");
        }
        let is_git = ws["kind"] != "directory";
        let owned = is_git && ws["isPaseoOwnedWorktree"] == true && ws["mainRepoRoot"].is_string();
        if owned {
            descriptor["worktreeSlug"] = json!(display_name(text(ws, "worktreeRoot")?));
        }
        descriptor["project"] = json!({
            "projectKey": ws["projectId"], "projectName": descriptor["projectDisplayName"],
            "workspaceName": descriptor["name"],
            "checkout": {"cwd": ws["cwd"], "isGit": is_git,
                // A directory's top-level branch can still be searchable metadata.
                "currentBranch": if is_git { ws["branch"].clone() } else { Value::Null },
                "remoteUrl": null,
                "worktreeRoot": if is_git { ws["worktreeRoot"].clone() } else { Value::Null },
                "isPaseoOwnedWorktree": owned,
                "mainRepoRoot": if is_git { ws["mainRepoRoot"].clone() } else { Value::Null }}
        });
        Ok(descriptor)
    }

    pub(crate) fn validate_worktree_request(request: &Value) -> Result<()> {
        let source = &request["source"];
        let slug = optional_text(source, "worktreeSlug")?
            .filter(|slug| !slug.is_empty())
            .map(validate_worktree_slug)
            .transpose()?;
        worktree_checkout(source, slug.as_deref().unwrap_or("worktree"))?;
        let cwd = optional_text(source, "cwd")?.filter(|cwd| !cwd.is_empty());
        let project_id = optional_text(source, "projectId")?.filter(|id| !id.is_empty());
        if cwd.is_none() && project_id.is_none() {
            return Err(DispatchError::invalid(
                "Worktree creation requires source.cwd or source.projectId",
            ));
        }
        if let Some(id) = project_id {
            validate_owned_component(id)?;
        }
        if let Some(id) = optional_text(request, "workspaceId")? {
            validate_owned_component(id)?;
        }
        Ok(())
    }

    pub async fn create_worktree_workspace(&self, request: &Value) -> Result<Value> {
        Self::validate_worktree_request(request)?;
        let this = self.clone();
        let request = request.clone();
        // The transaction owns both queues until persistence or rollback finishes,
        // even if the RPC client disconnects during a fetch or storage write.
        tokio::spawn(async move { this.create_worktree_workspace_inner(&request).await })
            .await
            .map_err(|_| DispatchError::internal("Worktree provisioning worker stopped"))?
    }

    async fn create_worktree_workspace_inner(&self, request: &Value) -> Result<Value> {
        let source = &request["source"];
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
        let selected = source["projectId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|id| self.project(id))
            .transpose()?;
        let allocation_root = selected
            .as_ref()
            .and_then(|p| p["rootPath"].as_str())
            .unwrap_or(&root_str);
        let _guard = self.locks.lock(allocation_root.to_owned()).await;
        let mut selected_subdir = PathBuf::new();
        let existing_project = self
            .storage
            .projects
            .list_active()
            .into_iter()
            .find(|project| project["rootPath"] == root_str);
        let new_project = existing_project.is_none()
            && source["projectId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .is_none();
        let project = if let Some(pid) = source["projectId"].as_str().filter(|s| !s.is_empty()) {
            let project = self.project(pid)?;
            let selected_root = Self::canonical_directory(text(&project, "rootPath")?).await?;
            let selected_repo = self
                .git
                .probe(&selected_root)
                .await
                .map_err(|_| DispatchError::invalid("Project is not in this repository"))?;
            if selected_repo.common_dir != repo.common_dir {
                return Err(DispatchError::invalid(
                    "Directory belongs to a different project",
                ));
            }
            selected_subdir = selected_root
                .strip_prefix(&selected_repo.root)
                .map_err(|_| DispatchError::invalid("Invalid project directory"))?
                .to_path_buf();
            (*project).clone()
        } else if let Some(project) = existing_project {
            (*project).clone()
        } else {
            let timestamp = now();
            json!({
                "projectId": format!("prj_{}", Uuid::new_v4().simple()),
                "rootPath": root_str, "kind": "git", "displayName": display_name(&root_str),
                "projectKey": root_str, "customName": null, "customIconRevision": null,
                "createdAt": timestamp, "updatedAt": timestamp, "archivedAt": null,
            })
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
        let (checkout, change_request, base_branch) = worktree_checkout(source, &slug)?;
        let delete_branch_on_rollback = matches!(checkout, WorktreeCheckout::NewBranch { .. });

        let id = request["workspaceId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("wks_{}", Uuid::new_v4().simple()));
        let _id_guard = self.locks.lock(format!("workspace-id:{id}")).await;
        if self.storage.workspaces.get(&id).is_some() {
            return Err(DispatchError::conflict("Workspace ID already exists"));
        }

        let project_id = text(&project, "projectId")?.to_owned();
        validate_owned_component(&project_id)?;
        let parent_dir = owned_worktree_parent(self.storage.home.path(), &project_id).await?;
        let destination = parent_dir.join(&slug);
        let created = if let Some(change_request) = change_request {
            self.git
                .create_change_request_worktree(&repo_input, &destination, change_request)
                .await
        } else {
            self.git
                .create_worktree(&repo_input, &destination, checkout)
                .await
        };
        let created = match created {
            Ok(created) => created,
            Err(err) => {
                let _ = tokio::fs::remove_dir(&parent_dir).await;
                return Err(worktree_error(err));
            }
        };

        let workspace_cwd = if selected_subdir.as_os_str().is_empty() {
            created.path.clone()
        } else {
            created.path.join(&selected_subdir)
        };
        if !tokio::fs::metadata(&workspace_cwd)
            .await
            .is_ok_and(|meta| meta.is_dir())
        {
            let rollback = self
                .git
                .rollback_worktree(&repo_input, created, delete_branch_on_rollback)
                .await;
            let _ = tokio::fs::remove_dir(&parent_dir).await;
            return Err(if rollback.is_ok() {
                DispatchError::invalid("Selected project directory is absent from checkout")
            } else {
                DispatchError::internal("Workspace rollback failed; reconciliation required")
            });
        }
        let wt_root = created.path.to_string_lossy().into_owned();
        let wt_cwd = workspace_cwd.to_string_lossy().into_owned();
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
            "branch": branch, "worktreeRoot": wt_root,
            "baseBranch": base_branch, "isPaseoOwnedWorktree": true, "mainRepoRoot": root_str,
            "createdAt": timestamp, "updatedAt": timestamp, "archivedAt": null, "pinnedAt": null,
            "labels": [], "metadata": request.get("metadata").cloned().unwrap_or(json!({})),
            "internal": request.get("internal").cloned().unwrap_or(json!(false)),
            "background": request.get("background").cloned().unwrap_or(json!(false)),
        });
        let persisted = async {
            if new_project {
                self.storage.projects.upsert(project.clone()).await?;
            }
            self.storage.workspaces.upsert(ws.clone()).await
        }
        .await;
        if persisted.is_err() {
            let rolled_back = self
                .git
                .rollback_worktree(&repo_input, created, delete_branch_on_rollback)
                .await;
            if new_project {
                let _ = self.storage.projects.remove(&project_id).await;
            }
            let _ = tokio::fs::remove_dir(&parent_dir).await;
            return Err(DispatchError::internal(if rolled_back.is_ok() {
                "Workspace persistence failed; worktree rolled back"
            } else {
                "Workspace persistence and worktree rollback failed; reconciliation required"
            }));
        }
        self.workspace_descriptor(&ws)
    }

    // Resolve by ID under the project queue. Calling open_project here would
    // select a different active workspace when several share the same path.
    pub async fn recovery(&self, id: &str, restore: bool) -> Result<Value> {
        let unavailable = |reason: &str, message: &str| {
            Ok(json!({"kind":"unavailable","workspaceId":id,"reason":reason,"message":message}))
        };
        let missing = || {
            unavailable(
                "workspace_not_found",
                "This workspace is no longer known to the host.",
            )
        };
        let Some(ws) = self.storage.workspaces.get(id) else {
            return missing();
        };
        let project_id = text(&ws, "projectId")?;
        let (_guard, _project) = match self.lock_project(project_id).await {
            Ok(project) => project,
            Err(error) if error.code == "NOT_FOUND" => {
                return unavailable(
                    "project_not_found",
                    "The project for this archived workspace no longer exists.",
                );
            }
            Err(error) => return Err(error),
        };
        let Some(current) = self
            .storage
            .workspaces
            .get(id)
            .filter(|row| row["projectId"] == project_id)
        else {
            return missing();
        };
        if current["archivedAt"].is_null() {
            return unavailable(
                "workspace_not_archived",
                "This workspace is not archived, but it is unavailable from the host.",
            );
        }
        let cwd = text(&current, "cwd")?;
        if !Path::new(cwd).is_absolute()
            || Self::canonical_directory(cwd).await.as_deref().ok() != Some(Path::new(cwd))
        {
            return unavailable(
                "workspace_directory_missing",
                "The archived workspace directory no longer exists and cannot be recreated.",
            );
        }
        if matches!(
            current["kind"].as_str(),
            Some("worktree" | "local_checkout")
        ) {
            let valid = if self.git.invalidate(cwd).await.is_ok() {
                self.git.probe(cwd).await.is_ok_and(|repo| {
                    if current["kind"] == "worktree" {
                        repo.is_linked_worktree
                            && current["mainRepoRoot"].as_str().map(Path::new)
                                == repo.common_dir.parent()
                            && current["worktreeRoot"]
                                .as_str()
                                .is_some_and(|root| Path::new(root).starts_with(&repo.root))
                    } else {
                        !repo.is_linked_worktree
                    }
                })
            } else {
                false
            };
            if !valid {
                return unavailable(
                    "workspace_directory_missing",
                    "The archived checkout is no longer available.",
                );
            }
        }
        let state = json!({"kind":"recoverable","action":"unarchive","workspaceId":id,
            "workspaceName":crate::directory_v021::display_name(&current,"title"),"branch":current["branch"]});
        if restore {
            self.storage
                .workspaces
                .update(id, move |record| {
                    record["archivedAt"] = Value::Null;
                    record["updatedAt"] = json!(now());
                    Ok(())
                })
                .await?
                .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
        }
        Ok(state)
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
            "projectDisplayName": crate::directory_v021::display_name(project,"customName"), "projectCustomName": project["customName"],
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
            "projectKey": project.as_ref().and_then(|p| p["projectId"].as_str()).unwrap_or(cwd),
            "projectName": project.as_ref().map(|p| crate::directory_v021::display_name(p, "customName")).unwrap_or_else(|| display_name(cwd)),
            "workspaceName": workspace.as_ref().map(|ws| json!(crate::directory_v021::display_name(ws, "title"))).unwrap_or(Value::Null),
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

fn optional_text<'a>(value: &'a Value, key: &str) -> Result<Option<&'a str>> {
    value
        .get(key)
        .map(|value| {
            value
                .as_str()
                .filter(|s| s.len() <= 4096 && !s.contains('\0'))
                .ok_or_else(|| DispatchError::invalid("Invalid worktree text field"))
        })
        .transpose()
}

fn worktree_checkout(
    source: &Value,
    slug: &str,
) -> Result<(
    WorktreeCheckout,
    Option<ChangeRequestCheckout>,
    Option<String>,
)> {
    let number = |value: &Value| {
        value
            .as_f64()
            .filter(|number| {
                number.is_finite()
                    && number.fract() == 0.0
                    && *number > 0.0
                    && *number <= 9_007_199_254_740_991.0
            })
            .map(|number| number as u64)
            .ok_or_else(|| DispatchError::invalid("Invalid change-request number"))
    };
    let legacy = source.get("githubPrNumber").map(number).transpose()?;
    let change_request = if let Some(value) = source.get("checkoutSource") {
        if !value.is_object() || value["kind"] != "change_request" {
            return Err(DispatchError::invalid("Invalid checkout source"));
        }
        let number = number(&value["number"])?;
        let forge = optional_text(value, "forge")?
            .map(|forge| {
                ChangeRequestForge::parse(forge)
                    .ok_or_else(|| DispatchError::unsupported("Unsupported change-request forge"))
            })
            .transpose()?;
        if optional_text(value, "projectPath")?.is_some_and(|path| !path.is_empty()) {
            return Err(DispatchError::unsupported(
                "Cross-project checkout routing is not supported",
            ));
        }
        Some((number, forge))
    } else {
        legacy.map(|number| (number, None))
    };
    let action = optional_text(source, "action")?.unwrap_or(if change_request.is_some() {
        "checkout"
    } else {
        "branch-off"
    });
    let base_branch = optional_text(source, "baseBranch")?
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let branch_name = optional_text(source, "branchName")?.filter(|s| !s.is_empty());
    let ref_name = optional_text(source, "refName")?
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let checkout = match action {
        "branch-off" | "branch_off" => WorktreeCheckout::NewBranch {
            name: branch_name
                .map(str::to_owned)
                .unwrap_or_else(|| format!("paseo/{slug}")),
            start_point: base_branch.clone().or_else(|| ref_name.map(str::to_owned)),
        },
        "checkout" | "checkout_branch" if change_request.is_none() => {
            WorktreeCheckout::ExistingBranch {
                name: ref_name
                    .or(branch_name)
                    .ok_or_else(|| {
                        DispatchError::invalid("checkout requires refName or branchName")
                    })?
                    .to_owned(),
            }
        }
        "checkout" | "checkout_branch" => WorktreeCheckout::NewBranch {
            name: ref_name
                .map(str::to_owned)
                .unwrap_or_else(|| format!("pr-{}", change_request.unwrap().0)),
            start_point: None,
        },
        _ => return Err(DispatchError::invalid("Unsupported worktree action")),
    };
    GitService::validate_worktree_checkout(&checkout).map_err(worktree_error)?;
    let pr = change_request.map(|(number, forge)| {
        let WorktreeCheckout::NewBranch { name, .. } = &checkout else {
            unreachable!()
        };
        ChangeRequestCheckout {
            number,
            forge,
            branch_name: name.clone(),
            unique_branch: matches!(action, "checkout" | "checkout_branch"),
        }
    });
    if let Some(pr) = &pr {
        GitService::validate_change_request(pr).map_err(worktree_error)?;
    }
    Ok((checkout, pr, base_branch))
}

fn validate_owned_component(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(DispatchError::invalid("Invalid workspace or project ID"));
    }
    Ok(())
}

async fn owned_worktree_parent(home: &Path, project_id: &str) -> Result<PathBuf> {
    let home = tokio::fs::canonicalize(home)
        .await
        .map_err(|_| DispatchError::internal("Workspace home lookup failed"))?;
    let mut parent = home;
    for component in ["worktrees", project_id] {
        parent.push(component);
        match tokio::fs::create_dir(&parent).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(_) => {
                return Err(DispatchError::internal(
                    "Worktree directory creation failed",
                ));
            }
        }
        let metadata = tokio::fs::symlink_metadata(&parent)
            .await
            .map_err(|_| DispatchError::internal("Worktree directory lookup failed"))?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(DispatchError::invalid(
                "Worktree parent must be an owned directory",
            ));
        }
        if tokio::fs::canonicalize(&parent)
            .await
            .map_err(|_| DispatchError::internal("Worktree path lookup failed"))?
            != parent
        {
            return Err(DispatchError::invalid(
                "Worktree path escapes the owned root",
            ));
        }
    }
    Ok(parent)
}

fn worktree_error(error: GitError) -> DispatchError {
    match error {
        GitError::Conflict => DispatchError::conflict("Worktree path or branch already exists"),
        GitError::CommandFailed { stderr, .. }
            if stderr.contains("already exists")
                || stderr.contains("already used by worktree")
                || stderr.contains("already checked out") =>
        {
            DispatchError::conflict("Worktree path or branch already exists")
        }
        GitError::InvalidInput(message) if message == "destination already exists" => {
            DispatchError::conflict("Worktree path already exists")
        }
        GitError::InvalidInput(_) => {
            DispatchError::invalid("Invalid worktree or branch specification")
        }
        GitError::ForgeMismatch => {
            DispatchError::invalid("Checkout source forge does not match the repository")
        }
        GitError::NotWorkingTree(_) => {
            DispatchError::invalid("Worktree creation requires a git repository")
        }
        GitError::FetchFailed => DispatchError::internal("Change-request fetch or checkout failed"),
        GitError::Timeout { .. } => DispatchError::internal("Git worktree operation timed out"),
        GitError::OutputLimit { .. } => {
            DispatchError::internal("Git worktree operation exceeded output limit")
        }
        GitError::RollbackFailed => {
            DispatchError::internal("Worktree rollback failed; reconciliation required")
        }
        _ => DispatchError::internal("Git worktree creation failed"),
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

async fn git_head_branch(git_dir: &Path) -> Option<String> {
    let head = tokio::fs::read_to_string(git_dir.join("HEAD")).await.ok()?;
    let branch = head.strip_prefix("ref: refs/heads/")?.trim();
    (!branch.is_empty()).then(|| branch.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use paseo_git::GitServiceOptions;
    use std::{os::unix::fs::PermissionsExt, process::Command};

    #[tokio::test]
    async fn directory_reuse_selects_the_same_public_workspace_after_reopen() {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let source = json!({"kind":"directory","path":cwd.path()});
        let open = || async {
            PersistentDirectory::new(
                Storage::open(home.path()).await.unwrap(),
                GitService::default(),
            )
        };
        let directory = open().await;
        let original = directory
            .ensure_workspace_for_cwd(cwd.path(), None)
            .await
            .unwrap();
        let background = directory
            .create_workspace(&json!({
                "source":source,"background":true
            }))
            .await
            .unwrap();
        assert_ne!(background["id"], original["id"]);
        assert_eq!(background["background"], true);
        let internal = directory
            .create_workspace(&json!({"source":source,"internal":true}))
            .await
            .unwrap();
        assert_ne!(internal["id"], original["id"]);
        assert_eq!(internal["internal"], true);
        let tagged = directory
            .create_workspace(&json!({
                "source":source,"metadata":{"draft":"second"}
            }))
            .await
            .unwrap();
        assert_ne!(tagged["id"], original["id"]);
        assert_eq!(tagged["metadata"]["draft"], "second");
        assert_eq!(tagged["projectId"], original["projectId"]);

        // The ordering must not depend on registry shard order or insertion order.
        let original_id = original["id"].as_str().unwrap();
        directory
            .storage
            .workspaces
            .update(original_id, |ws| {
                ws["createdAt"] = json!("2020-01-01T00:00:00Z");
                Ok(())
            })
            .await
            .unwrap();
        drop(directory);
        let directory = open().await;
        let lookup = || directory.ensure_workspace_for_cwd(cwd.path(), None);
        assert_eq!(lookup().await.unwrap()["id"], original_id);
        directory
            .archive_workspace_record(original_id, &now())
            .await
            .unwrap();
        assert_eq!(lookup().await.unwrap()["id"], tagged["id"]);
        directory
            .archive_workspace_record(tagged["id"].as_str().unwrap(), &now())
            .await
            .unwrap();
        let fresh = lookup().await.unwrap();
        assert_ne!(fresh["id"], original_id);
        assert_ne!(fresh["id"], tagged["id"]);
        assert_ne!(fresh["id"], background["id"]);
        assert_ne!(fresh["id"], internal["id"]);
        assert_eq!(fresh["projectId"], original["projectId"]);
    }

    #[tokio::test]
    async fn workspace_creation_does_not_wait_for_git_status() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        let git = |args: &[&str]| {
            let output = Command::new("/usr/bin/git")
                .args(args)
                .current_dir(&repo)
                .output()
                .unwrap();
            assert!(output.status.success());
        };
        git(&["init", "-b", "main"]);
        let slow_git = |name: &str| {
            let marker = temp.path().join(format!("{name}-called"));
            let wrapper = temp.path().join(name);
            std::fs::write(
                &wrapper,
                r#"#!/bin/sh
for arg do
    if [ "$arg" = status ]; then
        touch "$0-called"
        sleep 2
    fi
done
exec /usr/bin/git "$@"
"#,
            )
            .unwrap();
            let mut permissions = std::fs::metadata(&wrapper).unwrap().permissions();
            permissions.set_mode(0o700);
            std::fs::set_permissions(&wrapper, permissions).unwrap();
            let git = GitService::new(GitServiceOptions {
                git_program: wrapper,
                ..Default::default()
            })
            .unwrap();
            (git, marker)
        };
        // Dropping the waiter need not cancel the singleflight worker. Keep
        // this probe alive to completion, with separate marker and cache.
        let (probe, probe_marker) = slow_git("probe");
        let status = probe.status(&repo);
        tokio::pin!(status);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut status)
                .await
                .is_err(),
            "the controlled status command must reproduce the old timeout"
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), status)
            .await
            .expect("slow status probe must terminate")
            .expect("control must run the real status command");
        assert!(probe_marker.exists(), "control did not invoke git status");

        let (git, marker) = slow_git("placement");
        let home = tempfile::tempdir().unwrap();
        let storage = Storage::open(home.path()).await.unwrap();
        let directory = PersistentDirectory::new(storage, git);

        let workspace = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            directory.create_workspace(&json!({
                "source": {"kind": "directory", "path": repo},
            })),
        )
        .await
        .expect("workspace setup must not wait for a full git status scan")
        .unwrap();

        assert!(
            !marker.exists(),
            "workspace creation must not invoke git status"
        );
        assert_eq!(workspace["name"], "main");
        assert_eq!(workspace["workspaceKind"], "local_checkout");
    }

    #[tokio::test]
    async fn placement_reads_linked_worktree_head_and_handles_detached_head() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let linked = temp.path().join("linked");
        std::fs::create_dir(&repo).unwrap();
        let git = |args: &[&str]| {
            let output = Command::new("/usr/bin/git")
                .args(args)
                .current_dir(&repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
        };
        git(&["init", "-b", "main"]);
        git(&[
            "-c",
            "user.name=Regression",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "initial",
        ]);
        git(&[
            "worktree",
            "add",
            "-b",
            "worker/timeout",
            linked.to_str().unwrap(),
        ]);
        let home = tempfile::tempdir().unwrap();
        let directory = PersistentDirectory::new(
            Storage::open(home.path()).await.unwrap(),
            GitService::default(),
        );
        let (_, is_git, branch, main_repo) = directory.placement(&linked).await.unwrap();
        assert!(is_git);
        assert_eq!(branch.as_deref(), Some("worker/timeout"));
        assert_eq!(main_repo.as_deref(), repo.to_str());
        let workspace = directory
            .create_workspace(&json!({
                "source": {"kind": "directory", "path": linked},
            }))
            .await
            .unwrap();
        assert_eq!(workspace["name"], "worker/timeout");
        assert_eq!(workspace["workspaceKind"], "worktree");

        git(&["-C", linked.to_str().unwrap(), "checkout", "--detach"]);
        let (_, _, branch, _) = directory.placement(&linked).await.unwrap();
        assert_eq!(branch, None);
        assert_eq!(git_head_branch(&temp.path().join("missing")).await, None);
    }

    #[tokio::test]
    async fn placement_uses_head_branch_even_when_git_status_fails() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        let git = |args: &[&str]| {
            let output = Command::new("/usr/bin/git")
                .args(args)
                .current_dir(&repo)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git command failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        git(&["init", "-b", "main"]);
        git(&["config", "user.name", "Regression Test"]);
        git(&["config", "user.email", "test@example.invalid"]);
        std::fs::write(repo.join("tracked.txt"), "initial\n").unwrap();
        git(&["add", "tracked.txt"]);
        git(&["commit", "-m", "initial"]);

        let wrapper = temp.path().join("git-wrapper");
        std::fs::write(
            &wrapper,
            "#!/bin/sh\nfor arg in \"$@\"; do\n  if [ \"$arg\" = status ]; then\n    echo 'simulated transient status failure' >&2\n    exit 1\n  fi\ndone\nexec /usr/bin/git \"$@\"\n",
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&wrapper).unwrap().permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&wrapper, permissions).unwrap();
        let git = GitService::new(GitServiceOptions {
            git_program: wrapper,
            ..Default::default()
        })
        .unwrap();
        let home = tempfile::tempdir().unwrap();
        let storage = Storage::open(home.path()).await.unwrap();
        let directory = PersistentDirectory::new(storage, git);

        assert!(directory.git.probe(&repo).await.is_ok());
        assert!(directory.git.status(&repo).await.is_err());
        let (root, is_git, branch, main_repo) = directory.placement(&repo).await.unwrap();

        assert_eq!(root, repo.to_string_lossy());
        assert!(is_git);
        assert_eq!(branch.as_deref(), Some("main"));
        assert_eq!(main_repo, None);

        let workspace = directory
            .create_workspace(&json!({
                "source": {"kind": "directory", "path": repo},
            }))
            .await
            .unwrap();
        assert_eq!(
            workspace["workspaceDirectory"].as_str(),
            Some(repo.to_str().unwrap())
        );
        assert_eq!(workspace["workspaceKind"], "local_checkout");
        assert_eq!(workspace["name"], "main");
    }
}

#[cfg(test)]
#[path = "directory_boundary_tests.rs"]
mod directory_boundary_tests;
