//! Bounded, connection-independent local Git mutations. Only one repository's
//! queue is held across I/O; waiters do not hold subprocess execution permits.
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use paseo_git::{GitError, Repository};
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    dispatch::{DispatchError, Result, reply, text},
    git_execution::{DiffError, GitExecution},
    resource_locks::ResourceLocks,
};

const MAX_OWNERS: u32 = 64;

pub(crate) struct GitMutations {
    queues: ResourceLocks,
    admission: Arc<Semaphore>,
    closed: Mutex<bool>,
}
impl Default for GitMutations {
    fn default() -> Self {
        Self {
            queues: ResourceLocks::default(),
            admission: Arc::new(Semaphore::new(MAX_OWNERS as usize)),
            closed: Mutex::new(false),
        }
    }
}
impl GitMutations {
    pub(crate) async fn lock_repository(
        &self,
        common_dir: &std::path::Path,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.queues
            .lock(common_dir.to_string_lossy().into_owned())
            .await
    }

    fn admit(&self) -> std::result::Result<OwnedSemaphorePermit, MutationError> {
        let closed = self.closed.lock().unwrap();
        if *closed {
            return Err(MutationError::Busy);
        }
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| MutationError::Busy)
    }
    pub(crate) async fn shutdown(&self) {
        *self.closed.lock().unwrap() = true;
        // Admission and publication of the owner permit are atomic with respect
        // to closed. Every accepted owner keeps its permit through invalidation.
        let _drained = self.admission.acquire_many(MAX_OWNERS).await;
    }
}

#[derive(Debug, Clone, Copy)]
enum MutationError {
    Message(&'static str),
    NotGit,
    Busy,
    Timeout,
    Failed,
}
impl MutationError {
    fn payload(self) -> Value {
        let (code, message) = match self {
            Self::Message(message) => ("UNKNOWN", message),
            Self::NotGit => ("NOT_GIT_REPO", "Not a Git working tree"),
            Self::Busy => ("UNKNOWN", "Git service is busy or closing"),
            Self::Timeout => ("UNKNOWN", "Git operation timed out"),
            Self::Failed => ("UNKNOWN", "Git operation failed"),
        };
        json!({"code":code,"message":message})
    }
}
impl From<GitError> for MutationError {
    fn from(error: GitError) -> Self {
        match error {
            GitError::NotWorkingTree(_) => Self::NotGit,
            GitError::Overloaded => Self::Busy,
            GitError::Timeout { .. } => Self::Timeout,
            _ => Self::Failed,
        }
    }
}
impl From<DiffError> for MutationError {
    fn from(error: DiffError) -> Self {
        match error {
            DiffError::Busy => Self::Busy,
            DiffError::Timeout => Self::Timeout,
            _ => Self::Failed,
        }
    }
}

enum Mutation {
    Refresh,
    Rename(String),
    StashSave(Option<String>),
}

pub(crate) async fn route(execution: &GitExecution, request: &Value) -> Result<Value> {
    let cwd = text(request, "cwd")?;
    let id = text(request, "requestId")?;
    let (response, operation) = match text(request, "type")? {
        "checkout.refresh.request" => ("checkout.refresh.response", Mutation::Refresh),
        "checkout.rename_branch.request" => (
            "checkout.rename_branch.response",
            Mutation::Rename(text(request, "branch")?.to_owned()),
        ),
        "stash_save_request" => (
            "stash_save_response",
            Mutation::StashSave(request["branch"].as_str().map(str::to_owned)),
        ),
        _ => return Err(DispatchError::unsupported("Unknown Git mutation")),
    };
    let rename = matches!(operation, Mutation::Rename(_));
    let stash = matches!(operation, Mutation::StashSave(_));
    let result = run(execution, cwd, operation).await;
    let mut payload = json!({"requestId":id,"cwd":cwd,"success":result.is_ok(),"error":null});
    if rename {
        payload["currentBranch"] = result.as_ref().ok().and_then(|b| b.as_deref()).into();
    }
    if let Err(error) = result {
        payload["error"] = error.payload();
        // v0.21 runs stash directly: even a non-repository is a command
        // failure, not the checkout-specific NotGitRepoError.
        if stash {
            payload["error"]["code"] = "UNKNOWN".into();
        }
    }
    Ok(reply(response, payload))
}

async fn run(
    execution: &GitExecution,
    cwd: &str,
    operation: Mutation,
) -> std::result::Result<Option<String>, MutationError> {
    if let Mutation::Rename(branch) = &operation {
        validate_slug(branch)?;
    }
    let owner = execution.mutations().admit()?;
    let execution = execution.clone();
    let cwd = cwd.to_owned();
    tokio::spawn(async move {
        let _owner = owner;
        mutate(&execution, &cwd, operation).await
    })
    .await
    .unwrap_or(Err(MutationError::Failed))
}

async fn mutate(
    execution: &GitExecution,
    cwd: &str,
    operation: Mutation,
) -> std::result::Result<Option<String>, MutationError> {
    let git = execution.service();
    // A manual refresh or write must recover immediately after `git init` or
    // repository replacement, even if an earlier read cached a failed probe.
    // invalidate also clears path resolution before discovering the live root.
    git.invalidate(cwd).await?;
    let repo = git.probe(cwd).await?;
    let _queue = execution
        .mutations()
        .lock_repository(&repo.common_dir)
        .await;
    let _execution = execution.permit().await;
    if let Mutation::StashSave(branch) = operation {
        // stash_save already fences GitService reads across linked trees.
        // Only this tree's diff changes; evict it even on partial failure.
        let result = git.stash_save(&repo.root, branch.as_deref()).await;
        execution.invalidate_diffs(std::slice::from_ref(&repo.root));
        result?;
        return Ok(None);
    }
    // Worktree membership is a repository-wide fact. Do not rely on a possibly
    // old worktrees list when choosing which linked-tree caches to invalidate.
    git.invalidate(&repo.root).await?;
    let trees = git.list_worktrees(&repo.root).await?;
    let mut roots: Vec<_> = trees
        .iter()
        .filter(|t| !t.bare && t.prunable.is_none())
        .map(|t| t.path.clone())
        .collect();
    if !roots.contains(&repo.root) {
        roots.push(repo.root.clone());
    }
    if let Mutation::Rename(branch) = operation {
        let result = rename(execution, &repo, &branch).await;
        // Includes failure: Git may have completed one step before a later
        // failure/timeout. A disconnected caller cannot skip this fence.
        invalidate(execution, &roots).await?;
        result.map(Some)
    } else {
        invalidate(execution, &roots).await?;
        git.status(&repo.root).await?;
        Ok(None)
    }
}

async fn invalidate(
    execution: &GitExecution,
    roots: &[PathBuf],
) -> std::result::Result<(), MutationError> {
    let mut result = Ok(());
    for root in roots {
        if let Err(error) = execution.service().invalidate(root).await {
            result = Err(error.into());
        }
    }
    // Readers capturing the new epoch must not join a pre-mutation status
    // flight. Fence and wake them only after evicting every linked tree.
    execution.invalidate_diffs(roots);
    result
}

async fn rename(
    execution: &GitExecution,
    repo: &Repository,
    branch: &str,
) -> std::result::Result<String, MutationError> {
    // Node refuses unborn and detached HEAD. Query live Git rather than the
    // cached status, which is allowed to contain an earlier branch name.
    let current = execution
        .command(
            &repo.root,
            &["rev-parse".into(), "--abbrev-ref".into(), "HEAD".into()],
            false,
        )
        .await;
    let current = match current {
        Ok(bytes) => String::from_utf8(bytes).map_err(|_| MutationError::Failed)?,
        Err(DiffError::Failed) => {
            return Err(MutationError::Message(
                "Cannot rename branch in detached HEAD state",
            ));
        }
        Err(error) => return Err(error.into()),
    };
    if current.trim().is_empty() || current.trim() == "HEAD" {
        return Err(MutationError::Message(
            "Cannot rename branch in detached HEAD state",
        ));
    }
    // No force flag. Git checks the complete ref grammar and existing branch
    // conflicts, including linked worktrees. Slug validation prevents options.
    execution
        .command(
            &repo.root,
            &["branch".into(), "-m".into(), branch.into()],
            false,
        )
        .await?;
    Ok(branch.to_owned())
}

fn validate_slug(branch: &str) -> std::result::Result<(), MutationError> {
    let message = if branch.is_empty() {
        Some("Branch name cannot be empty")
    } else if branch.encode_utf16().count() > 100 {
        Some("Branch name too long (max 100 characters)")
    } else if !branch
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'/')
    {
        Some(
            "Branch name must contain only lowercase letters, numbers, hyphens, and forward slashes",
        )
    } else if branch.starts_with('-') || branch.ends_with('-') {
        Some("Branch name cannot start or end with a hyphen")
    } else if branch.contains("--") {
        Some("Branch name cannot have consecutive hyphens")
    } else {
        None
    };
    message.map_or(Ok(()), |m| Err(MutationError::Message(m)))
}

#[cfg(test)]
#[path = "git_mutation_tests.rs"]
mod tests;
