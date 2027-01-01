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

mod checkout;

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
    MissingBranch,
    Conflict,
    NotGit,
    Busy,
    Timeout,
    Failed,
}
impl MutationError {
    fn payload(self) -> Value {
        let (code, message) = match self {
            Self::Message(message) => ("UNKNOWN", message),
            Self::MissingBranch => ("UNKNOWN", "Branch not found"),
            Self::Conflict => ("MERGE_CONFLICT", "Merge conflict"),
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
    StashPop(i64),
    Commit { message: String, add_all: bool },
    Switch(String),
    MergeFromBase { base: String, require_clean: bool },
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
        "stash_pop_request" => (
            "stash_pop_response",
            Mutation::StashPop(
                request["stashIndex"]
                    .as_i64()
                    .ok_or_else(|| DispatchError::invalid("Missing stash index"))?,
            ),
        ),
        "checkout_commit_request" => (
            "checkout_commit_response",
            Mutation::Commit {
                message: crate::discovery_query::trim(
                    request["message"].as_str().unwrap_or_default(),
                )
                .into(),
                add_all: default_true(request, "addAll")?,
            },
        ),
        "checkout_switch_branch_request" => (
            "checkout_switch_branch_response",
            Mutation::Switch(text(request, "branch")?.into()),
        ),
        "checkout_merge_from_base_request" => (
            "checkout_merge_from_base_response",
            Mutation::MergeFromBase {
                base: request["baseRef"].as_str().unwrap_or_default().into(),
                require_clean: default_true(request, "requireCleanTarget")?,
            },
        ),
        _ => return Err(DispatchError::unsupported("Unknown Git mutation")),
    };
    let rename = matches!(operation, Mutation::Rename(_));
    let stash = matches!(operation, Mutation::StashSave(_) | Mutation::StashPop(_));
    let switch = matches!(operation, Mutation::Switch(_));
    let result = run(execution, cwd, operation).await;
    let mut payload = json!({"requestId":id,"cwd":cwd,"success":result.is_ok(),"error":null});
    if rename {
        payload["currentBranch"] = result.as_ref().ok().and_then(|b| b.as_deref()).into();
    }
    if switch {
        payload["branch"] = request["branch"].clone();
        if result.is_ok() {
            payload["source"] = "local".into();
        }
    }
    if let Err(error) = result {
        payload["error"] = error.payload();
        if matches!(error, MutationError::MissingBranch) {
            payload["error"]["message"] =
                format!("Branch not found: {}", text(request, "branch")?).into();
        }
        // v0.21 runs stash directly: even a non-repository is a command
        // failure, not the checkout-specific NotGitRepoError.
        if stash {
            payload["error"]["code"] = "UNKNOWN".into();
        }
    }
    Ok(reply(response, payload))
}

fn default_true(request: &Value, key: &str) -> Result<bool> {
    match request.get(key) {
        None => Ok(true),
        Some(Value::Bool(value)) => Ok(*value),
        _ => Err(DispatchError::invalid("Expected boolean option")),
    }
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
    // Waiting for a sibling worktree must not redirect a write into a
    // replacement repository via a changed symlink.
    git.invalidate(cwd).await?;
    if *git.probe(cwd).await? != *repo {
        return Err(MutationError::Failed);
    }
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
    let result = match operation {
        Mutation::Refresh => {
            invalidate(execution, &roots).await?;
            git.status(&repo.root).await?;
            return Ok(None);
        }
        Mutation::Rename(branch) => rename(execution, &repo, &branch).await.map(Some),
        Mutation::StashSave(_) => unreachable!(),
        Mutation::StashPop(index) => checkout::pop(execution, &repo, index).await.map(|_| None),
        Mutation::Commit { message, add_all } => {
            checkout::commit(execution, &repo, &message, add_all)
                .await
                .map(|_| None)
        }
        Mutation::Switch(branch) => checkout::switch(execution, &repo, &branch, &trees)
            .await
            .map(|_| None),
        Mutation::MergeFromBase {
            base,
            require_clean,
        } => checkout::merge(execution, &repo, &base, require_clean)
            .await
            .map(|_| None),
    };
    // Partial writes and failures (including a conflicted stash pop) must
    // invalidate the old snapshots before releasing the owner.
    invalidate(execution, &roots).await?;
    result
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
