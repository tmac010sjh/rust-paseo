//! Explicit change-request fetch + add transaction. Read APIs never enter here.
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{
    ChangeRequestCheckout, ChangeRequestForge, GitError, GitService, Invalidation, Result,
    Worktree, WorktreeCheckout, args, cache, new_destination, validate_checkout,
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

static NEXT_REF: AtomicU64 = AtomicU64::new(0);

impl GitService {
    pub fn validate_change_request(checkout: &ChangeRequestCheckout) -> Result<()> {
        if checkout.number == 0 || checkout.number > 9_007_199_254_740_991 {
            return Err(GitError::InvalidInput(
                "invalid change-request number".into(),
            ));
        }
        if checkout.branch_name.len() > 240 || checkout.branch_name.starts_with("refs/") {
            return Err(GitError::InvalidInput("invalid local branch name".into()));
        }
        validate_checkout(&WorktreeCheckout::NewBranch {
            name: checkout.branch_name.clone(),
            start_point: None,
        })
    }

    /// Fetches one synthetic PR/MR head from configured origin, then creates a
    /// new local branch and linked worktree. Never resets an existing branch.
    /// The whole transaction, including rollback, survives caller cancellation.
    pub async fn create_change_request_worktree(
        &self,
        cwd: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        checkout: ChangeRequestCheckout,
    ) -> Result<Worktree> {
        Self::validate_change_request(&checkout)?;
        let repo = self.probe(cwd).await.map_err(redact_pr_error)?;
        let destination = new_destination(destination.as_ref()).await?;
        let this = self.clone();
        tokio::spawn(async move { this.change_request_inner(repo, destination, checkout).await })
            .await
            .map_err(|_| GitError::WorkerStopped)?
            .map_err(redact_pr_error)
    }

    /// Roll back a freshly provisioned, unpublished worktree after a storage
    /// failure. Refuses a changed HEAD, dirty tree, or main checkout. Its branch
    /// is deleted only with a compare-and-swap on the original commit.
    pub async fn rollback_worktree(
        &self,
        cwd: impl AsRef<Path>,
        created: Worktree,
        delete_branch: bool,
    ) -> Result<()> {
        let repo = self.probe(cwd).await?;
        let this = self.clone();
        tokio::spawn(async move {
            let _lock = this.inner.mutations
                [cache::mutation_shard(&repo.common_dir, this.inner.mutations.len())]
            .lock()
            .await;
            let trees = this.inner.fresh_worktrees(&repo.root).await?;
            if trees.first().is_some_and(|tree| tree.path == created.path)
                || !trees.iter().any(|tree| {
                    tree.path == created.path
                        && tree.head == created.head
                        && tree.branch == created.branch
                })
            {
                return Err(GitError::RollbackFailed);
            }
            let _invalidate = Invalidation::new(
                this.inner.clone(),
                trees.iter().map(|t| t.path.clone()).collect(),
            );
            let mut command = args(&["worktree", "remove", "--"]);
            command.push(created.path.into_os_string());
            this.inner
                .runner
                .run(&repo.root, "worktree rollback", command)
                .await
                .map_err(|_| GitError::RollbackFailed)?;
            if delete_branch && let (Some(branch), Some(head)) = (created.branch, created.head) {
                this.delete_unused_branch(&repo.root, &branch, &head)
                    .await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| GitError::WorkerStopped)?
    }

    async fn delete_unused_branch(&self, cwd: &Path, reference: &str, head: &str) -> Result<()> {
        // The branch may have been checked out again at the same commit since
        // removal. update-ref checks the old value but not worktree ownership.
        let trees = self
            .inner
            .fresh_worktrees(cwd)
            .await
            .map_err(|_| GitError::RollbackFailed)?;
        if trees
            .iter()
            .any(|tree| tree.branch.as_deref() == Some(reference))
        {
            return Err(GitError::RollbackFailed);
        }
        self.inner
            .runner
            .run(
                cwd,
                "branch rollback",
                args(&["update-ref", "-d", reference, head]),
            )
            .await
            .map_err(|_| GitError::RollbackFailed)?;
        Ok(())
    }

    async fn change_request_inner(
        &self,
        repo: Arc<crate::Repository>,
        destination: PathBuf,
        checkout: ChangeRequestCheckout,
    ) -> Result<Worktree> {
        let _lock = self.inner.mutations
            [cache::mutation_shard(&repo.common_dir, self.inner.mutations.len())]
        .lock()
        .await;
        // Recheck after waiting for a competing writer; never claim its path.
        new_destination(&destination)
            .await
            .map_err(|_| GitError::Conflict)?;
        let trees = self.inner.fresh_worktrees(&repo.root).await?;
        let mut roots: Vec<_> = trees.iter().map(|t| t.path.clone()).collect();
        roots.push(destination.clone());
        let _invalidate = Invalidation::new(self.inner.clone(), roots);
        let origin = self
            .inner
            .runner
            .run(
                &repo.root,
                "origin lookup",
                args(&["config", "--get", "remote.origin.url"]),
            )
            .await
            .map_err(|_| GitError::FetchFailed)?;
        let origin = std::str::from_utf8(&origin)
            .map_err(|_| GitError::FetchFailed)?
            .trim();
        if origin.is_empty() {
            return Err(GitError::FetchFailed);
        }
        let recognized = cloud_forge(origin);
        if let (Some(requested), Some(resolved)) = (checkout.forge, recognized)
            && requested != resolved
        {
            return Err(GitError::ForgeMismatch);
        }
        let forge = checkout
            .forge
            .or(recognized)
            .unwrap_or(ChangeRequestForge::Github);
        let remote_ref = match forge {
            ChangeRequestForge::Gitlab => format!("refs/merge-requests/{}/head", checkout.number),
            _ => format!("refs/pull/{}/head", checkout.number),
        };
        let branch = self.available_pr_branch(&repo.root, &checkout).await?;
        // Owned namespace, fresh per transaction; never consume stale FETCH_HEAD.
        let temporary = format!(
            "refs/paseo/pr-checkout/{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
            NEXT_REF.fetch_add(1, Ordering::Relaxed)
        );
        let fetched = self
            .inner
            .runner
            .run(
                &repo.root,
                "change-request fetch",
                args(&[
                    "-c",
                    "credential.interactive=false",
                    "-c",
                    "core.askPass=/bin/false",
                    "-c",
                    "protocol.ext.allow=never",
                    "fetch",
                    "--no-tags",
                    "--no-recurse-submodules",
                    "--no-write-fetch-head",
                    "--no-auto-maintenance",
                    "--",
                    "origin",
                    &format!("{remote_ref}:{temporary}"),
                ]),
            )
            .await;
        let result = match fetched {
            Ok(_) => {
                self.add_pr_worktree(&repo.root, &destination, &branch, &temporary)
                    .await
            }
            Err(GitError::Timeout { .. }) => Err(GitError::Timeout {
                operation: "change-request fetch",
            }),
            Err(GitError::OutputLimit { .. }) => Err(GitError::OutputLimit {
                operation: "change-request fetch",
            }),
            Err(_) => Err(GitError::FetchFailed),
        };
        let cleaned = self
            .inner
            .runner
            .run(
                &repo.root,
                "temporary ref cleanup",
                args(&["update-ref", "-d", &temporary]),
            )
            .await;
        if cleaned.is_err() {
            if let Ok(created) = &result {
                self.cleanup_pr_add(&repo.root, &destination, &branch, created.head.as_deref())
                    .await?;
            }
            return Err(GitError::RollbackFailed);
        }
        result
    }

    async fn available_pr_branch(
        &self,
        cwd: &Path,
        checkout: &ChangeRequestCheckout,
    ) -> Result<String> {
        let attempts = if checkout.unique_branch { 100 } else { 1 };
        for suffix in 0..attempts {
            let candidate = if suffix == 0 {
                checkout.branch_name.clone()
            } else {
                format!("{}-{suffix}", checkout.branch_name)
            };
            match self
                .inner
                .runner
                .run(
                    cwd,
                    "branch lookup",
                    args(&[
                        "show-ref",
                        "--verify",
                        "--quiet",
                        &format!("refs/heads/{candidate}"),
                    ]),
                )
                .await
            {
                Err(GitError::CommandFailed { code: Some(1), .. }) => return Ok(candidate),
                Ok(_) => {}
                Err(_) => return Err(GitError::FetchFailed),
            }
        }
        Err(GitError::Conflict)
    }

    async fn add_pr_worktree(
        &self,
        cwd: &Path,
        destination: &Path,
        branch: &str,
        temporary: &str,
    ) -> Result<Worktree> {
        let head = self
            .inner
            .runner
            .run(
                cwd,
                "change-request head",
                args(&["rev-parse", "--verify", &format!("{temporary}^{{commit}}")]),
            )
            .await
            .map_err(|_| GitError::FetchFailed)?;
        let head = std::str::from_utf8(&head)
            .map_err(|_| GitError::FetchFailed)?
            .trim();
        if !matches!(head.len(), 40 | 64) || !head.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(GitError::FetchFailed);
        }
        // Reserve with an expected absent value. A branch created outside this
        // service between lookup and add must never be deleted by our rollback.
        self.inner
            .runner
            .run(
                cwd,
                "PR branch reservation",
                args(&[
                    "update-ref",
                    &format!("refs/heads/{branch}"),
                    head,
                    &"0".repeat(head.len()),
                ]),
            )
            .await
            .map_err(|_| GitError::Conflict)?;
        if let Err(error) = tokio::fs::create_dir(destination).await {
            self.delete_unused_branch(cwd, &format!("refs/heads/{branch}"), head)
                .await?;
            return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
                GitError::Conflict
            } else {
                GitError::FetchFailed
            });
        }
        let mut command = args(&["worktree", "add", "--"]);
        command.push(destination.as_os_str().into());
        command.push(branch.into());
        let added = self.inner.runner.run(cwd, "PR worktree add", command).await;
        let verified = match added {
            Ok(_) => self.inner.fresh_worktrees(cwd).await.and_then(|trees| {
                trees
                    .into_iter()
                    .find(|tree| {
                        tree.path == destination
                            && tree.head.as_deref() == Some(head)
                            && tree.branch.as_deref() == Some(&format!("refs/heads/{branch}"))
                    })
                    .ok_or(GitError::FetchFailed)
            }),
            Err(GitError::Timeout { .. }) => Err(GitError::Timeout {
                operation: "PR worktree add",
            }),
            Err(GitError::OutputLimit { .. }) => Err(GitError::OutputLimit {
                operation: "PR worktree add",
            }),
            Err(_) => Err(GitError::FetchFailed),
        };
        if verified.is_err() {
            self.cleanup_pr_add(cwd, destination, branch, Some(head))
                .await?;
        }
        verified
    }

    async fn cleanup_pr_add(
        &self,
        cwd: &Path,
        destination: &Path,
        branch: &str,
        head: Option<&str>,
    ) -> Result<()> {
        let trees = self
            .inner
            .fresh_worktrees(cwd)
            .await
            .map_err(|_| GitError::RollbackFailed)?;
        // An external move can leave our branch checked out elsewhere. A
        // different named checkout at the old path is no longer ours either.
        // Comparing only the commit before deleting the ref misses both cases.
        let reserved = format!("refs/heads/{branch}");
        if trees.iter().any(|tree| match &tree.branch {
            Some(current) if tree.path == destination => {
                current != &reserved || tree.head.as_deref() != head
            }
            Some(current) => current == &reserved,
            None => false,
        }) {
            return Err(GitError::RollbackFailed);
        }
        if let Some(tree) = trees.iter().find(|tree| tree.path == destination) {
            // A detached checkout may have moved back in the fetched history,
            // or it may be the only reference to another writer's new commit.
            if tree.detached && tree.head.as_deref() != head {
                let (Some(tip), Some(fetched)) = (tree.head.as_deref(), head) else {
                    return Err(GitError::RollbackFailed);
                };
                self.inner
                    .runner
                    .run(
                        cwd,
                        "PR rollback ancestry",
                        args(&[
                            "--no-replace-objects",
                            "merge-base",
                            "--is-ancestor",
                            "--",
                            tip,
                            fetched,
                        ]),
                    )
                    .await
                    .map_err(|_| GitError::RollbackFailed)?;
            }
            // Leave Git's dirty/locked checkout protection in force even when
            // another writer arrives after the registry snapshot.
            let mut command = args(&["worktree", "remove", "--"]);
            command.push(destination.as_os_str().into());
            self.inner
                .runner
                .run(cwd, "failed PR worktree cleanup", command)
                .await
                .map_err(|_| GitError::RollbackFailed)?;
        } else {
            // Unregistered files cannot be attributed to our failed add.
            match tokio::fs::remove_dir(destination).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(GitError::RollbackFailed),
            }
        }
        if let Some(head) = head {
            self.delete_unused_branch(cwd, &reserved, head).await?;
        }
        Ok(())
    }
}

fn redact_pr_error(error: GitError) -> GitError {
    match error {
        GitError::CommandFailed { .. } | GitError::Io { .. } | GitError::Parse { .. } => {
            GitError::FetchFailed
        }
        other => other,
    }
}

fn cloud_forge(remote: &str) -> Option<ChangeRequestForge> {
    let authority = if let Some((_, rest)) = remote.split_once("://") {
        rest.split('/').next()?
    } else {
        remote.split_once(':')?.0
    };
    let host = authority
        .rsplit('@')
        .next()?
        .split(':')
        .next()?
        .to_ascii_lowercase();
    match host.as_str() {
        "github.com" => Some(ChangeRequestForge::Github),
        "gitlab.com" => Some(ChangeRequestForge::Gitlab),
        "gitea.com" => Some(ChangeRequestForge::Gitea),
        "codeberg.org" => Some(ChangeRequestForge::Codeberg),
        _ => None,
    }
}
