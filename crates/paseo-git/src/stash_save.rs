use std::path::Path;

use crate::{GitError, GitService, Invalidation, Result, absolute_input, args, cache};

impl GitService {
    /// Save the current worktree's changes (including untracked files) to the
    /// shared stash. `branch` is a message label only. A clean tree succeeds
    /// without adding an entry, just like `git stash push`.
    pub async fn stash_save(&self, cwd: impl AsRef<Path>, branch: Option<&str>) -> Result<()> {
        // JS String.trim includes BOM but not NEXT LINE, unlike Rust's trim.
        let label = branch
            .map(|s| {
                s.trim_matches(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'))
            })
            .filter(|s| !s.is_empty())
            .unwrap_or("unnamed");
        if label.contains('\0') {
            return Err(GitError::InvalidInput("NUL in stash label".into()));
        }
        let message = format!("paseo-auto-stash: {label}");

        // Never clear a previously cached target of a retargeted cwd symlink.
        self.inner
            .resolutions
            .invalidate(&[absolute_input(cwd.as_ref())?]);
        let repo = self.probe(cwd).await?;
        let inner = self.inner.clone();
        tokio::spawn(async move {
            let _lock = inner.mutations
                [cache::mutation_shard(&repo.common_dir, inner.mutations.len())]
            .lock()
            .await;
            let trees = inner.fresh_worktrees(&repo.root).await?;
            if !trees.iter().any(|t| t.path == repo.root && !t.bare) {
                return Err(GitError::NotWorkingTree(repo.root.clone()));
            }
            let _invalidate = Invalidation::new(
                inner.clone(),
                trees.into_iter().map(|tree| tree.path).collect(),
            );
            inner
                .runner
                .run(
                    &repo.root,
                    "stash push",
                    args(&["stash", "push", "--include-untracked", "-m", &message]),
                )
                .await?;
            Ok(())
        })
        .await
        .map_err(|_| GitError::WorkerStopped)?
    }
}
