//! Local checkout operations. The caller owns common_dir and the execution
//! permit through the final cache fence, including after a disconnect.
use super::{GitExecution, MutationError, Repository};
use crate::git_execution::DiffError;

type Result<T = ()> = std::result::Result<T, MutationError>;

async fn git(exec: &GitExecution, repo: &Repository, args: &[&str]) -> Result<Vec<u8>> {
    let args = args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    Ok(exec.command(&repo.root, &args, false).await?)
}

pub(super) async fn pop(exec: &GitExecution, repo: &Repository, index: i64) -> Result {
    if index < 0 {
        return Err(MutationError::Message("Invalid stash index"));
    }
    git(exec, repo, &["stash", "pop", &format!("stash@{{{index}}}")]).await?;
    Ok(())
}

pub(super) async fn commit(
    exec: &GitExecution,
    repo: &Repository,
    message: &str,
    add_all: bool,
) -> Result {
    if message.is_empty() || message.contains('\0') || message.len() > 64 * 1024 {
        return Err(MutationError::Message("A valid commit message is required"));
    }
    if add_all {
        git(exec, repo, &["add", "-A"]).await?;
    }
    git(exec, repo, &["commit", "-m", message]).await?;
    Ok(())
}

// Resolve a full local head, never DWIM a tag, expression, previous branch,
// remote, or a path. Do not treat malformed refs as arguments to switch.
async fn local_head(
    exec: &GitExecution,
    repo: &Repository,
    branch: &str,
) -> Result<(String, String)> {
    if branch.is_empty()
        || branch.starts_with('-')
        || matches!(branch, "HEAD" | "@")
        || branch.len() > 4096
        || branch.contains('\0')
    {
        return Err(MutationError::Message("Invalid local branch"));
    }
    let reference = format!("refs/heads/{branch}");
    git(exec, repo, &["check-ref-format", &reference]).await?;
    let out = exec
        .command(
            &repo.root,
            &[
                "show-ref".into(),
                "--verify".into(),
                "--hash".into(),
                reference.clone(),
            ],
            false,
        )
        .await;
    let out = match out {
        Ok(v) => v,
        Err(DiffError::Failed) => return Err(MutationError::MissingBranch),
        Err(e) => return Err(e.into()),
    };
    let oid = std::str::from_utf8(&out)
        .map_err(|_| MutationError::Failed)?
        .trim();
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(MutationError::Failed);
    }
    Ok((reference, oid.to_owned()))
}

async fn clean(exec: &GitExecution, repo: &Repository) -> Result {
    if !git(
        exec,
        repo,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=normal",
            "--ignore-submodules=none",
        ],
    )
    .await?
    .is_empty()
    {
        return Err(MutationError::Message(
            "Working directory has uncommitted changes.",
        ));
    }
    Ok(())
}

pub(super) async fn switch(
    exec: &GitExecution,
    repo: &Repository,
    branch: &str,
    trees: &[paseo_git::Worktree],
) -> Result {
    let (reference, _) = local_head(exec, repo, branch).await?;
    clean(exec, repo).await?;
    if trees
        .iter()
        .any(|t| t.path != repo.root && t.branch.as_deref() == Some(&reference))
    {
        return Err(MutationError::Message("Branch already used by worktree"));
    }
    git(exec, repo, &["switch", "--no-guess", "--", branch]).await?;
    Ok(())
}

pub(super) async fn merge(
    exec: &GitExecution,
    repo: &Repository,
    base: &str,
    require_clean: bool,
) -> Result {
    if require_clean {
        clean(exec, repo).await?;
    }
    let current = git(exec, repo, &["symbolic-ref", "--quiet", "HEAD"]).await?;
    let (reference, oid) = local_head(exec, repo, base).await.map_err(|e| match e {
        MutationError::MissingBranch => MutationError::Message("Base branch not found"),
        other => other,
    })?;
    let marker = repo.git_dir.join("MERGE_HEAD");
    if tokio::fs::try_exists(&marker)
        .await
        .map_err(|_| MutationError::Failed)?
    {
        return Err(MutationError::Message("Merge already in progress"));
    }
    if current.strip_suffix(b"\n") == Some(reference.as_bytes()) {
        return Ok(());
    }
    // Pin the resolved object. Never auto-stash local edits or start an editor.
    let result = exec.merge_command(&repo.root, &oid).await;
    if matches!(result, Err(DiffError::Failed)) {
        // Only unwind our own conflicted merge, not an earlier MERGE_HEAD,
        // an unrelated merge, a refused overwrite, or a failed commit.
        if let Ok(head) = tokio::fs::read_to_string(&marker).await
            && head.trim() == oid
            && !git(exec, repo, &["ls-files", "-u", "-z"]).await?.is_empty()
        {
            git(exec, repo, &["merge", "--abort"]).await?;
            return Err(MutationError::Conflict);
        }
    }
    if result? {
        return Err(MutationError::Message(
            "Local changes would be overwritten by merge",
        ));
    }
    Ok(())
}
