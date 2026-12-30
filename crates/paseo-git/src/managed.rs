//! Repository-scoped, read-only equivalent of v0.21's listPaseoWorktrees.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::fs;

use crate::{
    GitError, GitService, Result, absolute_input, args, io_error, normalize_worktree, parse, runner,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedWorktree {
    pub worktree_path: PathBuf,
    /// UTC ISO 8601, at JavaScript Date precision.
    pub created_at: String,
    /// Short local name, or None for a detached HEAD.
    pub branch_name: Option<String>,
    pub head: Option<String>,
}

impl GitService {
    /// List only this repository's registered Paseo worktrees. The caller supplies
    /// the Paseo home; neither the environment nor a default home is consulted.
    pub async fn list_managed_worktrees(
        &self,
        cwd: impl AsRef<Path>,
        paseo_home: impl AsRef<Path>,
    ) -> Result<Vec<ManagedWorktree>> {
        if paseo_home.as_ref().as_os_str().is_empty() {
            return Err(GitError::InvalidInput("missing Paseo home".into()));
        }
        let home = absolute_input(paseo_home.as_ref())?;
        // Both registrations and markers can change outside this service. Don't
        // reuse a cached checkout path, probe or worktree list across requests.
        let cwd = normalize_worktree(cwd.as_ref()).await?;
        let output = self
            .inner
            .runner
            .run(
                &cwd,
                "managed common directory",
                args(&["rev-parse", "--git-common-dir"]),
            )
            .await?;
        let common =
            fs::canonicalize(cwd.join(parse::line_path("managed common directory", &output)?))
                .await
                .map_err(|e| io_error("managed common directory", e))?;
        let main = if common.file_name().is_some_and(|name| name == ".git") {
            common.parent().unwrap_or(&common)
        } else {
            &common
        };
        let root = home.join("worktrees").join(project_hash(main));
        let real_root = fs::canonicalize(&root).await.ok();
        let mut seen = HashSet::new();
        let mut rows = Vec::new();
        // Inspect foreign paths sequentially, without a Git subprocess per tree.
        for tree in self.inner.fresh_worktrees(&cwd).await? {
            // A deleted directory may still be registered. Unlike the checkout
            // list, the managed list retains such root-owned entries until prune.
            let path = fs::canonicalize(&tree.path).await.unwrap_or(tree.path);
            let inside =
                path.starts_with(&root) || real_root.as_ref().is_some_and(|r| path.starts_with(r));
            if !inside && (path == main || !has_metadata(&path).await) {
                continue;
            }
            if seen.insert(path.clone()) {
                rows.push(ManagedWorktree {
                    created_at: created_at(&path).await,
                    worktree_path: path,
                    branch_name: tree
                        .branch
                        .map(|name| match name.strip_prefix("refs/heads/") {
                            Some(short) => short.to_owned(),
                            None => name,
                        }),
                    head: tree.head,
                });
            }
        }
        Ok(rows)
    }
}

fn project_hash(main: &Path) -> String {
    let digest = Sha256::digest(main.to_string_lossy().as_bytes());
    let number = u64::from_be_bytes(digest[..8].try_into().unwrap());
    // The first eight digits of the zero-padded 13-digit base-36 representation.
    (5..13)
        .rev()
        .map(|power| {
            let digit = (number / 36u64.pow(power)) % 36;
            char::from_digit(digit as u32, 36).unwrap()
        })
        .collect()
}

async fn created_at(path: &Path) -> String {
    let time = fs::metadata(path).await.ok().and_then(|info| {
        if let Ok(birth) = info.created()
            && birth > UNIX_EPOCH
        {
            return Some(DateTime::<Utc>::from(birth));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            DateTime::from_timestamp(info.ctime(), info.ctime_nsec() as u32)
        }
        #[cfg(not(unix))]
        info.modified().ok().map(DateTime::from)
    });
    time.unwrap_or(DateTime::UNIX_EPOCH)
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

// Bound both the .git indirection and the JSON, even if the file grows after stat.
async fn read_regular(path: &Path) -> Option<Vec<u8>> {
    const LIMIT: usize = 64 * 1024;
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK); // Opening a FIFO must not wait for a writer.
    let file = options.open(path).await.ok()?;
    let info = file.metadata().await.ok()?;
    if !info.is_file() || info.len() > LIMIT as u64 {
        return None;
    }
    runner::read_limited(file, LIMIT, "worktree metadata")
        .await
        .ok()
}

async fn metadata(path: &Path) -> Option<Value> {
    let dot_git = path.join(".git");
    let admin = if fs::metadata(&dot_git).await.ok()?.is_dir() {
        dot_git
    } else {
        let contents = read_regular(&dot_git).await?;
        let pointer = contents.strip_prefix(b"gitdir:")?.trim_ascii();
        path.join(parse::path("worktree gitdir", pointer).ok()?)
    };
    let bytes = read_regular(&admin.join("paseo/worktree.json")).await?;
    serde_json::from_slice(&bytes).ok()
}

fn nonempty(value: &Value) -> bool {
    value.as_str().is_some_and(|s| !s.is_empty())
}

fn positive_int(value: &Value) -> bool {
    value
        .as_f64()
        .is_some_and(|n| n > 0.0 && n.fract() == 0.0 && n <= 9_007_199_254_740_991.0)
}

async fn has_metadata(path: &Path) -> bool {
    let Some(m) = metadata(path).await else {
        return false;
    };
    // Match the known fields of the v1/v2 schemas. Unknown keys are ignored;
    // a present but null optional field is not the same as a missing field.
    let version = m["version"].as_f64();
    matches!(version, Some(1.0 | 2.0))
        && nonempty(&m["baseRefName"])
        && m.get("baseRef").is_none_or(nonempty)
        && m.get("worktreeManagerPluginId").is_none_or(nonempty)
        && m.get("changeRequestLookupTarget").is_none_or(|target| {
            nonempty(&target["headRef"])
                && target.get("headRepositoryOwner").is_none_or(nonempty)
                && target.get("changeRequestNumber").is_none_or(positive_int)
                && target.get("localBranchName").is_none_or(nonempty)
        })
        && m.get("untrustedSource").is_none_or(|source| {
            source["kind"] == "change_request"
                && nonempty(&source["forge"])
                && positive_int(&source["number"])
                && nonempty(&source["headRepository"])
        })
        && (version == Some(1.0)
            || (m
                .get("runtime")
                .is_none_or(|runtime| positive_int(&runtime["worktreePort"]))
                && m.get("firstAgentBranchAutoName").is_none_or(|auto| {
                    nonempty(&auto["placeholderBranchName"])
                        && (auto["status"] == "pending"
                            || (auto["status"] == "attempted" && nonempty(&auto["attemptedAt"])))
                })))
}

#[cfg(test)]
#[path = "managed_tests.rs"]
mod tests;
