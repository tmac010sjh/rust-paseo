use std::{path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};

/// Resource limits apply to all clones of a service. Queue time is not command time.
#[derive(Debug, Clone)]
pub struct GitServiceOptions {
    pub max_concurrency: usize,
    pub cache_ttl: Duration,
    pub error_ttl: Duration,
    /// Capacity of each of the result and path-resolution caches.
    pub max_cache_entries: usize,
    pub command_timeout: Duration,
    /// Limit for each of stdout and stderr, including commands which fail.
    pub max_output_bytes: usize,
    pub git_program: PathBuf,
}

impl Default for GitServiceOptions {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            // Background checkout observations use event-driven invalidation
            // and a 5s minimum poll interval. Keep successful snapshots warm
            // across that interval while preserving prompt explicit refreshes.
            cache_ttl: Duration::from_secs(5),
            error_ttl: Duration::from_millis(100),
            max_cache_entries: 512,
            command_timeout: Duration::from_secs(30),
            max_output_bytes: 4 * 1024 * 1024,
            // Prefer the system executable on Linux: PATH entries may be shell
            // launchers which spawn several helpers before Git even starts.
            // Callers can explicitly select a different installation.
            git_program: if cfg!(target_os = "linux")
                && std::path::Path::new("/usr/bin/git").is_file()
            {
                "/usr/bin/git".into()
            } else {
                "git".into()
            },
        }
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum GitError {
    #[error("invalid Git service configuration: {0}")]
    Configuration(&'static str),
    #[error("{operation}: {message}")]
    Io {
        operation: &'static str,
        message: String,
    },
    #[error("git {operation} failed (exit {code:?}): {stderr}")]
    CommandFailed {
        operation: &'static str,
        code: Option<i32>,
        stderr: String,
    },
    #[error("git {operation} exceeded its execution deadline")]
    Timeout { operation: &'static str },
    #[error("git {operation} exceeded the output limit")]
    OutputLimit { operation: &'static str },
    #[error("invalid git {operation} output: {message}")]
    Parse {
        operation: &'static str,
        message: String,
    },
    #[error("not a supported working-tree repository: {0}")]
    NotWorkingTree(PathBuf),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("Git cache admission is full of pending requests; retry later")]
    Overloaded,
    #[error("change-request fetch failed")]
    FetchFailed,
    #[error("checkout source forge does not match the repository")]
    ForgeMismatch,
    #[error("worktree path or branch already exists")]
    Conflict,
    #[error("worktree rollback failed; manual reconciliation required")]
    RollbackFailed,
    #[error("shared Git worker stopped before producing a result")]
    WorkerStopped,
}

pub type Result<T> = std::result::Result<T, GitError>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Repository {
    pub root: PathBuf,
    pub git_dir: PathBuf,
    pub common_dir: PathBuf,
    pub is_linked_worktree: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Branch {
    pub name: String,
    pub reference: String,
    pub head: String,
    pub is_remote: bool,
    pub is_current: bool,
    pub upstream: Option<String>,
}

/// One fully qualified head or remote-tracking ref, before suggestion folding.
#[derive(Debug)]
pub struct BranchRef {
    pub reference: String,
    pub head: String,
    pub committer_date: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Worktree {
    pub path: PathBuf,
    pub head: Option<String>,
    /// Full reference, e.g. refs/heads/main. None for detached or bare trees.
    pub branch: Option<String>,
    pub detached: bool,
    pub bare: bool,
    pub locked: Option<String>,
    pub prunable: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorktreeCheckout {
    NewBranch {
        name: String,
        start_point: Option<String>,
    },
    ExistingBranch {
        name: String,
    },
    Detached {
        revision: Option<String>,
    },
}

/// The forge adapters whose synthetic change-request refs were verified against
/// Node v0.18.2. No metadata API or remote host probing is performed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeRequestForge {
    Github,
    Gitlab,
    Gitea,
    Forgejo,
    Codeberg,
}

impl ChangeRequestForge {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "github" => Some(Self::Github),
            "gitlab" => Some(Self::Gitlab),
            "gitea" => Some(Self::Gitea),
            "forgejo" => Some(Self::Forgejo),
            "codeberg" => Some(Self::Codeberg),
            _ => None,
        }
    }
}

/// Explicit, bounded Git-ref checkout profile. The local branch name is never
/// inferred from API metadata. Checkout can allocate a numeric suffix; branch-off
/// must fail if the caller's branch already exists.
#[derive(Debug, Clone)]
pub struct ChangeRequestCheckout {
    pub number: u64,
    pub forge: Option<ChangeRequestForge>,
    pub branch_name: String,
    pub unique_branch: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DiffTarget {
    /// Unstaged tracked changes relative to the index.
    WorkingTree,
    /// Staged changes, also valid before the first commit.
    Index,
    /// All tracked changes relative to HEAD. Requires an existing commit.
    Head,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StatusKind {
    Tracked,
    Renamed,
    Unmerged,
    Untracked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusEntry {
    pub path: PathBuf,
    pub original_path: Option<PathBuf>,
    pub index_status: char,
    pub worktree_status: char,
    pub kind: StatusKind,
    /// The porcelain v2 submodule state (e.g. N... or S.M.).
    pub submodule: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub branch: Option<String>,
    pub head: Option<String>,
    pub detached: bool,
    pub upstream: Option<String>,
    pub ahead: u64,
    pub behind: u64,
    pub entries: Vec<StatusEntry>,
}

impl Status {
    pub fn is_dirty(&self) -> bool {
        !self.entries.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffEntry {
    pub path: PathBuf,
    pub original_path: Option<PathBuf>,
    /// Binary file line counts are unknown, rather than zero.
    pub additions: Option<u64>,
    pub deletions: Option<u64>,
}

impl DiffEntry {
    pub fn is_binary(&self) -> bool {
        self.additions.is_none()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffSummary {
    pub additions: u64,
    pub deletions: u64,
    pub binary_files: usize,
    pub files: Vec<DiffEntry>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GitMetrics {
    pub cache_hits: u64,
    pub singleflight_joins: u64,
    pub read_loads: u64,
    pub git_commands: u64,
    pub active_commands: usize,
    pub peak_commands: usize,
    pub cache_entries: usize,
    pub path_resolutions: u64,
    pub path_cache_entries: usize,
}
