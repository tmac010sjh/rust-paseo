//! Bounded asynchronous local Git service.
//!
//! Clone one [`GitService`] across daemon handlers. Reads share both in-flight
//! work and short-lived results, including failures. The service runs no watcher
//! and performs network fetch only for explicit change-request worktree creation. Git is a local subprocess backend, not a
//! blocking operation on the Tokio executor. See `docs/prd/rust-paseo-core.md` W1.4.

mod cache;
mod change_request;
mod managed;
mod parse;
mod runner;
mod stash;
mod stash_save;
mod types;

pub use managed::ManagedWorktree;
pub use stash::StashEntry;
pub use types::*;
pub const GIT_MODULE: &str = "paseo-git";

use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use tokio::sync::Mutex;

use cache::{Cache, Completed, Key, Lookup, Operation, Value};
use runner::{Runner, io_error};

struct Inner {
    runner: Runner,
    cache: Cache,
    resolutions: Cache,
    mutations: Vec<Mutex<()>>,
}

#[derive(Clone)]
pub struct GitService {
    inner: Arc<Inner>,
}

impl Default for GitService {
    fn default() -> Self {
        Self::new(GitServiceOptions::default()).expect("default Git options are valid")
    }
}

impl GitService {
    pub fn new(options: GitServiceOptions) -> Result<Self> {
        if options.max_concurrency == 0
            || options.max_concurrency > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(GitError::Configuration("invalid max_concurrency"));
        }
        if options.max_cache_entries == 0 {
            return Err(GitError::Configuration(
                "max_cache_entries must be positive",
            ));
        }
        if options.command_timeout.is_zero() {
            return Err(GitError::Configuration("command_timeout must be positive"));
        }
        if options.max_output_bytes == 0 || options.max_output_bytes == usize::MAX {
            return Err(GitError::Configuration("invalid max_output_bytes"));
        }
        if Instant::now().checked_add(options.cache_ttl).is_none()
            || Instant::now().checked_add(options.error_ttl).is_none()
        {
            return Err(GitError::Configuration("TTL exceeds clock range"));
        }
        if options.git_program.as_os_str().is_empty() {
            return Err(GitError::Configuration("git_program is empty"));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                cache: Cache::new(options.max_cache_entries),
                resolutions: Cache::new(options.max_cache_entries),
                runner: Runner::new(options),
                mutations: (0..32).map(|_| Mutex::new(())).collect(),
            }),
        })
    }

    pub async fn probe(&self, cwd: impl AsRef<Path>) -> Result<Arc<Repository>> {
        match self.read(cwd.as_ref(), Operation::Probe).await? {
            Value::Repository(v) => Ok(v),
            _ => unreachable!(),
        }
    }

    pub async fn current_branch(&self, cwd: impl AsRef<Path>) -> Result<Option<String>> {
        match self.read(cwd.as_ref(), Operation::HeadBranch).await? {
            Value::HeadBranch(branch) => Ok(branch),
            _ => unreachable!(),
        }
    }

    pub async fn branches(&self, cwd: impl AsRef<Path>) -> Result<Arc<Vec<Branch>>> {
        match self.read(cwd.as_ref(), Operation::Branches).await? {
            Value::Branches(v) => Ok(v),
            _ => unreachable!(),
        }
    }

    /// Fresh suggestion snapshot: local heads plus origin (or all remotes).
    /// Unlike `branches`, an external update from a sibling tree must be visible
    /// to the very next request, even if an earlier Git process is still exiting.
    pub async fn branch_refs(
        &self,
        cwd: impl AsRef<Path>,
        all_remotes: bool,
    ) -> Result<Arc<Vec<BranchRef>>> {
        match self
            .read(cwd.as_ref(), Operation::BranchRefs { all_remotes })
            .await?
        {
            Value::BranchRefs(v) => Ok(v),
            _ => unreachable!(),
        }
    }

    /// Validate cached registrations and HEADs, including changes made through
    /// another tree. Concurrent callers at the same root share that check.
    pub async fn list_worktrees(&self, cwd: impl AsRef<Path>) -> Result<Arc<Vec<Worktree>>> {
        match self.read(cwd.as_ref(), Operation::Worktrees).await? {
            Value::Worktrees(v) => Ok(v),
            _ => unreachable!(),
        }
    }

    pub async fn status(&self, cwd: impl AsRef<Path>) -> Result<Arc<Status>> {
        match self.read(cwd.as_ref(), Operation::Status).await? {
            Value::Status(v) => Ok(v),
            _ => unreachable!(),
        }
    }

    /// Summarizes tracked changes. Untracked files are available through status.
    /// DiffTarget::Head requires a commit; Index works in an unborn repository.
    pub async fn diff_summary(
        &self,
        cwd: impl AsRef<Path>,
        target: DiffTarget,
    ) -> Result<Arc<DiffSummary>> {
        match self.read(cwd.as_ref(), Operation::Diff(target)).await? {
            Value::Diff(v) => Ok(v),
            _ => unreachable!(),
        }
    }

    /// Notify after an external edit. Invalidates every read type for this tree,
    /// including in-flight snapshots. TTL is the fallback when no event is sent.
    pub async fn invalidate(&self, cwd: impl AsRef<Path>) -> Result<()> {
        let input = absolute_input(cwd.as_ref())?;
        self.inner.resolutions.invalidate(&[input]);
        let root = normalize_worktree(cwd.as_ref()).await?;
        self.inner.invalidate(&[root]);
        Ok(())
    }

    /// Validate a worktree plan before the caller allocates owned resources.
    pub fn validate_worktree_checkout(checkout: &WorktreeCheckout) -> Result<()> {
        validate_checkout(checkout)
    }

    /// Creates only at a new path whose parent exists. Never resets an existing
    /// branch or overwrites an existing directory. Writes finish even if the
    /// caller disconnects, so cache invalidation cannot be skipped on cancellation.
    pub async fn create_worktree(
        &self,
        cwd: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        checkout: WorktreeCheckout,
    ) -> Result<Worktree> {
        validate_checkout(&checkout)?;
        let repo = self.probe(cwd).await?;
        let destination = new_destination(destination.as_ref()).await?;
        let this = self.clone();
        tokio::spawn(async move { this.create_inner(repo, destination, checkout).await })
            .await
            .map_err(|_| GitError::WorkerStopped)?
    }

    /// Removes a registered linked worktree and keeps its branch. Git refuses
    /// dirty or locked worktrees; there is deliberately no force flag.
    pub async fn archive_worktree(
        &self,
        cwd: impl AsRef<Path>,
        target: impl AsRef<Path>,
    ) -> Result<()> {
        let repo = self.probe(cwd).await?;
        let target = tokio::fs::canonicalize(target)
            .await
            .map_err(|e| io_error("archive path", e))?;
        let this = self.clone();
        tokio::spawn(async move { this.archive_inner(repo, target).await })
            .await
            .map_err(|_| GitError::WorkerStopped)?
    }

    pub fn metrics(&self) -> GitMetrics {
        let c = &self.inner.runner.counters;
        GitMetrics {
            cache_hits: c.hits.load(Ordering::Relaxed),
            singleflight_joins: c.joins.load(Ordering::Relaxed),
            read_loads: c.loads.load(Ordering::Relaxed),
            git_commands: c.commands.load(Ordering::Relaxed),
            active_commands: c.active.load(Ordering::Relaxed),
            peak_commands: c.peak.load(Ordering::Relaxed),
            cache_entries: self.inner.cache.len(),
            path_resolutions: c.path_resolutions.load(Ordering::Relaxed),
            path_cache_entries: self.inner.resolutions.len(),
        }
    }

    async fn read(&self, cwd: &Path, operation: Operation) -> Result<Value> {
        let resolved = self
            .cached(
                Key {
                    cwd: absolute_input(cwd)?,
                    operation: Operation::Resolve,
                },
                &self.inner.resolutions,
                false,
            )
            .await?;
        let Value::Path(root) = resolved else {
            unreachable!()
        };
        self.cached(
            Key {
                cwd: root.as_ref().clone(),
                operation,
            },
            &self.inner.cache,
            true,
        )
        .await
    }

    async fn cached(&self, key: Key, cache: &Cache, count: bool) -> Result<Value> {
        let receiver = match cache.lookup(key.clone()).await? {
            Lookup::Ready(result) => {
                if count {
                    self.inner
                        .runner
                        .counters
                        .hits
                        .fetch_add(1, Ordering::Relaxed);
                }
                return result;
            }
            Lookup::Wait(receiver) => {
                if count {
                    self.inner
                        .runner
                        .counters
                        .joins
                        .fetch_add(1, Ordering::Relaxed);
                }
                receiver
            }
            Lookup::Missing(sender, error) => {
                let runner = &self.inner.runner;
                runner
                    .counters
                    .path_resolutions
                    .fetch_add(1, Ordering::Relaxed);
                sender.send_replace(Some(Completed {
                    result: Err(error.clone()),
                    expires: Instant::now() + runner.options.error_ttl,
                }));
                return Err(error);
            }
            Lookup::Start(sender, receiver, check) => {
                let inner = self.inner.clone();
                // The supervisor owns both validation and reload. Dropping the
                // initiating future cannot strand peers or cancel their read.
                tokio::spawn(async move {
                    let counters = &inner.runner.counters;
                    if let Some(check) = check
                        && let Some(done) = check.validate(&inner.cache).await
                    {
                        counters.hits.fetch_add(1, Ordering::Relaxed);
                        sender.send_replace(Some(done));
                        return;
                    }
                    if count {
                        counters.loads.fetch_add(1, Ordering::Relaxed);
                    }
                    let options = inner.runner.options.clone();
                    let flight = matches!(key.operation, Operation::BranchRefs { .. })
                        .then(|| sender.clone());
                    let worker = tokio::spawn(async move {
                        if let Some(flight) = flight {
                            inner.cache.seal_branch_read(&key, &flight);
                        }
                        inner.execute(key).await
                    });
                    let result = worker.await.unwrap_or(Err(GitError::WorkerStopped));
                    let ttl = if result.is_ok() {
                        options.cache_ttl
                    } else {
                        options.error_ttl
                    };
                    sender.send_replace(Some(Completed {
                        result,
                        expires: Instant::now() + ttl,
                    }));
                });
                receiver
            }
        };
        cache::receive(receiver).await
    }

    async fn create_inner(
        &self,
        repo: Arc<Repository>,
        destination: PathBuf,
        checkout: WorktreeCheckout,
    ) -> Result<Worktree> {
        let _lock = self.inner.mutations
            [cache::mutation_shard(&repo.common_dir, self.inner.mutations.len())]
        .lock()
        .await;
        let trees = self.inner.fresh_worktrees(&repo.root).await?;
        let mut roots: Vec<_> = trees.iter().map(|t| t.path.clone()).collect();
        roots.push(destination.clone());
        let _invalidate = Invalidation::new(self.inner.clone(), roots);
        let expected_branch = match &checkout {
            WorktreeCheckout::NewBranch { name, .. }
            | WorktreeCheckout::ExistingBranch { name } => Some(format!("refs/heads/{name}")),
            WorktreeCheckout::Detached { .. } => None,
        };
        let mut command = args(&["worktree", "add"]);
        let revision = match checkout {
            WorktreeCheckout::NewBranch { name, start_point } => {
                command.extend([OsString::from("-b"), name.into()]);
                start_point
            }
            WorktreeCheckout::ExistingBranch { name } => Some(name),
            WorktreeCheckout::Detached { revision } => {
                command.push("--detach".into());
                revision
            }
        };
        command.extend([OsString::from("--"), destination.as_os_str().into()]);
        if let Some(revision) = revision {
            command.push(revision.into());
        }
        self.inner
            .runner
            .run(&repo.root, "worktree add", command)
            .await?;
        let tree = self
            .inner
            .fresh_worktrees(&repo.root)
            .await?
            .into_iter()
            .find(|t| t.path == destination)
            .ok_or_else(|| GitError::Parse {
                operation: "worktree add",
                message: "created worktree missing from registry".into(),
            })?;
        // An external writer can move the checkout and reuse its path, even at
        // the same commit. Never publish or roll back the other writer's tree.
        if tree.detached != expected_branch.is_none() || tree.branch != expected_branch {
            return Err(GitError::Conflict);
        }
        Ok(tree)
    }

    async fn archive_inner(&self, repo: Arc<Repository>, target: PathBuf) -> Result<()> {
        let _lock = self.inner.mutations
            [cache::mutation_shard(&repo.common_dir, self.inner.mutations.len())]
        .lock()
        .await;
        let trees = self.inner.fresh_worktrees(&repo.root).await?;
        let tree = trees.iter().find(|t| t.path == target).ok_or_else(|| {
            GitError::InvalidInput("archive target is not a registered worktree".into())
        })?;
        let main = &trees[0]; // Git's porcelain format always lists the main tree first.
        if tree.path == main.path || tree.bare {
            return Err(GitError::InvalidInput(
                "cannot archive the main worktree".into(),
            ));
        }
        if tree.locked.is_some() {
            return Err(GitError::InvalidInput(
                "cannot archive a locked worktree".into(),
            ));
        }
        let _invalidate = Invalidation::new(
            self.inner.clone(),
            trees.iter().map(|t| t.path.clone()).collect(),
        );
        let mut command = args(&["worktree", "remove", "--"]);
        command.push(target.into_os_string());
        self.inner
            .runner
            .run(&main.path, "worktree remove", command)
            .await?;
        Ok(())
    }
}

impl Inner {
    fn invalidate(&self, roots: &[PathBuf]) {
        self.cache.invalidate(roots);
        self.resolutions.invalidate(roots);
    }

    async fn fresh_worktrees(&self, cwd: &Path) -> Result<Vec<Worktree>> {
        parse::worktrees(
            &self
                .runner
                .run(
                    cwd,
                    "worktrees",
                    args(&["worktree", "list", "--porcelain", "-z"]),
                )
                .await?,
        )
    }

    async fn execute(&self, key: Key) -> Result<Value> {
        let cwd = &key.cwd;
        match key.operation {
            Operation::Resolve => {
                self.runner
                    .counters
                    .path_resolutions
                    .fetch_add(1, Ordering::Relaxed);
                Ok(Value::Path(Arc::new(normalize_worktree(cwd).await?)))
            }
            Operation::Probe => {
                // A single path output avoids newline ambiguity in repository
                // names. Other reads do not need a preliminary Git probe.
                let output = self
                    .runner
                    .run(
                        cwd,
                        "probe",
                        args(&["rev-parse", "--is-inside-work-tree", "--absolute-git-dir"]),
                    )
                    .await?;
                let Some(path) = output.strip_prefix(b"true\n") else {
                    return Err(GitError::NotWorkingTree(cwd.clone()));
                };
                let git_dir = parse::line_path("probe", path)?;
                let git_dir = tokio::fs::canonicalize(git_dir)
                    .await
                    .map_err(|e| io_error("probe git directory", e))?;
                // Git defines a linked worktree's common directory via this
                // small relative/absolute path file. Reading it avoids a second
                // Git process, while preserving newline-containing paths.
                let common_dir = match tokio::fs::File::open(git_dir.join("commondir")).await {
                    Ok(file) => {
                        let bytes =
                            runner::read_limited(file, 64 * 1024, "probe commondir").await?;
                        let bytes = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
                        git_dir.join(parse::path("probe commondir", bytes)?)
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => git_dir.clone(),
                    Err(e) => return Err(io_error("probe commondir", e)),
                };
                let common_dir = tokio::fs::canonicalize(common_dir)
                    .await
                    .map_err(|e| io_error("probe common directory", e))?;
                Ok(Value::Repository(Arc::new(Repository {
                    root: cwd.clone(),
                    is_linked_worktree: git_dir != common_dir,
                    git_dir,
                    common_dir,
                })))
            }
            Operation::HeadBranch => {
                match self
                    .runner
                    .run(
                        cwd,
                        "head branch",
                        args(&["symbolic-ref", "--quiet", "--short", "HEAD"]),
                    )
                    .await
                {
                    Ok(output) => Ok(Value::HeadBranch(Some(parse::head_branch(&output)?))),
                    Err(GitError::CommandFailed { code: Some(1), .. }) => {
                        Ok(Value::HeadBranch(None))
                    }
                    Err(error) => Err(error),
                }
            }
            Operation::Branches => {
                let output = self
                    .runner
                    .run(
                        cwd,
                        "branches",
                        args(&[
                            "for-each-ref",
                            "--sort=refname",
                            "--format=%(refname)%00%(objectname)%00%(HEAD)%00%(upstream)",
                            "refs/heads/",
                            "refs/remotes/",
                        ]),
                    )
                    .await?;
                Ok(Value::Branches(Arc::new(parse::branches(&output)?)))
            }
            Operation::BranchRefs { all_remotes } => {
                let remotes = if all_remotes {
                    "refs/remotes/"
                } else {
                    "refs/remotes/origin/"
                };
                let output = self
                    .runner
                    .run(
                        cwd,
                        "branch refs",
                        args(&[
                            "--no-lazy-fetch",
                            "for-each-ref",
                            "--sort=-committerdate",
                            "--format=%(refname)%00%(committerdate:unix)%00%(objectname)",
                            "refs/heads/",
                            remotes,
                        ]),
                    )
                    .await?;
                Ok(Value::BranchRefs(Arc::new(parse::branch_refs(&output)?)))
            }
            Operation::Worktrees => {
                Ok(Value::Worktrees(Arc::new(self.fresh_worktrees(cwd).await?)))
            }
            Operation::Status => {
                let output = self
                    .runner
                    .run(
                        cwd,
                        "status",
                        args(&[
                            "-c",
                            "status.relativePaths=false",
                            "status",
                            "--porcelain=v2",
                            "--branch",
                            "-z",
                            "--untracked-files=all",
                            "--ignore-submodules=none",
                            "--renames",
                        ]),
                    )
                    .await?;
                Ok(Value::Status(Arc::new(parse::status(&output)?)))
            }
            Operation::Diff(target) => {
                let mut command = args(&[
                    "diff",
                    "--numstat",
                    "-z",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--find-renames",
                    "--ignore-submodules=none",
                ]);
                match target {
                    DiffTarget::WorkingTree => {}
                    DiffTarget::Index => command.push("--cached".into()),
                    DiffTarget::Head => command.push("HEAD".into()),
                }
                command.push("--".into());
                Ok(Value::Diff(Arc::new(self.runner.diff(cwd, command).await?)))
            }
        }
    }
}

struct Invalidation {
    inner: Arc<Inner>,
    roots: Vec<PathBuf>,
}
impl Invalidation {
    fn new(inner: Arc<Inner>, roots: Vec<PathBuf>) -> Self {
        inner.invalidate(&roots);
        Self { inner, roots }
    }
}
impl Drop for Invalidation {
    fn drop(&mut self) {
        self.inner.invalidate(&self.roots);
    }
}

fn args(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

fn absolute_input(path: &Path) -> Result<PathBuf> {
    std::path::absolute(path).map_err(|e| io_error("absolute working directory", e))
}

async fn normalize_worktree(path: &Path) -> Result<PathBuf> {
    let canonical = tokio::fs::canonicalize(path)
        .await
        .map_err(|e| io_error("resolve working directory", e))?;
    if !tokio::fs::metadata(&canonical)
        .await
        .map_err(|e| io_error("working directory", e))?
        .is_dir()
    {
        return Err(GitError::InvalidInput(
            "working directory must be a directory".into(),
        ));
    }
    // Filesystem discovery only: a cold status burst still runs exactly one Git
    // command. Git validates the selected repository, including malformed .git.
    for ancestor in canonical.ancestors() {
        match tokio::fs::symlink_metadata(ancestor.join(".git")).await {
            Ok(_) => return Ok(ancestor.into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_error("discover working tree", e)),
        }
    }
    Err(GitError::NotWorkingTree(canonical))
}

async fn new_destination(path: &Path) -> Result<PathBuf> {
    let name = path
        .file_name()
        .filter(|n| *n != OsStr::new(".") && *n != OsStr::new(".."))
        .ok_or_else(|| GitError::InvalidInput("destination needs a directory name".into()))?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = tokio::fs::canonicalize(parent)
        .await
        .map_err(|e| io_error("destination parent", e))?;
    let destination = parent.join(name);
    match tokio::fs::symlink_metadata(&destination).await {
        Ok(_) => Err(GitError::InvalidInput("destination already exists".into())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(destination),
        Err(e) => Err(io_error("destination", e)),
    }
}

fn validate_checkout(checkout: &WorktreeCheckout) -> Result<()> {
    let validate_ref = |s: &str| -> Result<()> {
        if s.is_empty() || s.starts_with('-') || s.contains('\0') {
            Err(GitError::InvalidInput(
                "empty or option-like revision".into(),
            ))
        } else {
            Ok(())
        }
    };
    let validate_branch = |name: &str| -> Result<()> {
        validate_ref(name)?;
        if name == "HEAD"
            || name == "@"
            || name.contains("..")
            || name.contains("@{")
            || name
                .bytes()
                .any(|b| b <= b' ' || b == 127 || b"~^:?*[\\".contains(&b))
            || name.split('/').any(|part| {
                part.is_empty()
                    || part.starts_with('.')
                    || part.ends_with('.')
                    || part.ends_with(".lock")
            })
        {
            return Err(GitError::InvalidInput("invalid branch name".into()));
        }
        Ok(())
    };
    match checkout {
        WorktreeCheckout::NewBranch { name, start_point } => {
            validate_branch(name)?;
            if let Some(r) = start_point {
                validate_ref(r)?;
            }
        }
        WorktreeCheckout::ExistingBranch { name } => validate_branch(name)?,
        WorktreeCheckout::Detached { revision } => {
            if let Some(r) = revision {
                validate_ref(r)?;
            }
        }
    }
    Ok(())
}
