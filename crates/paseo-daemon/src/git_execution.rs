//! Shared, bounded, cancel-safe patch execution. No Git or filesystem work runs
//! synchronously on a Tokio worker. A detached flight owns admission until its
//! subprocess has exited and been reaped, even when every caller disconnects.
use std::{
    collections::HashMap,
    path::{Component, Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use paseo_git::{GitError, GitService};
use serde_json::{Value, json};
use tokio::{
    io::AsyncReadExt,
    process::Command,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
};

mod commit_rename;

const CAPACITY: usize = 4;
const MAX_FLIGHTS: usize = 64;
const MAX_RAW_BYTES: usize = 1024 * 1024;
// Transport's default frame budget is 64 KiB; reserve space for the envelope,
// cwd, request ID and error. Check structured size, not just raw patch size.
const MAX_STRUCTURED_BYTES: usize = 48 * 1024;
const DEADLINE: Duration = Duration::from_secs(10);

pub type Outcome = std::result::Result<Arc<Vec<Value>>, DiffError>;
type Flight = watch::Receiver<Option<(Instant, Outcome)>>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DiffSpec {
    Checkout {
        mode: String,
        base_ref: Option<String>,
        ignore_whitespace: bool,
    },
    CommitFile {
        sha: String,
        path: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiffError {
    Invalid,
    NotGit,
    RefNotFound,
    Busy,
    TooLarge,
    Timeout,
    Failed,
}

impl DiffError {
    pub(crate) fn payload(self) -> Value {
        let (code, message) = match self {
            Self::Invalid => ("NOT_ALLOWED", "Invalid diff path or comparison"),
            Self::NotGit => ("NOT_GIT_REPO", "Not a Git working tree"),
            Self::RefNotFound => ("UNKNOWN", "Diff reference not found"),
            Self::Busy => ("UNKNOWN", "Git service is busy"),
            Self::TooLarge => ("UNKNOWN", "Diff too large to display"),
            Self::Timeout => ("UNKNOWN", "Git diff timed out"),
            Self::Failed => ("UNKNOWN", "Git diff failed"),
        };
        json!({"code":code,"message":message})
    }
}

struct Inner {
    git: GitService,
    permits: Arc<Semaphore>,
    flights: Mutex<HashMap<(String, DiffSpec), Flight>>,
    renames: commit_rename::RenameCache,
    active: AtomicUsize,
    peak: AtomicUsize,
    loads: AtomicUsize,
    program: PathBuf,
    mutations: crate::git_mutations::GitMutations,
    invalidations: tokio::sync::broadcast::Sender<()>,
    fact_epoch: Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Clone)]
pub struct GitExecution(Arc<Inner>);

impl GitExecution {
    pub fn new(git: GitService) -> Self {
        Self::with_program(git, PathBuf::from("/usr/bin/git"))
    }

    /// Select an explicit local Git executable (also useful for deterministic
    /// subprocess admission tests). Arguments and environment remain sanitized.
    pub fn with_program(git: GitService, program: PathBuf) -> Self {
        Self(Arc::new(Inner {
            git,
            permits: Arc::new(Semaphore::new(CAPACITY)),
            flights: Mutex::new(HashMap::new()),
            renames: commit_rename::RenameCache::default(),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            loads: AtomicUsize::new(0),
            program,
            mutations: crate::git_mutations::GitMutations::default(),
            invalidations: tokio::sync::broadcast::channel(16).0,
            fact_epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }))
    }

    pub(crate) fn mutations(&self) -> &crate::git_mutations::GitMutations {
        &self.0.mutations
    }

    pub(crate) async fn shutdown(&self) {
        self.0.mutations.shutdown().await;
    }

    pub(crate) fn subscribe_invalidations(&self) -> tokio::sync::broadcast::Receiver<()> {
        self.0.invalidations.subscribe()
    }

    pub(crate) fn fact_epoch(&self) -> Arc<std::sync::atomic::AtomicU64> {
        self.0.fact_epoch.clone()
    }

    pub(crate) fn invalidate_diffs(&self, roots: &[PathBuf]) {
        // Synchronous with mutation completion, before the asynchronous wakeup.
        self.0.fact_epoch.fetch_add(1, Ordering::AcqRel);
        let _ = self.0.invalidations.send(());
        // Removing a receiver does not cancel its detached owner. Existing
        // waiters can finish, but its sender cannot republish into this map.
        self.0
            .flights
            .lock()
            .expect("flight lock")
            .retain(|(cwd, _), _| !roots.iter().any(|root| Path::new(cwd) == root));
    }

    pub(crate) fn service(&self) -> &GitService {
        &self.0.git
    }
    pub(crate) async fn permit(&self) -> OwnedSemaphorePermit {
        self.0
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("Git gate stays open")
    }

    /// (active jobs, peak jobs, cache loads), including repository resolution.
    pub fn metrics(&self) -> (usize, usize, usize) {
        (
            self.0.active.load(Ordering::Relaxed),
            self.0.peak.load(Ordering::Relaxed),
            self.0.loads.load(Ordering::Relaxed),
        )
    }

    /// Inspect channel ownership without starting a read or depending on the
    /// short production TTL. A removed flight may finish for existing waiters,
    /// but must never replace the channel installed after invalidation.
    #[cfg(test)]
    pub(crate) fn diff_flight(&self, cwd: &Path, spec: DiffSpec) -> Option<Flight> {
        self.0
            .flights
            .lock()
            .expect("flight lock")
            .get(&(cwd.to_string_lossy().into_owned(), spec))
            .cloned()
    }

    pub async fn read(&self, cwd: &str, spec: DiffSpec) -> Outcome {
        validate(cwd, &spec)?;
        // GitService canonicalizes and Singleflights repository discovery, so
        // requests from two worktree subdirectories share the same diff flight.
        let repository = self.0.git.probe(cwd).await.map_err(map_probe_error)?;
        let cwd = repository.root.to_string_lossy().into_owned();
        let key = (cwd.clone(), spec.clone());
        let mut receiver = {
            let mut flights = self.0.flights.lock().expect("flight lock");
            flights.retain(|_, receiver| {
                receiver
                    .borrow()
                    .as_ref()
                    .is_none_or(|(expires, _)| *expires > Instant::now())
            });
            if let Some(receiver) = flights.get(&key) {
                receiver.clone()
            } else {
                if flights.len() >= MAX_FLIGHTS {
                    return Err(DiffError::Busy);
                }
                let (sender, receiver) = watch::channel(None);
                flights.insert(key, receiver.clone());
                let execution = self.clone();
                let cwd = cwd.clone();
                self.0.loads.fetch_add(1, Ordering::Relaxed);
                // A branch or abbreviated ID can resolve differently on the next
                // read. Share its pending worker but not its completed response.
                let ttl = match &spec {
                    DiffSpec::CommitFile { sha, .. } if !commit_rename::is_full_oid(sha) => {
                        Duration::ZERO
                    }
                    _ => Duration::from_millis(250),
                };
                // Neither the initiating caller nor a waiting peer owns the
                // subprocess future: cancelling either cannot free its permit.
                let worker = tokio::spawn(async move {
                    let _permit = execution.permit().await;
                    let active = execution.0.active.fetch_add(1, Ordering::Relaxed) + 1;
                    execution.0.peak.fetch_max(active, Ordering::Relaxed);
                    let _active = Active(execution.0.clone());
                    execution.execute(&cwd, &spec).await.map(Arc::new)
                });
                tokio::spawn(async move {
                    let outcome = worker.await.unwrap_or(Err(DiffError::Failed));
                    sender.send_replace(Some((Instant::now() + ttl, outcome)));
                });
                receiver
            }
        };
        loop {
            if let Some((_, result)) = receiver.borrow().as_ref() {
                return result.clone();
            }
            receiver.changed().await.map_err(|_| DiffError::Failed)?;
        }
    }

    async fn execute(
        &self,
        cwd: &str,
        spec: &DiffSpec,
    ) -> std::result::Result<Vec<Value>, DiffError> {
        let repo = self.0.git.probe(cwd).await.map_err(|error| match error {
            GitError::NotWorkingTree(_) => DiffError::NotGit,
            GitError::Overloaded => DiffError::Busy,
            _ => DiffError::Failed,
        })?;
        let root = &repo.root;
        let mut args: Vec<String>;
        let mut untracked = false;
        match spec {
            DiffSpec::Checkout {
                mode,
                base_ref,
                ignore_whitespace,
            } => {
                args = vec!["diff".into()];
                let head = self.revision(root, "HEAD").await;
                let base = if mode == "uncommitted" {
                    match head {
                        Ok(head) => head,
                        Err(DiffError::RefNotFound) => self.empty_tree(root).await?,
                        Err(e) => return Err(e),
                    }
                } else {
                    let head = head?;
                    let reference = base_ref.as_deref().unwrap_or("main");
                    let base = self.revision(root, reference).await?;
                    let merge = self
                        .command(root, &["merge-base".into(), base, head.clone()], false)
                        .await?;
                    let merge = std::str::from_utf8(&merge)
                        .map_err(|_| DiffError::Failed)?
                        .trim()
                        .to_owned();
                    if merge.is_empty() {
                        return Err(DiffError::RefNotFound);
                    }
                    if mode == "base" {
                        args.extend([merge, head]);
                        String::new()
                    } else {
                        merge
                    }
                };
                if mode != "base" {
                    args.push(base);
                    untracked = mode == "uncommitted" || mode == "all";
                }
                if *ignore_whitespace {
                    args.push("--ignore-all-space".into());
                }
            }
            DiffSpec::CommitFile { sha, path } => {
                return self.commit_file_diff(root, sha, path).await;
            }
        }
        args.extend(patch_options());
        args.push("--".into());
        let patch = self.command(root, &args, false).await?;
        let mut files = parse_patch(&patch)?;
        if untracked {
            let paths = self
                .command(
                    root,
                    &[
                        "ls-files".into(),
                        "--others".into(),
                        "--exclude-standard".into(),
                        "-z".into(),
                    ],
                    false,
                )
                .await?;
            for path in paths.split(|b| *b == 0).filter(|p| !p.is_empty()) {
                let path = std::str::from_utf8(path).map_err(|_| DiffError::Invalid)?;
                validate_path(path)?;
                if files.len() >= 1024 {
                    return Err(DiffError::TooLarge);
                }
                let mut args = vec!["diff".into(), "--no-index".into()];
                args.extend(patch_options());
                args.extend(["--".into(), "/dev/null".into(), path.into()]);
                files.extend(parse_patch(&self.command(root, &args, true).await?)?);
                check_budget(&files)?;
            }
        }
        files.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
        check_budget(&files)?;
        Ok(files)
    }

    async fn revision(
        &self,
        root: &Path,
        revision: &str,
    ) -> std::result::Result<String, DiffError> {
        let args = vec![
            "rev-parse".into(),
            "--verify".into(),
            "--end-of-options".into(),
            format!("{revision}^{{commit}}"),
        ];
        let bytes = self.command(root, &args, false).await.map_err(|error| {
            if error == DiffError::Failed {
                DiffError::RefNotFound
            } else {
                error
            }
        })?;
        Ok(std::str::from_utf8(&bytes)
            .map_err(|_| DiffError::Failed)?
            .trim()
            .to_owned())
    }

    async fn empty_tree(&self, root: &Path) -> std::result::Result<String, DiffError> {
        // hash-object without -w is read-only, works with SHA-1 and SHA-256 repos.
        let bytes = self
            .command(
                root,
                &[
                    "hash-object".into(),
                    "-t".into(),
                    "tree".into(),
                    "--stdin".into(),
                ],
                false,
            )
            .await?;
        Ok(std::str::from_utf8(&bytes)
            .map_err(|_| DiffError::Failed)?
            .trim()
            .to_owned())
    }

    pub(crate) async fn command(
        &self,
        cwd: &Path,
        args: &[String],
        accept_one: bool,
    ) -> std::result::Result<Vec<u8>, DiffError> {
        self.command_output(cwd, args, accept_one, false)
            .await
            .map(|(out, _)| out)
    }

    /// Return true only for Git's local-edit refusal. Do not expose stderr
    /// (which can include private file names) to a session.
    pub(crate) async fn merge_command(&self, cwd: &Path, oid: &str) -> Result<bool, DiffError> {
        let args = [
            "merge".into(),
            "--no-edit".into(),
            "--no-autostash".into(),
            "--".into(),
            oid.into(),
        ];
        self.command_output(cwd, &args, false, true)
            .await
            .map(|(_, refused)| refused)
    }

    async fn command_output(
        &self,
        cwd: &Path,
        args: &[String],
        accept_one: bool,
        merge: bool,
    ) -> Result<(Vec<u8>, bool), DiffError> {
        let mut command = Command::new(&self.0.program);
        command
            .args([
                "--no-pager",
                "--no-optional-locks",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "color.ui=false",
                "-c",
                "core.quotePath=true",
            ])
            .args(args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_") {
                command.env_remove(key);
            }
        }
        command
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env("LC_ALL", "C");
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.as_std_mut().process_group(0);
        }
        let mut child = command.spawn().map_err(|_| DiffError::Failed)?;
        let mut group = ProcessGroup(child.id());
        let stdout = child.stdout.take().ok_or(DiffError::Failed)?;
        let stderr = child.stderr.take().ok_or(DiffError::Failed)?;
        let outcome = tokio::time::timeout(DEADLINE, async {
            let (stdout, stderr) = tokio::try_join!(read_limited(stdout), read_limited(stderr))?;
            let status = child.wait().await.map_err(|_| DiffError::Failed)?;
            if status.success() || (accept_one && status.code() == Some(1)) {
                Ok((stdout, false))
            } else if merge
                && String::from_utf8_lossy(&stderr).contains("would be overwritten by merge")
            {
                Ok((Vec::new(), true))
            } else {
                Err(DiffError::Failed)
            }
        })
        .await;
        match outcome {
            Ok(Ok(stdout)) => {
                group.0 = None;
                Ok(stdout)
            }
            error => {
                group.kill();
                let _ = child.kill().await;
                let _ = child.wait().await;
                match error {
                    Err(_) => Err(DiffError::Timeout),
                    Ok(Err(e)) => Err(e),
                    _ => unreachable!(),
                }
            }
        }
    }
}

struct Active(Arc<Inner>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}
struct ProcessGroup(Option<u32>);
impl ProcessGroup {
    fn kill(&mut self) {
        if let Some(pid) = self.0.take() {
            #[cfg(unix)]
            // SAFETY: our still-unreaped child was spawned in its own process group.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.kill();
    }
}

async fn read_limited(
    stream: impl tokio::io::AsyncRead + Unpin,
) -> std::result::Result<Vec<u8>, DiffError> {
    let mut bytes = Vec::new();
    stream
        .take(MAX_RAW_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| DiffError::Failed)?;
    if bytes.len() > MAX_RAW_BYTES {
        Err(DiffError::TooLarge)
    } else {
        Ok(bytes)
    }
}

fn map_probe_error(error: GitError) -> DiffError {
    match error {
        GitError::NotWorkingTree(_) => DiffError::NotGit,
        GitError::Overloaded => DiffError::Busy,
        _ => DiffError::Failed,
    }
}

fn validate(cwd: &str, spec: &DiffSpec) -> std::result::Result<(), DiffError> {
    if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
        return Err(DiffError::Invalid);
    }
    let valid_ref = |r: &str| {
        !r.is_empty() && r.len() <= 512 && !r.starts_with('-') && !r.chars().any(char::is_control)
    };
    match spec {
        DiffSpec::Checkout { mode, base_ref, .. }
            if ["uncommitted", "base", "all"].contains(&mode.as_str())
                && base_ref.as_deref().is_none_or(valid_ref) =>
        {
            Ok(())
        }
        DiffSpec::CommitFile { sha, path } if valid_ref(sha) => validate_path(path),
        _ => Err(DiffError::Invalid),
    }
}
fn validate_path(path: &str) -> std::result::Result<(), DiffError> {
    if path.is_empty()
        || path.len() > 4096
        || path.contains('\0')
        || Path::new(path)
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        Err(DiffError::Invalid)
    } else {
        Ok(())
    }
}
fn patch_options() -> Vec<String> {
    patch_options_with("--no-renames")
}
fn patch_options_with(rename_mode: &str) -> Vec<String> {
    [
        "--patch",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
        rename_mode,
        "--src-prefix=a/",
        "--dst-prefix=b/",
        "--unified=3",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}
fn check_budget(files: &[Value]) -> std::result::Result<(), DiffError> {
    // Serialization runs in the bounded worker, with at most 1 MiB raw input.
    if serde_json::to_vec(files)
        .map_err(|_| DiffError::Failed)?
        .len()
        > MAX_STRUCTURED_BYTES
    {
        Err(DiffError::TooLarge)
    } else {
        Ok(())
    }
}

fn unquote(input: &[u8]) -> std::result::Result<Vec<u8>, DiffError> {
    if !input.starts_with(b"\"") {
        return Ok(input.to_vec());
    }
    if !input.ends_with(b"\"") {
        return Err(DiffError::Failed);
    }
    let mut output = Vec::new();
    let mut i = 1;
    while i + 1 < input.len() {
        let byte = input[i];
        i += 1;
        if byte != b'\\' {
            output.push(byte);
            continue;
        }
        let escape = input[i];
        i += 1;
        let byte = match escape {
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'b' => 8,
            b'f' => 12,
            b'v' => 11,
            b'a' => 7,
            b'\\' => b'\\',
            b'"' => b'"',
            b'0'..=b'3'
                if i + 1 < input.len()
                    && input[i..i + 2].iter().all(|b| (b'0'..=b'7').contains(b)) =>
            {
                let byte = (escape - b'0') * 64 + (input[i] - b'0') * 8 + (input[i + 1] - b'0');
                i += 2;
                byte
            }
            _ => return Err(DiffError::Failed),
        };
        output.push(byte);
    }
    Ok(output)
}

fn patch_path(section: &[u8]) -> std::result::Result<String, DiffError> {
    let lines: Vec<_> = section
        .split(|b| *b == b'\n')
        .take_while(|l| !l.starts_with(b"@@ "))
        .collect();
    // Pure renames have no ---/+++ headers and the two diff paths differ.
    // Git's rename metadata is unprefixed, including for quoted destinations.
    if let Some(to) = lines.iter().find_map(|l| l.strip_prefix(b"rename to ")) {
        return String::from_utf8(unquote(to)?).map_err(|_| DiffError::Invalid);
    }
    for prefix in [b"+++ ".as_slice(), b"--- ".as_slice()] {
        if let Some(line) = lines.iter().find_map(|l| l.strip_prefix(prefix)) {
            let path = unquote(line.strip_suffix(b"\t").unwrap_or(line))?;
            if path == b"/dev/null" {
                continue;
            }
            let path = path.get(2..).ok_or(DiffError::Failed)?;
            return String::from_utf8(path.to_vec()).map_err(|_| DiffError::Invalid);
        }
    }
    let header = lines
        .first()
        .and_then(|l| l.strip_prefix(b"diff --git "))
        .ok_or(DiffError::Failed)?;
    let path = if header.starts_with(b"\"") {
        let mut escaped = false;
        let end = (1..header.len())
            .find(|&i| {
                let b = header[i];
                if escaped {
                    escaped = false;
                    false
                } else if b == b'\\' {
                    escaped = true;
                    false
                } else {
                    b == b'"'
                }
            })
            .ok_or(DiffError::Failed)?;
        unquote(&header[..=end])?
    } else {
        let length = header.len().checked_sub(5).ok_or(DiffError::Failed)? / 2;
        if header.get(2..2 + length) != header.get(5 + length..) {
            return Err(DiffError::Failed);
        }
        header[..2 + length].to_vec()
    };
    String::from_utf8(path.get(2..).ok_or(DiffError::Failed)?.to_vec())
        .map_err(|_| DiffError::Invalid)
}

fn parse_patch(bytes: &[u8]) -> std::result::Result<Vec<Value>, DiffError> {
    parse_patch_for(bytes, None)
}

fn parse_patch_for(bytes: &[u8], requested: Option<&str>) -> Result<Vec<Value>, DiffError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let mut starts = vec![0];
    for (i, window) in bytes.windows(b"\ndiff --git ".len()).enumerate() {
        if window == b"\ndiff --git " {
            starts.push(i + 1);
        }
    }
    starts.push(bytes.len());
    let mut files = Vec::new();
    for span in starts.windows(2) {
        let section = &bytes[span[0]..span[1]];
        let path = patch_path(section)?;
        // A literal source can also match a new directory at its former path.
        if requested.is_some_and(|target| target != path) {
            continue;
        }
        let mut file = json!({"path":path,"isNew":false,"isDeleted":false,"additions":0,"deletions":0,"hunks":[],"status":"ok"});
        let header = section
            .split(|b| *b == b'\n')
            .take_while(|l| !l.starts_with(b"@@ "))
            .collect::<Vec<_>>();
        file["isNew"] = json!(header.iter().any(|l| l.starts_with(b"new file mode ")));
        file["isDeleted"] = json!(header.iter().any(|l| l.starts_with(b"deleted file mode ")));
        let text = std::str::from_utf8(section);
        if text.is_err()
            || header
                .iter()
                .any(|l| l.starts_with(b"Binary files ") || *l == b"GIT binary patch")
        {
            file["status"] = json!("binary");
            files.push(file);
            continue;
        }
        let mut hunks: Vec<Value> = Vec::new();
        let mut additions = 0;
        let mut deletions = 0;
        for line in text.map_err(|_| DiffError::Failed)?.split('\n') {
            if let Some(rest) = line.strip_prefix("@@ ") {
                let end = rest.find(" @@").ok_or(DiffError::Failed)?;
                let mut ranges = rest[..end].split(' ');
                let old = parse_range(ranges.next().ok_or(DiffError::Failed)?, '-')?;
                let new = parse_range(ranges.next().ok_or(DiffError::Failed)?, '+')?;
                let header = &line[..3 + end + 3];
                hunks.push(json!({"oldStart":old.0,"oldCount":old.1,"newStart":new.0,"newCount":new.1,"lines":[{"type":"header","content":header}]}));
            } else if let Some(hunk) = hunks.last_mut() {
                let (kind, content) = if let Some(content) = line.strip_prefix('+') {
                    additions += 1;
                    ("add", content)
                } else if let Some(content) = line.strip_prefix('-') {
                    deletions += 1;
                    ("remove", content)
                } else if let Some(content) = line.strip_prefix(' ') {
                    ("context", content)
                } else {
                    continue;
                };
                hunk["lines"]
                    .as_array_mut()
                    .ok_or(DiffError::Failed)?
                    .push(json!({"type":kind,"content":content}));
            }
        }
        file["hunks"] = json!(hunks);
        file["additions"] = json!(additions);
        file["deletions"] = json!(deletions);
        files.push(file);
    }
    check_budget(&files)?;
    Ok(files)
}
fn parse_range(range: &str, prefix: char) -> std::result::Result<(u64, u64), DiffError> {
    let mut values = range
        .strip_prefix(prefix)
        .ok_or(DiffError::Failed)?
        .split(',');
    let start = values
        .next()
        .ok_or(DiffError::Failed)?
        .parse()
        .map_err(|_| DiffError::Failed)?;
    let count = values
        .next()
        .unwrap_or("1")
        .parse()
        .map_err(|_| DiffError::Failed)?;
    Ok((start, count))
}

#[cfg(test)]
#[path = "git_diff_boundary_tests.rs"]
mod git_diff_boundary_tests;
