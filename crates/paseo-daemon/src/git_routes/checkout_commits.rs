//! `checkout.commits.list`: one native log per range, never one process per file.
//! The caller owns the shared Git permit for the lifetime of the whole read.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
};

use paseo_git::{GitError, Repository};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

use crate::git_execution::{DiffError, GitExecution};
use DiffError::{Failed, TooLarge};

type Result<T, E = DiffError> = std::result::Result<T, E>;

enum HistoryError {
    Git(DiffError),
    MissingBase(String),
}

impl From<DiffError> for HistoryError {
    fn from(error: DiffError) -> Self {
        Self::Git(error)
    }
}

const CONVENTIONAL: [&str; 4] = ["main", "master", "trunk", "develop"];

pub(super) async fn list(execution: &GitExecution, cwd: &str, id: &str) -> Value {
    let mut response = json!({"type":"checkout.commits.list.response", "payload":{
        "cwd":cwd, "requestId":id, "error":null, "baseRef":null, "commits":[]
    }});
    let payload = &mut response["payload"];
    match query(execution, cwd).await {
        Ok((base, commits)) => {
            payload["baseRef"] = base.into();
            payload["commits"] = commits;
        }
        Err(HistoryError::MissingBase(name)) => {
            payload["error"] =
                json!({"code":"UNKNOWN", "message":format!("Base ref not found: {name}")});
        }
        Err(HistoryError::Git(error)) => {
            let (code, message) = match error {
                DiffError::Invalid => ("NOT_ALLOWED", "Invalid checkout directory"),
                TooLarge => ("UNKNOWN", "Commit history exceeded the git output limit"),
                DiffError::Timeout => ("UNKNOWN", "Git history query timed out"),
                DiffError::Busy => ("UNKNOWN", "Git service is busy"),
                _ => ("UNKNOWN", "Git history query failed"),
            };
            payload["error"] = json!({"code":code, "message":message});
        }
    }
    response
}

fn git_error(error: GitError) -> DiffError {
    match error {
        GitError::Overloaded => DiffError::Busy,
        GitError::Timeout { .. } => DiffError::Timeout,
        GitError::OutputLimit { .. } => TooLarge,
        _ => Failed,
    }
}

async fn query(
    execution: &GitExecution,
    cwd: &str,
) -> Result<(Option<String>, Value), HistoryError> {
    if cwd.is_empty() || cwd.len() > 4096 || cwd.contains('\0') {
        return Err(DiffError::Invalid.into());
    }
    let path = match cwd {
        "~" => std::env::home_dir().ok_or(DiffError::Invalid)?,
        _ if cwd.starts_with("~/") => std::env::home_dir()
            .ok_or(DiffError::Invalid)?
            .join(cwd[2..].trim_start_matches('/')),
        _ => PathBuf::from(cwd),
    };
    let repo = match execution.service().probe(path).await {
        Ok(repo) => repo,
        // v0.21 getCurrentBranch returns null outside a checkout and on unborn HEAD.
        Err(GitError::NotWorkingTree(_) | GitError::InvalidInput(_) | GitError::Io { .. }) => {
            return Ok((None, json!([])));
        }
        Err(error) => return Err(git_error(error).into()),
    };
    let read = Read {
        execution,
        repo: &repo,
    };
    let head = match read
        .git(&["rev-parse", "HEAD", "--abbrev-ref", "HEAD"])
        .await
    {
        Ok(head) => head,
        Err(Failed) => return Ok((None, json!([]))),
        Err(error) => return Err(error.into()),
    };
    let (sha, branch) = head.trim_end().split_once('\n').ok_or(Failed)?;
    if !oid(sha) {
        return Err(Failed.into());
    }
    let mut branch = branch.to_owned();
    if branch == "HEAD" {
        for file in ["rebase-merge/head-name", "rebase-apply/head-name"] {
            if let Some(name) = admin_file(&repo.git_dir, file).await {
                branch = name.trim().trim_start_matches("refs/heads/").to_owned();
                break;
            }
        }
        if branch == "HEAD" {
            return Ok((None, json!([])));
        }
    }
    let selection = read.comparison(&branch).await?;
    // Pin revisions to the IDs from this read. A branch move during the two log
    // calls must not splice a newer HEAD into the original range.
    let (workspace, context) = if let Some((_, base)) = &selection.base {
        let workspace = read.log(&format!("{base}..{sha}"), false).await?;
        let merge = read.run(&["merge-base", base, sha], true).await?;
        let context = match merge.trim() {
            "" => String::new(), // unrelated histories
            id if oid(id) => read.log(id, true).await?,
            _ => return Err(Failed.into()),
        };
        (workspace, context)
    } else {
        (String::new(), read.log(sha, true).await?)
    };
    let unpushed = if selection.has_remotes {
        Some(read.git(&["rev-list", sha, "--not", "--remotes"]).await?)
    } else {
        None
    };
    let commits = tokio::task::spawn_blocking(move || -> Result<Value> {
        let local = unpushed
            .as_deref()
            .map(|ids| ids.lines().collect::<HashSet<_>>());
        let mut records = Vec::new();
        parse(&workspace, false, local.as_ref(), &mut records)?;
        parse(&context, true, local.as_ref(), &mut records)?;
        // JSON escaping and per-record fields can dwarf the bounded Git output.
        let commits = serde_json::to_value(records).map_err(|_| Failed)?;
        crate::timeline::encoded_size(
            &commits,
            crate::transport::SESSION_QUEUE_CONTROL_BYTE_RESERVE,
        )
        .map_err(|_| TooLarge)?;
        Ok(commits)
    })
    .await
    .map_err(|_| Failed)??;
    Ok((selection.base.map(|(name, _)| name), commits))
}

fn oid(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|b| b.is_ascii_hexdigit())
}

// Git admin metadata only, never a file in the working tree.
async fn admin_file(dir: &Path, relative: &str) -> Option<String> {
    const LIMIT: u64 = 64 * 1024;
    let file = tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join(relative))
        .await
        .ok()?;
    if !file.metadata().await.ok()?.is_file() {
        return None;
    }
    let mut text = String::new();
    file.take(LIMIT + 1).read_to_string(&mut text).await.ok()?;
    (text.len() <= LIMIT as usize && !text.trim().is_empty()).then_some(text)
}

struct Selection {
    // Wire spelling and the corresponding pinned revision.
    base: Option<(String, String)>,
    has_remotes: bool,
}

struct Read<'a> {
    execution: &'a GitExecution,
    repo: &'a Repository,
}

impl Read<'_> {
    async fn run(&self, args: &[&str], accept_one: bool) -> Result<String> {
        let args: Vec<_> = args.iter().map(|s| s.to_string()).collect();
        let bytes = self
            .execution
            .command(&self.repo.root, &args, accept_one)
            .await?;
        Ok(String::from_utf8(bytes)
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()))
    }

    async fn git(&self, args: &[&str]) -> Result<String> {
        self.run(args, false).await
    }

    async fn log(&self, revision: &str, context: bool) -> Result<String> {
        let mut args = vec![
            "log",
            "--diff-merges=first-parent",
            "--no-show-signature",
            "--no-ext-diff",
            "--no-textconv",
            "--no-decorate",
            "--no-notes",
            "-z",
            "--format=%x1e%H%x00%h%x00%an%x00%aI%x00%s",
            "--raw",
            "--numstat",
            "-M",
        ];
        if context {
            args.push("--max-count=10");
        }
        args.extend(["--end-of-options", revision, "--"]);
        self.git(&args).await
    }

    async fn stored_base(&self) -> Result<Option<String>> {
        if !self.repo.is_linked_worktree {
            return Ok(None);
        }
        let Some(text) = admin_file(&self.repo.git_dir, "paseo/worktree.json").await else {
            return Ok(None);
        };
        let Ok(meta) = serde_json::from_str::<Value>(&text) else {
            return Ok(None);
        };
        let Some(name) = meta["baseRefName"].as_str().filter(|name| !name.is_empty()) else {
            return Ok(None);
        };
        if !matches!(meta["version"].as_u64(), Some(1 | 2)) {
            return Ok(None);
        }
        let trees = self
            .execution
            .service()
            .list_worktrees(&self.repo.root)
            .await
            .map_err(git_error)?;
        if !trees
            .iter()
            .any(|tree| tree.path == self.repo.root && !tree.bare && tree.prunable.is_none())
        {
            return Ok(None);
        }
        Ok(Some(meta["baseRef"].as_str().unwrap_or(name).to_owned()))
    }

    async fn comparison(&self, current: &str) -> Result<Selection, HistoryError> {
        let raw = self.git(&[
            "for-each-ref",
            "--format=%(refname)%00%(objectname)%00%(symref)%00%(upstream)%00%(upstream:remoteref)",
            "refs/heads/",
            "refs/remotes/",
        ]).await?;
        let names = self.git(&["remote"]).await?;
        let refs = Refs::new(&raw, &names)?;
        let default = refs.default_branch(current);
        let stored = self.stored_base().await?;
        let mut base = None;
        for name in stored.as_deref().into_iter().chain(default) {
            if name.starts_with("refs/heads/") || name.starts_with("refs/remotes/") {
                let id = refs
                    .ids
                    .get(name)
                    .ok_or_else(|| HistoryError::MissingBase(name.to_owned()))?;
                base = Some((name.to_owned(), id.to_string()));
            } else if oid(name) || name.starts_with("refs/tags/") {
                let id = self
                    .run(
                        &[
                            "rev-parse",
                            "--verify",
                            "--quiet",
                            "--end-of-options",
                            &format!("{name}^{{commit}}"),
                        ],
                        true,
                    )
                    .await?;
                if oid(id.trim()) {
                    base = Some((name.to_owned(), id.trim().to_owned()));
                }
            } else {
                let branch = name.strip_prefix("origin/").unwrap_or(name);
                if branch == current {
                    break;
                }
                base = self.most_ahead(&refs, branch, name == branch).await?;
            }
            if base.is_some() {
                break;
            }
        }
        Ok(Selection {
            base,
            has_remotes: refs
                .ids
                .keys()
                .any(|name| name.starts_with("refs/remotes/")),
        })
    }

    async fn most_ahead(
        &self,
        refs: &Refs<'_>,
        branch: &str,
        use_tracking: bool,
    ) -> Result<Option<(String, String)>> {
        let origin = format!("refs/remotes/origin/{branch}");
        if use_tracking
            && let Some(tracked) = refs.tracked(branch)
            && tracked != origin
        {
            return Ok(Some((tracked.to_owned(), refs.ids[tracked].to_owned())));
        }
        let local = refs.ids.get(format!("refs/heads/{branch}").as_str());
        let remote = refs.ids.get(origin.as_str());
        let use_origin = match (local, remote) {
            (Some(a), Some(b)) if a != b => {
                let counts = self
                    .git(&["rev-list", "--left-right", "--count", &format!("{a}...{b}")])
                    .await?;
                let mut counts = counts
                    .split_whitespace()
                    .map(|s| s.parse::<u64>().map_err(|_| Failed));
                let local = counts.next().ok_or(Failed)??;
                counts.next().ok_or(Failed)?? > local
            }
            (None, Some(_)) => true,
            (None, None) => {
                return Ok(refs
                    .remote_for(branch)
                    .map(|name| (name.to_owned(), refs.ids[name].to_owned())));
            }
            _ => false,
        };
        Ok(Some(if use_origin {
            (
                format!("origin/{branch}"),
                remote.ok_or(Failed)?.to_string(),
            )
        } else {
            (branch.to_owned(), local.ok_or(Failed)?.to_string())
        }))
    }
}

// All decisions use one local ref snapshot; no remote contacts or fetches.
struct Refs<'a> {
    ids: HashMap<&'a str, &'a str>,
    tracking: HashMap<&'a str, &'a str>,
    heads: BTreeMap<&'a str, &'a str>,
    remotes: Vec<&'a str>,
}

impl<'a> Refs<'a> {
    fn new(raw: &'a str, names: &'a str) -> Result<Self> {
        let mut ids = HashMap::new();
        let mut tracking = HashMap::new();
        let mut heads = BTreeMap::new();
        for line in raw.lines() {
            let mut fields = line.split('\0');
            let name = fields.next().ok_or(Failed)?;
            let id = fields.next().filter(|s| oid(s)).ok_or(Failed)?;
            let sym = fields.next().ok_or(Failed)?;
            let upstream = fields.next().ok_or(Failed)?;
            let source = fields.next().ok_or(Failed)?;
            ids.insert(name, id);
            if source == name && upstream.starts_with("refs/remotes/") {
                tracking.insert(name, upstream);
            }
            if let Some(remote) = name
                .strip_prefix("refs/remotes/")
                .and_then(|s| s.strip_suffix("/HEAD"))
                && !remote.starts_with("paseo-pr-")
                && sym.starts_with("refs/remotes/")
            {
                heads.insert(remote, sym);
            }
        }
        heads.retain(|_, target| ids.contains_key(target));
        let mut remotes: Vec<_> = names.lines().collect();
        remotes.sort_by_key(|name| std::cmp::Reverse(name.len()));
        Ok(Self {
            ids,
            tracking,
            heads,
            remotes,
        })
    }

    fn tracked(&self, branch: &str) -> Option<&'a str> {
        self.tracking
            .get(format!("refs/heads/{branch}").as_str())
            .copied()
            .filter(|target| self.ids.contains_key(target))
    }

    fn remote_for(&self, branch: &str) -> Option<&'a str> {
        let lookup = |remote: &str| {
            self.ids
                .get_key_value(format!("refs/remotes/{remote}/{branch}").as_str())
                .map(|(&name, _)| name)
        };
        if let Some(origin) = lookup("origin") {
            return Some(origin);
        }
        let mut matches = self
            .remotes
            .iter()
            .filter(|r| !r.starts_with("paseo-pr-"))
            .filter_map(|r| lookup(r));
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
    }

    fn default_branch(&self, current: &'a str) -> Option<&'a str> {
        if !self.heads.is_empty() {
            let target = if let Some(origin) = self.heads.get("origin") {
                *origin
            } else {
                let preferred: HashSet<_> = CONVENTIONAL
                    .into_iter()
                    .chain([current])
                    .filter_map(|b| self.tracked(b))
                    .filter_map(|upstream| {
                        self.heads
                            .iter()
                            .find(|(name, _)| {
                                upstream.starts_with(&format!("refs/remotes/{name}/"))
                            })
                            .map(|(_, &target)| target)
                    })
                    .collect();
                if preferred.len() == 1 {
                    *preferred.iter().next()?
                } else {
                    *self
                        .heads
                        .get("upstream")
                        .or_else(|| self.heads.values().next())?
                }
            };
            let short = target.strip_prefix("refs/remotes/")?;
            return self
                .remotes
                .iter()
                .find_map(|remote| short.strip_prefix(remote)?.strip_prefix('/'))
                .or_else(|| short.split_once('/').map(|(_, branch)| branch));
        }
        CONVENTIONAL
            .into_iter()
            .find(|b| self.tracked(b).or_else(|| self.remote_for(b)).is_some())
            .or_else(|| {
                CONVENTIONAL
                    .into_iter()
                    .find(|b| self.ids.contains_key(format!("refs/heads/{b}").as_str()))
            })
            .or(Some(current))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Commit<'a> {
    sha: &'a str,
    short_sha: &'a str,
    author_name: &'a str,
    author_date: &'a str,
    subject: &'a str,
    is_on_remote: bool,
    is_on_base: bool,
    files: Vec<File<'a>>,
}

#[derive(Serialize)]
struct File<'a> {
    path: &'a str,
    additions: u64,
    deletions: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<&'static str>,
}

// Each header is followed by all raw statuses, then all numstats. Consume
// paths as fields (including both rename paths), never as lines or headers.
fn parse<'a>(
    log: &'a str,
    is_on_base: bool,
    local: Option<&HashSet<&str>>,
    records: &mut Vec<Commit<'a>>,
) -> Result<()> {
    let mut fields = log.split('\0');
    let mut statuses = HashMap::new();
    while let Some(field) = fields.next() {
        if field.is_empty() {
            continue;
        }
        if let Some(sha) = field.strip_prefix('\x1e') {
            if !oid(sha) {
                return Err(Failed);
            }
            statuses.clear();
            records.push(Commit {
                sha,
                short_sha: fields.next().ok_or(Failed)?,
                author_name: fields.next().ok_or(Failed)?,
                author_date: fields.next().ok_or(Failed)?,
                subject: fields.next().ok_or(Failed)?,
                is_on_remote: local.is_some_and(|local| !local.contains(sha)),
                is_on_base,
                files: Vec::new(),
            });
        } else if field.trim_start_matches('\n').starts_with(':') {
            let letter = field
                .rsplit_once(' ')
                .and_then(|(_, code)| code.as_bytes().first())
                .ok_or(Failed)?;
            if matches!(letter, b'R' | b'C') {
                fields.next().ok_or(Failed)?;
            }
            let path = fields.next().ok_or(Failed)?;
            let status = match letter {
                b'A' | b'C' => "added",
                b'M' | b'T' => "modified",
                b'D' => "deleted",
                b'R' => "renamed",
                _ => continue,
            };
            statuses.insert(path, status);
        } else {
            let mut parts = field.splitn(3, '\t');
            let added = parts.next().ok_or(Failed)?;
            let removed = parts.next().ok_or(Failed)?;
            let path = match parts.next().ok_or(Failed)? {
                "" => {
                    fields.next().ok_or(Failed)?;
                    fields.next().ok_or(Failed)?
                }
                path => path,
            };
            let (additions, deletions) = if added == "-" || removed == "-" {
                (0, 0)
            } else {
                (
                    added.parse().map_err(|_| Failed)?,
                    removed.parse().map_err(|_| Failed)?,
                )
            };
            records.last_mut().ok_or(Failed)?.files.push(File {
                path,
                additions,
                deletions,
                status: statuses.get(path).copied(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "history_boundary_tests.rs"]
mod history_boundary_tests;
