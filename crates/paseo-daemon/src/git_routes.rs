//! Read-only Git routes use the shared bounded service and its Singleflight cache.
mod checkout_commits;

use std::collections::HashMap;

use paseo_git::{BranchRef, GitError, GitService};
use serde_json::{Value, json};

use crate::discovery_query::trim;
use crate::dispatch::{DispatchError, Result, reply, text};
use crate::git_execution::{DiffError, DiffSpec, GitExecution};

pub(crate) async fn route(execution: &GitExecution, request: &Value) -> Result<Value> {
    let kind = text(request, "type")?;
    if matches!(
        kind,
        "checkout.diff.get.request"
            | "subscribe_checkout_diff_request"
            | "checkout.commits.file_diff.request"
    ) {
        return diff_route(execution, request).await;
    }
    let execution = execution.clone();
    let request = request.clone();
    // Existing GitService reads also outlive disconnected callers. Keep the
    // common outer permit in their owning task until those reads complete.
    tokio::spawn(async move {
        let _permit = execution.permit().await;
        route_read(&execution, &request).await
    })
    .await
    .map_err(|_| DispatchError::internal("Git worker stopped"))?
}

async fn diff_route(execution: &GitExecution, request: &Value) -> Result<Value> {
    let cwd = text(request, "cwd")?;
    let id = text(request, "requestId")?;
    let commit = request["type"] == "checkout.commits.file_diff.request";
    let legacy_subscription = request["type"] == "subscribe_checkout_diff_request";
    let spec = if commit {
        DiffSpec::CommitFile {
            sha: text(request, "sha")?.into(),
            path: text(request, "path")?.into(),
        }
    } else {
        let compare = &request["compare"];
        DiffSpec::Checkout {
            mode: text(compare, "mode")?.into(),
            base_ref: compare["baseRef"].as_str().map(str::to_owned),
            ignore_whitespace: compare["ignoreWhitespace"].as_bool().unwrap_or(false),
        }
    };
    let result = execution.read(cwd, spec).await;
    let mut payload = json!({"requestId":id,"cwd":cwd,"error":null});
    if legacy_subscription {
        payload["subscriptionId"] = request["subscriptionId"].clone();
    }
    if commit {
        payload["sha"] = request["sha"].clone();
        payload["path"] = request["path"].clone();
        payload["file"] = match &result {
            Ok(files) => files.first().cloned().unwrap_or(Value::Null),
            Err(_) => Value::Null,
        };
    } else {
        payload["files"] = match &result {
            Ok(files) => json!(files.as_ref()),
            Err(_) => json!([]),
        };
    }
    if let Err(error) = result {
        payload["error"] = error.payload();
        if error == DiffError::TooLarge && !commit {
            payload["diffTooLarge"] = json!(true);
        }
    }
    Ok(reply(
        if commit {
            "checkout.commits.file_diff.response"
        } else if legacy_subscription {
            "subscribe_checkout_diff_response"
        } else {
            "checkout.diff.get.response"
        },
        payload,
    ))
}

async fn route_read(execution: &GitExecution, request: &Value) -> Result<Value> {
    let git = execution.service();
    let cwd = text(request, "cwd")?;
    let id = text(request, "requestId")?;
    match text(request, "type")? {
        "checkout.commits.list.request" => Ok(checkout_commits::list(execution, cwd, id).await),
        "stash_list_request" => {
            let mut response = reply(
                "stash_list_response",
                json!({"requestId":id,"cwd":cwd,"entries":[],"error":null}),
            );
            match git.list_stashes(cwd, request["paseoOnly"].as_bool()).await {
                Ok(entries) => {
                    // A managed subject is also serialized as a branch label.
                    // Even bounded Git output can exceed the session budget.
                    let entries = json!(entries);
                    if crate::timeline::encoded_size(
                        &entries,
                        crate::transport::SESSION_QUEUE_CONTROL_BYTE_RESERVE,
                    )
                    .is_ok()
                    {
                        response["payload"]["entries"] = entries;
                    } else {
                        response["payload"]["error"] =
                            json!({"code":"UNKNOWN","message":"Stash list too large"});
                    }
                }
                Err(error) => {
                    response["payload"]["error"] =
                        json!({"code":"UNKNOWN","message":map_error(error).message});
                }
            }
            Ok(response)
        }
        "checkout_status_request" => {
            let mut payload = json!({"requestId":id,"cwd":cwd,"error":null,
                "isGit":false,"isPaseoOwnedWorktree":false,"repoRoot":null,
                "currentBranch":null,"isDirty":null,"baseRef":null,"aheadBehind":null,
                "aheadOfOrigin":null,"behindOfOrigin":null,"hasRemote":false,"remoteUrl":null});
            match git.probe(cwd).await {
                Ok(repo) => {
                    let status = git.status(cwd).await.map_err(map_error)?;
                    payload["isGit"] = json!(true);
                    payload["repoRoot"] = json!(repo.root);
                    payload["mainRepoRoot"] = if repo.is_linked_worktree {
                        json!(repo.common_dir.parent())
                    } else {
                        Value::Null
                    };
                    payload["currentBranch"] = json!(status.branch);
                    payload["isDirty"] = json!(status.is_dirty());
                    payload["upstreamRef"] = json!(status.upstream);
                    payload["upstreamState"] = json!(if status.upstream.is_some() {
                        "tracked"
                    } else {
                        "none"
                    });
                    // Upstream counts are known even when the remote URL is not.
                    if status.upstream.is_some() {
                        payload["aheadOfOrigin"] = json!(status.ahead);
                        payload["behindOfOrigin"] = json!(status.behind);
                        payload["hasRemote"] = json!(true);
                    }
                }
                Err(GitError::NotWorkingTree(_)) => {}
                Err(error) => {
                    payload["error"] = json!({"code":"UNKNOWN","message":map_error(error).message})
                }
            }
            Ok(reply("checkout_status_response", payload))
        }
        "checkout.worktrees.list.request" => {
            let repo = git.probe(cwd).await.map_err(map_error)?;
            let trees = git.list_worktrees(cwd).await.map_err(map_error)?;
            let mut worktrees = Vec::new();
            for tree in trees
                .iter()
                .filter(|tree| !tree.bare && tree.prunable.is_none())
            {
                let Ok(metadata) = tokio::fs::metadata(&tree.path).await else {
                    continue;
                };
                use std::os::unix::fs::MetadataExt;
                let created: time::OffsetDateTime =
                    metadata.created().map(Into::into).unwrap_or_else(|_| {
                        time::OffsetDateTime::from_unix_timestamp(metadata.ctime())
                            .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
                    });
                let created = created
                    .format(&time::format_description::well_known::Rfc3339)
                    .expect("timestamp");
                worktrees.push(json!({"path":tree.path,
                    "branchName":tree.branch.as_deref().map(|branch| branch.strip_prefix("refs/heads/").unwrap_or(branch)),
                    "head":tree.head,"createdAt":created,"containsCwd":tree.path == repo.root}));
            }
            Ok(reply(
                "checkout.worktrees.list.response",
                json!({"requestId":id,"cwd":cwd,"worktrees":worktrees,"error":null}),
            ))
        }
        "branch_suggestions_request" => Ok(branch_suggestions(git, cwd, id, request).await),
        _ => Err(DispatchError::unsupported(
            "Git request is not integrated yet",
        )),
    }
}

async fn branch_suggestions(git: &GitService, cwd: &str, id: &str, request: &Value) -> Value {
    let exact = request["refMode"] == "exact";
    let limit = request["limit"].as_u64().unwrap_or(50).clamp(1, 200) as usize;
    let query = trim(request["query"].as_str().unwrap_or_default()).to_lowercase();
    let result = match git.branch_refs(cwd, exact).await {
        // Keep collation of large ref sets off the async executor. The outer
        // GitExecution permit bounds these workers as well as the Git reads.
        Ok(refs) => tokio::task::spawn_blocking(move || rank_branches(&refs, &query, exact, limit))
            .await
            .map_err(|_| GitError::WorkerStopped),
        Err(error) => Err(error),
    };
    let (details, error) = match result {
        Ok(details) => (details, None),
        Err(error) => (Vec::new(), Some(map_error(error).message)),
    };
    let branches: Vec<_> = details.iter().map(|branch| &branch["name"]).collect();
    reply(
        "branch_suggestions_response",
        json!({
            "requestId":id, "branches":branches, "branchDetails":details, "error":error
        }),
    )
}

fn short_branch_name(raw: &str) -> Option<&str> {
    let name = trim(raw);
    let name = name
        .strip_prefix("refs/heads/")
        .or_else(|| name.strip_prefix("refs/remotes/"))
        .unwrap_or(name);
    let name = name.strip_prefix("origin/").unwrap_or(name);
    (!matches!(name, "" | "HEAD" | "origin")).then_some(name)
}

#[derive(Default)]
struct BranchMatch<'a> {
    prefix: bool,
    date: u64,
    local: Option<&'a str>,
    remote: Option<&'a str>,
}

fn rank_branches(refs: &[BranchRef], raw: &str, exact: bool, limit: usize) -> Vec<Value> {
    // In v0.21 "exact" means full ref names, not equality with the query.
    let query = if exact {
        raw
    } else {
        short_branch_name(raw).unwrap_or(raw)
    };
    let mut matches: HashMap<_, BranchMatch<'_>> = HashMap::new();
    for branch in refs {
        let reference = branch.reference.as_str();
        let name = if exact {
            if reference.ends_with("/HEAD") {
                continue;
            }
            reference
        } else if let Some(name) = short_branch_name(reference) {
            name
        } else {
            continue;
        };
        let Some(position) = name.to_lowercase().find(query) else {
            continue;
        };
        let entry = matches.entry(name).or_default();
        entry.prefix = !exact && position == 0;
        entry.date = entry.date.max(branch.committer_date);
        if reference.starts_with("refs/heads/") {
            entry.local = Some(&branch.head);
        } else {
            entry.remote = Some(&branch.head);
        }
    }
    let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
        .expect("compiled ICU collation data");
    let mut ranked: Vec<_> = matches.into_iter().collect();
    let compare = |(an, a): &(&str, BranchMatch), (bn, b): &(&str, BranchMatch)| {
        b.prefix
            .cmp(&a.prefix)
            .then_with(|| b.date.cmp(&a.date))
            .then_with(|| collator.compare(an, bn))
            .then_with(|| an.cmp(bn))
    };
    if ranked.len() > limit {
        ranked.select_nth_unstable_by(limit, compare);
        ranked.truncate(limit);
    }
    ranked.sort_unstable_by(compare);
    ranked
        .into_iter()
        .map(|(name, branch)| {
            let mut detail = json!({
                "name": name,
                "committerDate": branch.date,
                "hasLocal": branch.local.is_some(),
                "hasRemote": branch.remote.is_some(),
            });
            // Optional counts: identical tips need no per-branch rev-list.
            if branch.local.is_some() && branch.local == branch.remote {
                detail["localAhead"] = json!(0);
                detail["localBehind"] = json!(0);
            }
            detail
        })
        .collect()
}

fn map_error(error: GitError) -> DispatchError {
    match error {
        GitError::NotWorkingTree(_) => DispatchError::invalid("Not a Git working tree"),
        GitError::InvalidInput(_) => DispatchError::invalid("Invalid Git input"),
        GitError::Overloaded => DispatchError::conflict("Git service is busy"),
        GitError::Timeout { .. } => DispatchError::internal("Git request timed out"),
        _ => DispatchError::internal("Git operation failed"),
    }
}

/// Keep the operator-selected home out of the wire request. As in the Node
/// daemon, repoRoot takes precedence even when both fields are present.
pub(crate) async fn managed_worktrees(
    execution: &GitExecution,
    home: &std::path::Path,
    request: &Value,
) -> Result<Value> {
    let mut payload = json!({"requestId":text(request,"requestId")?,"worktrees":[],"error":null});
    let cwd = request
        .get("repoRoot")
        .unwrap_or(&request["cwd"])
        .as_str()
        .unwrap_or_default();
    if cwd.is_empty() {
        payload["error"] = json!({"code":"UNKNOWN","message":"cwd or repoRoot is required"});
    } else {
        let execution = execution.clone();
        let home = home.to_path_buf();
        let cwd = cwd.to_owned();
        let rows = tokio::spawn(async move {
            let _permit = execution.permit().await;
            execution.service().list_managed_worktrees(cwd, home).await
        })
        .await
        .map_err(|_| DispatchError::internal("Git worker stopped"))?;
        match rows {
            Ok(rows) => {
                let rows = json!(rows);
                if crate::timeline::encoded_size(
                    &rows,
                    crate::transport::SESSION_QUEUE_CONTROL_BYTE_RESERVE,
                )
                .is_ok()
                {
                    payload["worktrees"] = rows;
                } else {
                    payload["error"] =
                        json!({"code":"UNKNOWN","message":"Worktree list too large"});
                }
            }
            Err(error) => {
                payload["error"] = json!({"code":"UNKNOWN","message":map_error(error).message})
            }
        }
    }
    Ok(reply("paseo_worktree_list_response", payload))
}
