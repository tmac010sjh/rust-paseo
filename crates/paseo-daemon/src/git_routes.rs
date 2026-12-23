//! Read-only Git routes use the shared bounded service and its Singleflight cache.
mod checkout_commits;

use paseo_git::GitError;
use serde_json::{Value, json};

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
        "branch_suggestions_request" => {
            let branches = git.branches(cwd).await.map_err(map_error)?;
            let query = request["query"].as_str().unwrap_or("").to_lowercase();
            let limit = request["limit"].as_u64().unwrap_or(20).min(200) as usize;
            let branches: Vec<_> = branches
                .iter()
                .filter(|branch| branch.name.to_lowercase().contains(&query))
                .take(limit)
                .map(|branch| branch.name.clone())
                .collect();
            Ok(reply(
                "branch_suggestions_response",
                json!({"requestId":id,"branches":branches,"error":null}),
            ))
        }
        _ => Err(DispatchError::unsupported(
            "Git request is not integrated yet",
        )),
    }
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
