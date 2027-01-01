//! Command adapter over the shared v0.18.2 session protocol.
use crate::{
    CliError,
    args::*,
    client::{AGENT_START_RPC_TIMEOUT, Client, RPC_TIMEOUT, read_instance},
    model::{self, AgentSnapshot},
    output::{Column, CommandOutput},
    structured::{self, Schema},
    target::DaemonTarget,
    timeline::{self, HistoryReader, Page},
};
#[path = "stop.rs"]
mod stop;
#[path = "terminal.rs"]
mod terminal;

use paseo_protocol::host_operator::{
    MessageOrigin, agent_query, is_full_agent_id, resolves_agent_alias, send_receipt_matches,
    server_id, wait_receipt_matches,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};

fn data_output(
    data: Value,
    ids: Vec<String>,
    columns: &[(&'static str, &'static str)],
    global: &GlobalArgs,
) -> Result<(), CliError> {
    let rendered = CommandOutput {
        data,
        quiet_ids: ids,
        columns: columns
            .iter()
            .map(|(header, field)| Column { header, field })
            .collect(),
    }
    .render(global);
    if !rendered.is_empty() {
        writeln!(std::io::stdout().lock(), "{rendered}")
            .map_err(|_| CliError::new("OUTPUT_FAILED", "Cannot write output"))?;
    }
    Ok(())
}
fn object(pairs: &[(String, String)]) -> Value {
    json!(
        pairs
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>()
    )
}
fn decode_agent(value: Value) -> Result<AgentSnapshot, CliError> {
    serde_json::from_value(value).map_err(|_| {
        CliError::new(
            "PROTOCOL_ERROR",
            "Daemon returned an invalid agent snapshot",
        )
    })
}
fn user_path(path: &Path) -> Result<PathBuf, CliError> {
    std::fs::canonicalize(path)
        .ok()
        .filter(|path| path.is_dir())
        .ok_or_else(|| CliError::new("INVALID_CWD", "Working directory does not exist"))
}

pub fn duration(value: &str) -> Result<Duration, CliError> {
    let value = value.trim();
    let (digits, scale) = if let Some(s) = value.strip_suffix("ms") {
        (s, 0.001)
    } else if let Some(s) = value.strip_suffix('s') {
        (s, 1.0)
    } else if let Some(s) = value.strip_suffix('m') {
        (s, 60.0)
    } else if let Some(s) = value.strip_suffix('h') {
        (s, 3600.0)
    } else {
        (value, 0.001)
    }; // original bare numeric durations are milliseconds
    digits
        .parse::<f64>()
        .ok()
        .map(|n| n * scale)
        .filter(|n| n.is_finite() && *n > 0.0 && *n <= 31_536_000.0)
        .and_then(|n| Duration::try_from_secs_f64(n).ok())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| {
            CliError::new(
                "INVALID_TIMEOUT",
                "Invalid wait timeout; use a positive duration such as 30s or 5m",
            )
        })
}

/// Resolve the original CLI's provider/model shorthand without contacting a daemon.
pub fn provider_and_model(a: &RunArgs) -> Result<(String, Option<String>), CliError> {
    let provider = a.provider.as_deref().unwrap_or("").trim();
    if provider.is_empty() {
        return Err(CliError::new("MISSING_PROVIDER", "Provider is required"));
    }
    let model = a.model.as_deref().map(str::trim);
    if model == Some("") {
        return Err(CliError::new("INVALID_MODEL", "--model cannot be empty"));
    }
    if let Some((provider, inline)) = provider.split_once('/') {
        let (provider, inline) = (provider.trim(), inline.trim());
        if provider.is_empty() || inline.is_empty() {
            return Err(CliError::new(
                "INVALID_PROVIDER",
                "Invalid --provider value",
            ));
        }
        if model.is_some_and(|model| model != inline) {
            return Err(CliError::new(
                "CONFLICTING_MODEL_OPTIONS",
                "Conflicting model values provided",
            ));
        }
        return Ok((provider.to_owned(), Some(inline.to_owned())));
    }
    Ok((provider.to_owned(), model.map(str::to_owned)))
}

pub fn validate(command: &Command) -> Result<(), CliError> {
    match command {
        Command::Send(a) => {
            crate::read_prompt(&a.prompt)?;
        }
        Command::Ls(a) => {
            model::list_fetch_options(a)?;
        }
        Command::Logs(a) => {
            if a.since
                .as_deref()
                .is_some_and(|s| model::timestamp_ms(s).is_none())
            {
                return Err(CliError::new(
                    "INVALID_TIMESTAMP",
                    "Invalid --since value; use an RFC3339 timestamp",
                ));
            }
        }
        Command::Project {
            command: ProjectCommand::Rename { name, reset, .. },
        } => {
            if *reset && name.is_some() {
                return Err(CliError::new(
                    "INVALID_OPTIONS",
                    "--reset cannot be combined with a name",
                ));
            }
            if !*reset && name.as_deref().is_none_or(|value| value.trim().is_empty()) {
                return Err(CliError {
                    code: "MISSING_NAME".into(),
                    message: "Project name cannot be empty".into(),
                    details: Some(
                        "Usage: paseo project rename <project-id> <name> | --reset".into(),
                    ),
                });
            }
        }
        Command::Import(a) => {
            if a.id.trim().is_empty() {
                return Err(CliError::new(
                    "MISSING_SESSION_ID",
                    "Session ID is required",
                ));
            }
            if a.provider.trim().is_empty() {
                return Err(CliError::new("MISSING_PROVIDER", "Provider is required"));
            }
        }
        Command::Onboard(a) => {
            if !a.timeout.is_finite() || a.timeout <= 0.0 {
                return Err(CliError::new(
                    "INVALID_TIMEOUT",
                    "Onboard timeout must be a positive finite number",
                ));
            }
            if a.hostnames.iter().any(|host| host.trim().is_empty()) {
                return Err(CliError::new(
                    "ONBOARD_INVALID_HOSTNAME",
                    "Allowed hostnames cannot be empty",
                ));
            }
        }
        Command::Run(a) => {
            provider_and_model(a)?;
            if a.prompt.trim().is_empty() {
                return Err(CliError::new("MISSING_PROMPT", "A prompt is required"));
            }
            if a.thinking.as_ref().is_some_and(|s| s.trim().is_empty()) {
                return Err(CliError::new(
                    "INVALID_THINKING_OPTION",
                    "--thinking cannot be empty",
                ));
            }
            if let Some(d) = &a.wait_timeout {
                duration(d)?;
            }
            if a.output_schema.is_some() && a.no_wait {
                return Err(CliError::new(
                    "INVALID_OPTIONS",
                    "--output-schema cannot be used with --no-wait",
                ));
            }
            if (a.new_workspace.is_some() && a.worktree.is_some())
                || (a.workspace.is_some() && a.worktree.is_some())
            {
                return Err(CliError::new(
                    "INVALID_OPTIONS",
                    "Select one workspace isolation option",
                ));
            }
            let worktree = a.new_workspace.as_deref() == Some("worktree") || a.worktree.is_some();
            if !worktree
                && (a.worktree_mode.is_some()
                    || a.worktree_slug.is_some()
                    || a.new_branch.is_some()
                    || a.base.is_some()
                    || a.branch.is_some()
                    || a.pr_number.is_some()
                    || a.forge.is_some())
            {
                return Err(CliError::new(
                    "INVALID_OPTIONS",
                    "Worktree options require --new-workspace worktree",
                ));
            }
            workspace_source(a, Path::new("."))?;
        }
        _ => {}
    }
    Ok(())
}

/// Build the official workspace source only after checking mode-specific flags.
/// Kept free of I/O so invalid options never connect or create resources.
pub fn workspace_source(a: &RunArgs, cwd: &Path) -> Result<Value, CliError> {
    let worktree = a.new_workspace.as_deref() == Some("worktree") || a.worktree.is_some();
    if !worktree {
        return Ok(json!({"kind":"directory","path":cwd}));
    }
    let mode = a.worktree_mode.as_deref().unwrap_or("branch-off");
    let mut source = json!({"kind":"worktree","cwd":cwd});
    if let Some(slug) = a.worktree_slug.as_deref().or(a.worktree.as_deref()) {
        source["worktreeSlug"] = json!(slug);
    }
    let invalid = |message| CliError::new("INVALID_OPTIONS", message);
    match mode {
        "branch-off" => {
            if a.branch.is_some() || a.pr_number.is_some() || a.forge.is_some() {
                return Err(invalid(
                    "--branch, --pr-number, and --forge require a checkout mode",
                ));
            }
            source["action"] = json!("branch-off");
            for (key, value) in [("branchName", &a.new_branch), ("baseBranch", &a.base)] {
                if let Some(value) = value {
                    source[key] = json!(value);
                }
            }
        }
        "checkout-branch" => {
            let branch = a
                .branch
                .as_deref()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid("--branch is required for --mode checkout-branch"))?;
            if a.new_branch.is_some()
                || a.base.is_some()
                || a.pr_number.is_some()
                || a.forge.is_some()
            {
                return Err(invalid(
                    "--new-branch, --base, --pr-number, and --forge are not valid for --mode checkout-branch",
                ));
            }
            source["action"] = json!("checkout");
            source["refName"] = json!(branch);
        }
        "checkout-pr" => {
            let number = a
                .pr_number
                .ok_or_else(|| invalid("--pr-number is required for --mode checkout-pr"))?;
            if a.new_branch.is_some() || a.base.is_some() || a.branch.is_some() {
                return Err(invalid(
                    "--new-branch, --base, and --branch are not valid for --mode checkout-pr",
                ));
            }
            source["action"] = json!("checkout");
            source["checkoutSource"] = json!({"kind":"change_request","number":number});
            if let Some(forge) = &a.forge {
                source["checkoutSource"]["forge"] = json!(forge);
            }
        }
        _ => return Err(invalid("Unsupported worktree mode")),
    }
    Ok(source)
}

async fn directory(client: &mut Client, mut request: Value) -> Result<Vec<Value>, CliError> {
    let mut entries = Vec::new();
    let mut cursors = BTreeSet::new();
    request["page"] = json!({"limit":200});
    loop {
        let payload = client.request(request.clone(), RPC_TIMEOUT).await?;
        entries.extend(
            payload["entries"]
                .as_array()
                .ok_or_else(|| CliError::new("PROTOCOL_ERROR", "Invalid directory response"))?
                .iter()
                .cloned(),
        );
        if payload["pageInfo"]["hasMore"] != true {
            return Ok(entries);
        }
        let next = payload["pageInfo"]["nextCursor"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CliError::new("DIRECTORY_INVALID_CURSOR", "Missing directory page cursor")
            })?;
        if !cursors.insert(next.to_owned()) {
            return Err(CliError::new(
                "DIRECTORY_INVALID_CURSOR",
                "Directory page cursor did not advance",
            ));
        }
        request["page"]["cursor"] = json!(next);
    }
}

fn agent_not_found(id: &str) -> CliError {
    let mut error = CliError::new("AGENT_NOT_FOUND", format!("Agent not found: {id}"));
    error.details = Some("Use \"paseo ls\" to list available agents".into());
    error
}

async fn agent(client: &mut Client, id: &str) -> Result<AgentSnapshot, CliError> {
    let id = agent_query(id);
    if id.is_empty() {
        return Err(CliError::new(
            "INVALID_REQUEST",
            "Agent identifier cannot be empty",
        ));
    }
    // Legacy destinations may resolve custom ID prefixes directly or only
    // through the directory. Neither path may expose an internal agent by alias.
    let visible_prefix = |candidate: &Value| {
        !is_full_agent_id(id)
            && candidate["internal"] != true
            && candidate["id"]
                .as_str()
                .is_some_and(|actual| actual.starts_with(id))
    };
    let result = client
        .request(
            json!({"type":"fetch_agent_request","agentId":id}),
            RPC_TIMEOUT,
        )
        .await;
    match result {
        Ok(payload) if payload["agent"].is_object() => {
            let found = &payload["agent"];
            if found["id"] != id && !visible_prefix(found) && !resolves_agent_alias(id, found) {
                return Err(CliError::new("PROTOCOL_ERROR", "Unexpected target agent"));
            }
            return decode_agent(payload["agent"].clone());
        }
        Ok(_) => {}
        Err(e)
            if ["NOT_FOUND", "DAEMON_REQUEST_FAILED"].contains(&e.code.as_str())
                && e.message == "Agent not found" => {}
        Err(e) => return Err(e),
    }
    if is_full_agent_id(id) {
        return Err(agent_not_found(id));
    }
    // Rust's exact-ID fetch and Node's prefix fetch share this deterministic fallback.
    let matches: Vec<_> = directory(client, json!({"type":"fetch_agents_request","filter":{"includeArchived":true,"includeBackground":true}})).await?
        .into_iter().filter(|e| visible_prefix(&e["agent"])).collect();
    match matches.as_slice() {
        [entry] => decode_agent(entry["agent"].clone()),
        [] => Err(agent_not_found(id)),
        _ => Err(CliError::new(
            "AMBIGUOUS_AGENT_ID",
            "Agent ID prefix matches more than one agent",
        )),
    }
}

fn missing_project_path() -> CliError {
    CliError {
        code: "MISSING_PATH".into(),
        message: "Project path is required when targeting a daemon explicitly".into(),
        details: Some("Usage: paseo project create <path> --host <host>".into()),
    }
}

async fn project_list(client: &mut Client) -> Result<Vec<Value>, CliError> {
    let mut payload = client
        .request(json!({"type":"project.list.request"}), RPC_TIMEOUT)
        .await?;
    payload
        .get_mut("projects")
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
        .ok_or_else(|| CliError::new("PROTOCOL_ERROR", "Invalid project list"))
}

pub async fn execute(
    command: Command,
    global: GlobalArgs,
    target: DaemonTarget,
    auth_home: &Path,
    user_home: &Path,
) -> Result<(), CliError> {
    // Include the client's own (shorter) connection window in the same budget.
    let send_deadline =
        matches!(&command, Command::Send(a) if a.no_wait).then(|| Instant::now() + SEND_ACK_BUDGET);
    validate(&command)?;
    match &command {
        Command::Project {
            command: ProjectCommand::Create { path: None },
        } if matches!(target, DaemonTarget::Endpoint { .. }) => {
            return Err(missing_project_path());
        }
        Command::Onboard(args) => {
            return crate::onboard::execute(args, &global, &target, auth_home).await;
        }
        Command::Daemon {
            command:
                DaemonCommand::Start {
                    timeout,
                    listen,
                    foreground,
                },
        } => {
            return crate::lifecycle::start(
                &target,
                *timeout,
                listen.as_deref(),
                *foreground,
                &global,
            )
            .await;
        }
        Command::Daemon {
            command:
                DaemonCommand::Stop {
                    timeout,
                    force,
                    keep_terminals,
                    kill_timeout,
                },
        } => {
            let value =
                crate::lifecycle::stop(&target, *timeout, *force, *keep_terminals, *kill_timeout)
                    .await?;
            return data_output(value, vec!["daemon".into()], &[], &global);
        }
        Command::Daemon {
            command:
                DaemonCommand::Restart {
                    timeout,
                    listen,
                    force,
                    kill_timeout,
                },
        } => {
            crate::lifecycle::stop(&target, *timeout, *force, false, *kill_timeout).await?;
            return crate::lifecycle::start(&target, *timeout, listen.as_deref(), false, &global)
                .await;
        }
        Command::Daemon {
            command: DaemonCommand::SetPassword { remove },
        } => {
            let value = crate::password::execute(&target, auth_home, *remove).await?;
            return data_output(value, vec!["daemon".into()], &[], &global);
        }
        Command::Status
        | Command::Daemon {
            command: DaemonCommand::Status,
        } => {
            return status(&target, auth_home, &global).await;
        }
        _ => {}
    }
    let command = match command {
        Command::Stop(args) => return stop::execute(args, &global, &target, auth_home).await,
        command => command,
    };
    let schema = match &command {
        Command::Run(a) => a.output_schema.as_deref().map(Schema::load).transpose()?,
        _ => None,
    };
    let mut client = if matches!(
        &command,
        Command::Terminal { .. }
            | Command::Script { .. }
            | Command::Ls(_)
            | Command::Project {
                command: ProjectCommand::Ls
            }
            | Command::Workspace {
                command: WorkspaceCommand::Ls { .. }
            }
    ) {
        Client::connect_with_local_identity(&target, auth_home).await?
    } else if matches!(&command, Command::Inspect(_)) {
        Client::connect_inspect(&target, auth_home).await?
    } else {
        Client::connect(&target, auth_home).await?
    };
    match command {
        Command::Ls(a) => {
            let mut request = model::list_fetch_options(&a)?;
            request["type"] = json!("fetch_agents_request");
            let entries = directory(&mut client, request).await?;
            let agents = entries
                .into_iter()
                .map(|v| decode_agent(v["agent"].clone()))
                .collect::<Result<Vec<_>, _>>()?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let data = model::list_summary(&agents, &a, now, &user_home.to_string_lossy());
            let ids = data
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|v| v["shortId"].as_str().map(str::to_owned))
                .collect();
            data_output(
                data,
                ids,
                &[
                    ("ID", "shortId"),
                    ("NAME", "name"),
                    ("PROVIDER", "provider"),
                    ("THINKING", "thinking"),
                    ("STATUS", "status"),
                    ("CWD", "cwd"),
                    ("CREATED", "created"),
                ],
                &global,
            )
        }
        Command::Inspect(a) => {
            // Inspect is read-only, so it is safe to reconnect and replay once if
            // a daemon restart races the initial handshake or the inspect RPC.
            let snapshot = match agent(&mut client, &a.id).await {
                Err(_)
                    if matches!(target, DaemonTarget::Local { .. })
                        && client.request_interrupted =>
                {
                    client = Client::connect_inspect(&target, auth_home).await?;
                    agent(&mut client, &a.id).await?
                }
                result => result?,
            };
            data_output(
                model::inspect_summary(&snapshot),
                vec![snapshot.id],
                &[],
                &global,
            )
        }
        Command::Run(a) => run(&mut client, &a, schema.as_ref(), &global).await,
        Command::Send(a) => {
            let prompt = crate::read_prompt(&a.prompt)?;
            let agent = SendPhase::ResolveAgent
                .until(send_deadline, agent(&mut client, &a.id))
                .await?;
            let receipt = send(
                &mut client,
                &agent.id,
                prompt,
                &a.image,
                a.behavior.as_deref(),
                send_deadline,
            )
            .await?;
            // Only presentation uses the caller's UUID prefix. Every RPC and
            // receipt above stays bound to the exact resolved ID, as do title
            // lookups and wait results that identify the final agent.
            let query = agent_query(&a.id);
            let display_id = if a.no_wait
                && !query.is_empty()
                && is_full_agent_id(&agent.id)
                && agent.id.starts_with(query)
            {
                query
            } else {
                &agent.id
            };
            let data = if a.no_wait {
                model::send_no_wait_summary(display_id, &receipt)
            } else {
                let response = wait(&mut client, &agent.id, Some(Duration::from_secs(600))).await?;
                if !wait_receipt_matches(&response, &agent.id) {
                    return Err(CliError::new(
                        "PROTOCOL_ERROR",
                        "Message accepted but the wait response did not match the target agent",
                    ));
                }
                send_wait_summary(&agent.id, &response)
            };
            data_output(
                data,
                vec![display_id.to_owned()],
                &[
                    ("AGENT ID", "agentId"),
                    ("STATUS", "status"),
                    ("MESSAGE", "message"),
                ],
                &global,
            )
        }
        Command::Stop(_) => unreachable!("stop dispatched before connection"),
        Command::Archive(a) => {
            let snapshot = agent(&mut client, &a.id).await?;
            if snapshot.status == "running" && !a.force {
                return Err(CliError::new(
                    "AGENT_RUNNING",
                    "Agent is running; stop it or use --force",
                ));
            }
            let response = client
                .request(
                    json!({"type":"archive_agent_request","agentId":snapshot.id}),
                    RPC_TIMEOUT,
                )
                .await?;
            data_output(
                json!({"agentId":snapshot.id,"status":"archived","archivedAt":response["archivedAt"]}),
                vec![snapshot.id],
                &[],
                &global,
            )
        }
        Command::Logs(a) => logs(&mut client, a, &global).await,
        Command::Workspace {
            command: WorkspaceCommand::Ls { background },
        } => {
            let entries = directory(&mut client, json!({"type":"fetch_workspaces_request","filter":{"includeBackground":background}})).await?;
            let ids = entries
                .iter()
                .filter_map(|v| v["id"].as_str().map(str::to_owned))
                .collect();
            data_output(
                json!(
                    entries
                        .iter()
                        .map(model::workspace_summary)
                        .collect::<Vec<_>>()
                ),
                ids,
                &[
                    ("WORKSPACE ID", "workspaceId"),
                    ("PROJECT", "project"),
                    ("NAME", "name"),
                    ("ISOLATION", "isolation"),
                    ("CWD", "cwd"),
                ],
                &global,
            )
        }
        Command::Workspace {
            command: WorkspaceCommand::Archive(a),
        } => {
            let entries = directory(&mut client, json!({"type":"fetch_workspaces_request","filter":{"includeBackground":true,"idPrefix":a.id}})).await?;
            let ws = unique_entry(&entries, "id", &a.id, "WORKSPACE_NOT_FOUND")?;
            let id = ws["id"].as_str().unwrap();
            let payload = client
                .request(
                    json!({"type":"archive_workspace_request","workspaceId":id}),
                    RPC_TIMEOUT,
                )
                .await?;
            data_output(
                json!({"workspaceId":id,"status":"archived","archivedAt":payload["archivedAt"]}),
                vec![id.to_owned()],
                &[],
                &global,
            )
        }
        Command::Project { command } => match command {
            ProjectCommand::Rename { id, name, .. } => {
                let custom_name = name.as_deref().map(str::trim);
                let payload = client.request(
                json!({"type":"project.rename.request","projectId":id,"customName":custom_name}),
                RPC_TIMEOUT,
            ).await.map_err(|mut error| {
                if error.code == "DAEMON_REQUEST_FAILED" {
                    error.code = "PROJECT_RENAME_FAILED".into();
                }
                error
            })?;
                if payload["accepted"] != true
                    || payload["projectId"] != id
                    || payload.get("customName") != Some(&json!(custom_name))
                {
                    return Err(CliError::new(
                        "PROTOCOL_ERROR",
                        "Invalid project rename response",
                    ));
                }
                data_output(
                    json!({"projectId":id,"name":payload["customName"]}),
                    vec![id],
                    &[("PROJECT ID", "projectId"), ("NAME", "name")],
                    &global,
                )
            }
            ProjectCommand::Ls => {
                let projects = project_list(&mut client).await?;
                if projects.is_empty() && global.effective_format() == Format::Table {
                    return Ok(());
                }
                data_output(
                    json!(
                        projects
                            .iter()
                            .map(model::project_summary)
                            .collect::<Vec<_>>()
                    ),
                    projects
                        .iter()
                        .filter_map(|v| v["projectId"].as_str().map(str::to_owned))
                        .collect(),
                    &[
                        ("PROJECT ID", "projectId"),
                        ("NAME", "name"),
                        ("KIND", "kind"),
                        ("PATH", "path"),
                    ],
                    &global,
                )
            }
            ProjectCommand::Create { path } => {
                project_list(&mut client).await?;
                let cwd = match target {
                    DaemonTarget::Local { .. } => {
                        user_path(path.as_deref().unwrap_or(Path::new(".")))?
                    }
                    DaemonTarget::Endpoint { .. } => path.ok_or_else(missing_project_path)?,
                };
                let payload = client
                    .request(json!({"type":"project.add.request","cwd":cwd}), RPC_TIMEOUT)
                    .await?;
                let project = &payload["project"];
                let id = project["projectId"]
                    .as_str()
                    .ok_or_else(|| CliError::new("PROTOCOL_ERROR", "Created project has no ID"))?;
                data_output(
                    model::project_summary(project),
                    vec![id.to_owned()],
                    &[
                        ("PROJECT ID", "projectId"),
                        ("NAME", "name"),
                        ("KIND", "kind"),
                        ("PATH", "path"),
                    ],
                    &global,
                )
            }
            ProjectCommand::Delete(a) => {
                let projects = project_list(&mut client).await?;
                let project = unique_entry(&projects, "projectId", &a.id, "PROJECT_NOT_FOUND")?;
                let id = project["projectId"].as_str().unwrap();
                let payload = client
                    .request(
                        json!({"type":"project.remove.request","projectId":id}),
                        RPC_TIMEOUT,
                    )
                    .await?;
                data_output(
                    json!({"projectId":id,"removedWorkspaceIds":payload["removedWorkspaceIds"]}),
                    vec![id.to_owned()],
                    &[],
                    &global,
                )
            }
        },
        Command::Import(a) => {
            let cwd = user_path(a.cwd.as_deref().unwrap_or(Path::new(".")))?;
            let payload = client.request(json!({"type":"import_agent_request","provider":a.provider.trim(),"sessionId":a.id.trim(),"cwd":cwd,"labels":object(&a.label)}), RPC_TIMEOUT).await?;
            let snapshot = decode_agent(payload["agent"].clone())?;
            data_output(
                model::run_summary(&snapshot),
                vec![snapshot.id],
                &[],
                &global,
            )
        }
        Command::Terminal { command } => terminal::execute(&mut client, command, &global).await,
        Command::Script { command } => terminal::script(&mut client, command, &global).await,
        Command::Host { command } => host(&mut client, command, &global).await,
        _ => unreachable!("normalized commands dispatched before connection"),
    }
}

fn unique_entry<'a>(
    entries: &'a [Value],
    field: &str,
    id: &str,
    code: &str,
) -> Result<&'a Value, CliError> {
    if let Some(entry) = entries.iter().find(|v| v[field] == id) {
        return Ok(entry);
    }
    let matching: Vec<_> = entries
        .iter()
        .filter(|v| v[field].as_str().is_some_and(|s| s.starts_with(id)))
        .collect();
    match matching.as_slice() {
        [entry] => Ok(entry),
        [] => Err(CliError::new(code, "Resource not found")),
        _ => Err(CliError::new(
            "AMBIGUOUS_ID",
            "Resource ID prefix is ambiguous",
        )),
    }
}

fn selected_server(client: &Client) -> Result<&str, CliError> {
    server_id(&client.info).ok_or_else(|| {
        CliError::new(
            "server_id_mismatch",
            "Missing or invalid selected host identity",
        )
    })
}

// Leave time to report an ambiguous write before a 30s caller kills the CLI.
const SEND_ACK_BUDGET: Duration = Duration::from_secs(25);

enum SendPhase<'a> {
    ResolveAgent,
    ResolveSender,
    SendMessage(&'a str),
}

impl SendPhase<'_> {
    async fn until<T>(
        self,
        deadline: Option<Instant>,
        operation: impl Future<Output = Result<T, CliError>>,
    ) -> Result<T, CliError> {
        let Some(deadline) = deadline else {
            return operation.await;
        };
        // timeout_at polls even an expired future once. Never start a write
        // after resolution or local input processing consumed the budget.
        let started = Instant::now() < deadline;
        if started && let Ok(mut result) = timeout_at(deadline, operation).await {
            // A daemon can hit its earlier deadline with a durable write in
            // flight. Correlate with the local ID even when the RPC has no echo.
            if let (Self::SendMessage(id), Err(error)) = (&self, &mut result)
                && error.code == "SEND_ACK_TIMEOUT"
            {
                error.details = Some(Self::unknown_delivery(id));
            }
            return result;
        }
        let (phase, message_id) = match self {
            Self::ResolveAgent => ("resolve_agent", None),
            Self::ResolveSender => ("resolve_sender", None),
            Self::SendMessage(id) => ("send_agent_message", started.then_some(id)),
        };
        let mut error = CliError::new(
            "SEND_ACK_TIMEOUT",
            format!(
                "Send acknowledgement timed out after {}s",
                SEND_ACK_BUDGET.as_secs()
            ),
        );
        error.details = Some(match message_id {
            Some(id) => Self::unknown_delivery(id),
            None => format!("Message was not sent. phase={phase}"),
        });
        Err(error)
    }

    fn unknown_delivery(id: &str) -> String {
        format!(
            "Delivery outcome unknown. Check the agent timeline and queue before retrying. phase=send_agent_message messageId={id}"
        )
    }
}

async fn send(
    client: &mut Client,
    id: &str,
    text: String,
    image: &[PathBuf],
    behavior: Option<&str>,
    deadline: Option<Instant>,
) -> Result<Value, CliError> {
    // The upstream SDK assigns a fresh message ID per logical send. Node uses
    // it both for admission deduplication and for the canonical user timeline row.
    let message_id = uuid::Uuid::new_v4().to_string();
    let mut request = json!({"type":"send_agent_message_request","agentId":id,"text":text,"messageId":message_id});
    if !image.is_empty() {
        request["images"] = images(image)?;
    }
    if let Some(caller) = std::env::var_os("PASEO_AGENT_ID").filter(|id| !id.is_empty()) {
        let caller = caller
            .to_str()
            .ok_or_else(|| CliError::new("INVALID_REQUEST", "Invalid agent sender identity"))?;
        // Both CLI releases apply JS trim to the environment only. Keep an
        // invalid result for MessageOrigin::parse to reject before sending.
        request["sourceAgentId"] = json!(agent_query(caller));
    }
    let origin = MessageOrigin::parse(&request)
        .map_err(|reason| CliError::new("INVALID_REQUEST", reason))?;
    if let Some(behavior) = origin
        .negotiate(&client.info["features"], behavior)
        .map_err(|reason| {
            CliError::new(
                "unsupported_capability",
                format!("CLI stopped before sending. {reason}"),
            )
        })?
    {
        request["activeTurnBehavior"] = json!(behavior);
    }
    // An unqualified sender belongs to this exact daemon. Never follow a
    // prefix, fetch from a fallback host, or turn a missing sender into a user.
    if let Some(source) = request["sourceAgentId"].as_str() {
        selected_server(client)?;
        let fetched = SendPhase::ResolveSender
            .until(
                deadline,
                client.request(
                    json!({"type":"fetch_agent_request","agentId":source}),
                    RPC_TIMEOUT,
                ),
            )
            .await?;
        if fetched["agent"]["id"] != source || !fetched["agent"]["archivedAt"].is_null() {
            return Err(CliError::new(
                "permission_denied",
                "Expected a live sender on the selected host",
            ));
        }
    }
    let ack_deadline = deadline.filter(|_| client.info["features"]["sendAckTimeout"] == true);
    if let Some(deadline) = ack_deadline {
        // Reserve time for the receipt to travel back within the CLI deadline.
        let remaining = deadline.saturating_duration_since(Instant::now());
        request["sendAckTimeoutMs"] =
            json!(remaining.saturating_sub(Duration::from_secs(2)).as_millis());
    }
    let receipt = SendPhase::SendMessage(&message_id)
        .until(deadline, client.request(request, AGENT_START_RPC_TIMEOUT))
        .await?;
    if !send_receipt_matches(&receipt, id, Some(&message_id))
        || receipt["accepted"] != true
        || (receipt["startupPending"] == true
            && (ack_deadline.is_none() || receipt["messageId"] != message_id))
    {
        return Err(CliError::new(
            "PROTOCOL_ERROR",
            "Invalid agent send receipt",
        ));
    }
    Ok(receipt)
}

fn images(paths: &[PathBuf]) -> Result<Value, CliError> {
    use base64::Engine;
    paths.iter().map(|path| {
        let bytes = std::fs::read(path).map_err(|_| CliError::new("IMAGE_READ_ERROR", "Cannot read image file"))?;
        let mime = match path.extension().and_then(|s| s.to_str()).unwrap_or("").to_ascii_lowercase().as_str() {
            "png" => "image/png", "gif" => "image/gif", "webp" => "image/webp", "jpg" | "jpeg" => "image/jpeg",
            _ => return Err(CliError::new("IMAGE_READ_ERROR", "Unsupported image type")),
        };
        Ok(json!({"data":base64::engine::general_purpose::STANDARD.encode(bytes),"mimeType":mime}))
    }).collect::<Result<Vec<_>,_>>().map(Value::Array)
}

const WAIT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

async fn wait(
    client: &mut Client,
    id: &str,
    deadline: Option<Duration>,
) -> Result<Value, CliError> {
    // Long waits have a transport deadline as well as a server deadline. Use a large finite budget for no-limit runs.
    let deadline = deadline.unwrap_or(Duration::from_secs(31_536_000));
    client
        .request_with_heartbeat(
            json!({"type":"wait_for_finish_request","agentId":id,"timeoutMs":deadline.as_millis() as u64}),
            deadline + Duration::from_secs(5),
            WAIT_HEARTBEAT_INTERVAL,
            &format!("workerId={id}"),
        )
        .await
}

fn wait_failure(response: &Value) -> Option<CliError> {
    if response["status"] != "error" {
        return None;
    }
    let message = response["error"]
        .as_str()
        .unwrap_or("Agent turn failed without a diagnostic");
    Some(turn_error(message, "AGENT_TURN_FAILED"))
}

// Only the daemon's liveness marker overrides the caller's error contract.
fn turn_error(message: &str, default_code: &str) -> CliError {
    let code = if message.starts_with("WORKER_LIVENESS_TIMEOUT:") {
        "WORKER_LIVENESS_TIMEOUT"
    } else {
        default_code
    };
    CliError::new(code, message)
}

pub fn send_wait_summary(id: &str, response: &Value) -> Value {
    let id = response["final"]["id"].as_str().unwrap_or(id);
    let (status, message) = match response["status"].as_str() {
        Some("timeout") => ("timeout", "Timed out waiting for agent to finish"),
        Some("permission") => ("permission", "Agent is waiting for permission"),
        Some("error") => (
            "error",
            response["error"]
                .as_str()
                .unwrap_or("Agent finished with error"),
        ),
        _ => ("completed", "Agent completed processing the message"),
    };
    json!({"agentId":id,"status":status,"message":message})
}

async fn run(
    client: &mut Client,
    a: &RunArgs,
    schema: Option<&Schema>,
    global: &GlobalArgs,
) -> Result<(), CliError> {
    let cwd = user_path(a.cwd.as_deref().unwrap_or(Path::new(".")))?;
    let (provider, model) = provider_and_model(a)?;
    let mut config = json!({"provider":provider,"cwd":cwd});
    for (key, value) in [
        ("model", model.as_deref()),
        ("title", a.title.as_deref()),
        ("thinkingOptionId", a.thinking.as_deref().map(str::trim)),
        ("modeId", a.mode.as_deref()),
    ] {
        if let Some(value) = value {
            config[key] = json!(value);
        }
    }
    let workspace_env = std::env::var("PASEO_WORKSPACE_ID")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let workspace_id = a.workspace.as_ref().or(workspace_env.as_ref());
    let initial_prompt = schema.map_or_else(|| a.prompt.clone(), |s| s.prompt(&a.prompt));
    let mut request = json!({"type":"agent.create.request","config":config,"labels":object(&a.label),"initialPrompt":initial_prompt});
    if let Some(schema) = schema {
        request["outputSchema"] = schema.value.clone();
    }
    if !a.env.is_empty() {
        request["env"] = object(&a.env);
    }
    if !a.image.is_empty() {
        request["images"] = images(&a.image)?;
    }
    if let Ok(caller) = std::env::var("PASEO_AGENT_ID")
        && !caller.trim().is_empty()
    {
        request["callerAgentId"] = json!(caller);
    }
    let worktree = a.new_workspace.as_deref() == Some("worktree") || a.worktree.is_some();
    if let Some(workspace_id) = workspace_id.filter(|_| !worktree && a.new_workspace.is_none()) {
        let entries = directory(
            client,
            json!({"type":"fetch_workspaces_request","filter":{"includeBackground":true}}),
        )
        .await?;
        let ws = unique_entry(&entries, "id", workspace_id, "WORKSPACE_NOT_FOUND")?;
        request["workspaceId"] = ws["id"].clone();
        request["config"]["cwd"] = ws["workspaceDirectory"].clone();
    } else {
        let source = workspace_source(a, &cwd)?;
        let ws = client
            .request(
                json!({"type":"workspace.create.request","source":source}),
                RPC_TIMEOUT,
            )
            .await?;
        request["workspaceId"] = ws["workspace"]["id"].clone();
        request["config"]["cwd"] = ws["workspace"]["workspaceDirectory"].clone();
    }
    let payload = match client
        .request(request.clone(), AGENT_START_RPC_TIMEOUT)
        .await
    {
        Ok(value) => value,
        Err(error)
            if client.info["features"]["creationLifecycle"] == false
                && client.info["version"] == env!("CARGO_PKG_VERSION")
                && error.code == "UNSUPPORTED_REQUEST"
                && error.message == "Agent launch and worktree setup are not integrated yet"
                && a.image.is_empty() =>
        {
            request.as_object_mut().unwrap().remove("initialPrompt");
            let payload = client.request(request, AGENT_START_RPC_TIMEOUT).await?;
            let id = payload["agent"]["id"]
                .as_str()
                .ok_or_else(|| CliError::new("PROTOCOL_ERROR", "Created agent has no ID"))?
                .to_owned();
            if let Err(mut error) = send(client, &id, initial_prompt.clone(), &[], None, None).await
            {
                error.details = Some(format!(
                    "Agent {id} was created but prompt delivery failed; inspect it before retrying"
                ));
                return Err(error);
            }
            let mut payload = payload;
            payload["agent"] = serde_json::to_value(agent(client, &id).await?).unwrap();
            payload
        }
        Err(error) => return Err(error),
    };
    let mut snapshot = decode_agent(payload["agent"].clone())?;
    let mut summary = model::run_summary(&snapshot);
    if let Some(schema) = schema {
        let value = structured_response(
            client,
            &snapshot.id,
            schema,
            &initial_prompt,
            a.wait_timeout.as_deref().map(duration).transpose()?,
        )
        .await?;
        summary["status"] = json!("completed");
        let data = if global.effective_format() == Format::Table {
            summary
        } else {
            value
        };
        return data_output(data, vec![snapshot.id], RUN_COLUMNS, global);
    }
    if !a.no_wait {
        let response = wait(
            client,
            &snapshot.id,
            a.wait_timeout.as_deref().map(duration).transpose()?,
        )
        .await?;
        if let Some(error) = wait_failure(&response) {
            return Err(error);
        }
        if response["final"].is_object() {
            snapshot = decode_agent(response["final"].clone())?;
        }
        summary = model::run_summary(&snapshot);
        summary["status"] = json!(if response["status"] == "idle" {
            "completed"
        } else {
            response["status"].as_str().unwrap_or("error")
        });
    }
    data_output(summary, vec![snapshot.id], RUN_COLUMNS, global)
}

const RUN_COLUMNS: &[(&str, &str)] = &[
    ("AGENT ID", "agentId"),
    ("STATUS", "status"),
    ("PROVIDER", "provider"),
    ("CWD", "cwd"),
    ("TITLE", "title"),
];

async fn structured_response(
    client: &mut Client,
    id: &str,
    schema: &Schema,
    base_prompt: &str,
    deadline: Option<Duration>,
) -> Result<Value, CliError> {
    for attempt in 0..=structured::MAX_RETRIES {
        let result = wait(client, id, deadline).await?;
        let message = match result["status"].as_str() {
            Some("idle") => None,
            Some("timeout") => Some("Timed out waiting for structured output"),
            Some("permission") => {
                Some("Agent is waiting for permission before producing structured output")
            }
            Some("error") => {
                let message = result["error"]
                    .as_str()
                    .unwrap_or("Agent failed before producing structured output");
                return Err(turn_error(message, "OUTPUT_SCHEMA_FAILED"));
            }
            _ => {
                return Err(CliError::new(
                    "PROTOCOL_ERROR",
                    "Invalid structured run completion status",
                ));
            }
        };
        if let Some(message) = message {
            return Err(CliError::new("OUTPUT_SCHEMA_FAILED", message));
        }
        let response = match result["lastMessage"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(text) => text.to_owned(),
            None => {
                let page = client.request(json!({"type":"fetch_agent_timeline_request","agentId":id,"direction":"tail","limit":200,"projection":"projected"}), RPC_TIMEOUT).await?;
                page["entries"]
                    .as_array()
                    .and_then(|entries| {
                        entries.iter().rev().find_map(|entry| {
                            (entry["item"]["type"] == "assistant_message")
                                .then(|| {
                                    entry["item"]["text"]
                                        .as_str()
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                })
                                .flatten()
                        })
                    })
                    .unwrap_or("")
                    .to_owned()
            }
        };
        if response.is_empty() {
            return Err(CliError::new(
                "OUTPUT_SCHEMA_FAILED",
                "Agent finished without a structured output message",
            ));
        }
        match schema.validate_response(&response) {
            Ok(value) => return Ok(value),
            Err(errors) if attempt == structured::MAX_RETRIES => {
                return Err(structured::failed(errors));
            }
            Err(errors) => {
                // A new logical correction, never a transport retry of an uncertain write.
                send(
                    client,
                    id,
                    structured::retry_prompt(base_prompt, &errors),
                    &[],
                    None,
                    None,
                )
                .await?;
            }
        }
    }
    unreachable!("bounded structured response loop returns on its final attempt")
}

/// A hello can succeed even if the request dispatcher has stopped serving.
/// Only legacy peers without the status RPC are ready on hello alone.
async fn probe_status(
    target: &DaemonTarget,
    auth_home: &Path,
) -> Result<(Value, Option<Value>), CliError> {
    let mut client = Client::connect(target, auth_home).await?;
    if client.info["features"]["daemonStatusRpc"] != true {
        return Ok((client.info, None));
    }
    let local = matches!(target, DaemonTarget::Local { .. });
    let budget = if local {
        Duration::from_secs(5)
    } else {
        RPC_TIMEOUT
    };
    let details = client
        .request(json!({"type":"daemon.get_status.request"}), budget)
        .await
        .map_err(|error| {
            if !local {
                return error;
            }
            // A peer can supply arbitrary RPC error text and codes. Never echo
            // them into a local health report or suggest retrying a mutation.
            match error.code.as_str() {
                "DAEMON_REQUEST_TIMEOUT" => {
                    CliError::new("DAEMON_REQUEST_TIMEOUT", "Daemon status request timed out")
                }
                "DAEMON_CONNECTION_LOST" => CliError::new(
                    "DAEMON_CONNECTION_LOST",
                    "Daemon closed the connection during the status request",
                ),
                _ => CliError::new("DAEMON_STATUS_FAILED", "Daemon status request failed"),
            }
        })?;
    Ok((client.info, Some(details)))
}

async fn status(
    target: &DaemonTarget,
    auth_home: &Path,
    global: &GlobalArgs,
) -> Result<(), CliError> {
    let mut data = match target {
        DaemonTarget::Local { home } => {
            let instance = read_instance(home)?;
            let live = instance.as_ref().is_some_and(crate::lifecycle::is_alive);
            json!({"home":home,"pid":instance.as_ref().and_then(|v|v.get("pid")),"startedAt":instance.as_ref().and_then(|v|v.get("startedAt")),"listen":instance.as_ref().and_then(|v|v.get("listen")),
                "hostname":instance.as_ref().and_then(|v|v.get("hostname")),"configuredListen":"127.0.0.1:0","localDaemon":if live {"not_ready"}else{"stopped"},"desktopManaged":false,"logPath":home.join("daemon.log"),"connectedDaemon":"not_probed"})
        }
        DaemonTarget::Endpoint { address } => json!({"host":address}),
    };
    if matches!(target, DaemonTarget::Endpoint { .. }) || data["localDaemon"] == "not_ready" {
        match probe_status(target, auth_home).await {
            Ok((info, details)) => {
                data["connectedDaemon"] = json!("reachable");
                if matches!(target, DaemonTarget::Local { .. }) {
                    data["localDaemon"] = json!("running");
                }
                data["serverId"] = info["serverId"].clone();
                data["daemonVersion"] = info["version"].clone();
                if let Some(details) = details {
                    for (output, input) in [
                        ("daemonVersion", "version"),
                        ("workerPid", "pid"),
                        ("daemonNode", "nodePath"),
                        ("providers", "providers"),
                        ("relay", "relay"),
                        ("tailscale", "tailscale"),
                        ("extraListeners", "extraListeners"),
                        ("terminals", "terminalsUnavailable"),
                    ] {
                        if let Some(value) = details.get(input) {
                            data[output] = value.clone();
                        }
                    }
                } else {
                    data["note"] = json!(
                        "Status details unavailable: daemon does not advertise daemonStatusRpc"
                    );
                }
            }
            Err(error) if matches!(target, DaemonTarget::Local { .. }) => {
                data["connectedDaemon"] = json!(match error.code.as_str() {
                    "AUTH_FAILED" => "auth_failed",
                    "AUTH_REQUIRED" => "auth_required",
                    _ => "unreachable",
                });
                data["reasonCode"] = json!(error.code);
                data["note"] = json!(error.message);
            }
            Err(error) => return Err(error),
        }
    }
    data_output(data, vec!["daemon".into()], &[], global)
}

// Both Node releases return HostSummary. Decode only the public fields so a
// peer cannot accidentally return its private connection in CLI output.
fn host_summary(value: &Value) -> Result<paseo_protocol::HostSummary, CliError> {
    let host = serde_json::from_value::<paseo_protocol::HostSummary>(value.clone())
        .map_err(|_| CliError::new("PROTOCOL_ERROR", "Invalid host registration"))?;
    if host.registration_id.is_empty() || host.source.id.is_empty() || host.source.key.is_empty() {
        return Err(CliError::new(
            "PROTOCOL_ERROR",
            "Missing host registration identity",
        ));
    }
    Ok(host)
}

async fn host(
    client: &mut Client,
    command: HostCommand,
    global: &GlobalArgs,
) -> Result<(), CliError> {
    if client.info["features"]["connectedHosts"] != true {
        return Err(CliError::new(
            "unsupported_capability",
            "CLI stopped before the host request. Update the managing daemon to use connected hosts (connectedHosts).",
        ));
    }
    let manager = selected_server(client)?.to_owned();
    if let HostCommand::Add {
        connection,
        label,
        meta,
    } = command
    {
        let mut input = json!({"connection":connection,"metadata":object(&meta)});
        if let Some(label) = label {
            input["label"] = json!(label);
        }
        let response = client
            .request(
                json!({"type":"hosts.add.request","input":input}),
                RPC_TIMEOUT,
            )
            .await?;
        let host = host_summary(&response["host"])?;
        return data_output(json!(host), vec![host.registration_id], &[], global);
    }
    let response = client
        .request(json!({"type":"hosts.list.request"}), RPC_TIMEOUT)
        .await?;
    if response["directory"]["self"]["serverId"] != manager {
        return Err(CliError::new(
            "server_id_mismatch",
            "Host directory does not belong to the managing daemon",
        ));
    }
    let hosts = response["directory"]["hosts"]
        .as_array()
        .ok_or_else(|| CliError::new("PROTOCOL_ERROR", "Invalid hosts directory"))?
        .iter()
        .map(host_summary)
        .collect::<Result<Vec<_>, _>>()?;
    let mut registrations = BTreeSet::new();
    if hosts
        .iter()
        .any(|h| !registrations.insert(&h.registration_id))
    {
        return Err(CliError::new(
            "PROTOCOL_ERROR",
            "Duplicate host registration",
        ));
    }
    if matches!(command, HostCommand::Ls) {
        return data_output(
            json!(hosts),
            hosts.iter().map(|h| h.registration_id.clone()).collect(),
            &[
                ("ID", "registrationId"),
                ("LABEL", "label"),
                ("SERVER", "serverId"),
                ("ENABLED", "enabled"),
                ("STATUS", "status"),
            ],
            global,
        );
    }
    let id = match &command {
        HostCommand::Inspect(a)
        | HostCommand::Enable(a)
        | HostCommand::Disable(a)
        | HostCommand::Rm(a) => &a.id,
        HostCommand::Update { id, .. } => id,
        _ => unreachable!(),
    };
    let old = hosts
        .into_iter()
        .find(|h| h.registration_id == *id)
        .ok_or_else(|| CliError::new("host_unknown", "Unknown host registration"))?;
    let result = if matches!(command, HostCommand::Inspect(_)) {
        old
    } else if matches!(command, HostCommand::Rm(_)) {
        client
            .request(
                json!({"type":"hosts.remove.request","registrationId":id}),
                RPC_TIMEOUT,
            )
            .await?;
        old
    } else {
        let mut patch = json!({});
        match &command {
            HostCommand::Enable(_) => patch["enabled"] = json!(true),
            HostCommand::Disable(_) => patch["enabled"] = json!(false),
            HostCommand::Update {
                label,
                connection,
                replace_identity,
                meta,
                remove_meta,
                ..
            } => {
                if let Some(label) = label {
                    patch["label"] = if label.is_empty() {
                        Value::Null
                    } else {
                        json!(label)
                    };
                }
                if let Some(connection) = connection {
                    patch["connection"] = json!(connection);
                }
                if *replace_identity {
                    patch["replaceIdentity"] = json!(true);
                }
                if !meta.is_empty() || !remove_meta.is_empty() {
                    let mut metadata = old.metadata.clone();
                    for (k, v) in meta {
                        metadata.insert(k.clone(), v.clone());
                    }
                    for k in remove_meta {
                        metadata.remove(k);
                    }
                    patch["metadata"] = json!(metadata);
                }
            }
            _ => unreachable!(),
        }
        let updated = client
            .request(
                json!({"type":"hosts.update.request","registrationId":id,"patch":patch}),
                RPC_TIMEOUT,
            )
            .await?;
        let updated = host_summary(&updated["host"])?;
        if updated.registration_id != old.registration_id || updated.source != old.source {
            return Err(CliError::new(
                "PROTOCOL_ERROR",
                "Host update returned a different registration or source",
            ));
        }
        if patch["replaceIdentity"] != true
            && old.server_id.as_ref().is_some()
            && updated.server_id != old.server_id
        {
            return Err(CliError::new(
                "server_id_mismatch",
                "Host update returned a different destination identity",
            ));
        }
        updated
    };
    data_output(json!(result), vec![id.clone()], &[], global)
}

async fn history(
    client: &mut Client,
    id: &str,
    a: &LogsArgs,
) -> Result<(Vec<Value>, Option<Value>), CliError> {
    let tail = if a.filter.is_some() { None } else { a.tail };
    let mut reader = HistoryReader::new(
        if a.tail == Some(0) { Some(0) } else { tail },
        a.since.as_deref().and_then(model::timestamp_ms),
    );
    let mut end = None;
    while let Some(page) = reader.request() {
        let mut request = json!({"type":"fetch_agent_timeline_request","agentId":id,"direction":if page.before.is_some(){"before"}else{"tail"},"limit":page.limit,"projection":"projected"});
        if let Some(cursor) = page.before {
            request["cursor"] = serde_json::to_value(cursor).unwrap();
        }
        let payload = match client.request(request, RPC_TIMEOUT).await {
            Ok(payload) => payload,
            Err(e) => {
                if reader.retry_after_page_size_error(&e)? {
                    continue;
                }
                return Err(e);
            }
        };
        if end.is_none() {
            end = payload.get("endCursor").filter(|v| !v.is_null()).cloned();
        }
        let page: Page = serde_json::from_value(payload)
            .map_err(|_| CliError::new("PROTOCOL_ERROR", "Invalid timeline page"))?;
        reader.accept_page(page)?;
    }
    Ok((reader.finish()?, end))
}
fn render_log_item(item: &Value, format: Format) -> String {
    if matches!(format, Format::Json | Format::Yaml) {
        item.to_string()
    } else {
        crate::activity::format_item(item)
    }
}

fn print_log(item: &Value, global: &GlobalArgs, filter: Option<&str>) -> Result<(), CliError> {
    if !timeline::matches_filter(item, filter) {
        return Ok(());
    }
    let text = render_log_item(item, global.effective_format());
    if text.is_empty() {
        return Ok(());
    }
    writeln!(std::io::stdout().lock(), "{text}")
        .map_err(|_| CliError::new("OUTPUT_FAILED", "Cannot write log output"))
}
async fn logs(client: &mut Client, mut a: LogsArgs, global: &GlobalArgs) -> Result<(), CliError> {
    let snapshot = agent(client, &a.id).await?;
    if !a.follow {
        let (items, _) = history(client, &snapshot.id, &a).await?;
        let data = timeline::logs_snapshot(&snapshot.id, &items, a.filter.as_deref(), a.tail);
        if global.effective_format() == Format::Table {
            for item in data["items"].as_array().unwrap() {
                print_log(item, global, None)?;
            }
            return Ok(());
        }
        return data_output(data, vec![], &[], global);
    }
    // Subscribe before history so events committed during pagination cannot be lost.
    client.retain_events = true;
    client
        .request(
            json!({"type":"agent.timeline.set_subscription.request","agentIds":[snapshot.id]}),
            RPC_TIMEOUT,
        )
        .await?;
    a.tail = Some(a.tail.unwrap_or(10));
    // Even --tail 0 needs a snapshot boundary so events buffered during the
    // history read are not replayed as new output.
    let display_tail = a.tail;
    if display_tail == Some(0) {
        a.tail = Some(1);
    }
    let (items, mut cursor) = history(client, &snapshot.id, &a).await?;
    for item in
        timeline::logs_snapshot(&snapshot.id, &items, a.filter.as_deref(), display_tail)["items"]
            .as_array()
            .unwrap()
    {
        print_log(item, global, None)?;
    }
    let mut interrupt =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .map_err(|_| CliError::new("SIGNAL_FAILED", "Cannot listen for interrupt"))?;
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|_| CliError::new("SIGNAL_FAILED", "Cannot listen for terminate"))?;
    // A closed diagnostic pipe must not interrupt delivery to stdout.
    let _ = writeln!(
        std::io::stderr().lock(),
        "--- Following logs; Ctrl+C to stop ---"
    );
    loop {
        let event = tokio::select! { value = client.event() => value?, _ = interrupt.recv() => return Ok(()), _ = terminate.recv() => return Ok(()) };
        if event["type"] == "agent.timeline.replacement" || event["type"] == "agent.timeline.error"
        {
            return Err(CliError::new(
                "TIMELINE_CHANGED",
                "Timeline observation stopped; retry the command",
            ));
        }
        if event["type"] != "agent_stream"
            || event["payload"]["agentId"] != snapshot.id
            || event["payload"]["event"]["type"] != "timeline"
        {
            continue;
        }
        let payload = &event["payload"];
        let seq = payload["seq"]
            .as_u64()
            .filter(|seq| *seq > 0)
            .ok_or_else(|| CliError::new("PROTOCOL_ERROR", "Timeline event has no sequence"))?;
        if let Some(cursor) = &cursor {
            if payload["epoch"] != cursor["epoch"] {
                return Err(CliError::new(
                    "TIMELINE_CHANGED",
                    "Timeline epoch changed while following logs",
                ));
            }
            let previous = cursor["seq"].as_u64().unwrap_or(0);
            if seq <= previous {
                continue;
            }
            if seq != previous + 1 {
                return Err(CliError::new(
                    "TIMELINE_GAP",
                    "Timeline sequence skipped while following logs; retry the command",
                ));
            }
        }
        cursor = Some(json!({"epoch":payload["epoch"],"seq":seq}));
        if payload["event"]["type"] == "timeline"
            && a.since
                .as_deref()
                .and_then(model::timestamp_ms)
                .is_none_or(|since| {
                    payload["timestamp"]
                        .as_str()
                        .and_then(model::timestamp_ms)
                        .is_some_and(|t| t >= since)
                })
        {
            print_log(&payload["event"]["item"], global, a.filter.as_deref())?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_rendering_keeps_machine_items_and_labels_plain_tool_calls() {
        let item = json!({
            "type": "tool_call",
            "name": "bash",
            "detail": {"type": "shell", "command": "cargo test -p paseo-cli"}
        });
        assert_eq!(render_log_item(&item, Format::Json), item.to_string());
        assert_eq!(render_log_item(&item, Format::Yaml), item.to_string());
        assert_eq!(
            render_log_item(&item, Format::Table),
            "[Shell] cargo test -p paseo-cli"
        );
    }

    /// Incident-time watchdog predicate (agent-swarm 94fc6ac `is_paseo_tool_log_line`):
    /// only a `[Tag] detail` line counted as a real tool call, raw JSON never did.
    fn watchdog_counts_tool_call(line: &str) -> bool {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix('[') else {
            return false;
        };
        let Some((tag, _)) = rest.split_once(']') else {
            return false;
        };
        let tag = tag.trim();
        !tag.is_empty()
            && tag
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '-'))
            && ![
                "user",
                "thinking",
                "error",
                "message received",
                "xc-retry",
                "thought",
                "assistant",
                "paseo-rollover",
            ]
            .contains(&tag.to_ascii_lowercase().as_str())
    }

    #[test]
    fn legacy_plain_json_output_was_invisible_to_the_480s_idle_watchdog() {
        let items = [
            json!({
                "type": "tool_call",
                "callId": "call-1",
                "name": "bash",
                "status": "completed",
                "detail": {"type": "shell", "command": "cargo test -p paseo-cli"},
                "error": null
            }),
            json!({
                "type": "tool_call",
                "callId": "call-2",
                "name": "read",
                "status": "completed",
                "detail": {"type": "read", "filePath": "crates/paseo-cli/src/execute.rs"},
                "error": null
            }),
        ];
        for item in &items {
            // Pre-fix plain output was the raw JSON item, which the watchdog ignored.
            assert!(!watchdog_counts_tool_call(&item.to_string()), "{item}");
            let fixed = render_log_item(item, Format::Table);
            assert!(watchdog_counts_tool_call(&fixed), "{fixed}");
        }
        // Reasoning stays informative but must not be mistaken for a tool call.
        let thought = render_log_item(
            &json!({"type": "reasoning", "text": "waiting for the command"}),
            Format::Table,
        );
        assert_eq!(thought, "[Thought] waiting for the command");
        assert!(!watchdog_counts_tool_call(&thought));
    }
}

#[cfg(test)]
#[path = "execute_tests.rs"]
mod execute_tests;

#[cfg(test)]
mod worker_wait_tests {
    use super::*;

    #[test]
    fn worker_liveness_failure_uses_a_stable_cli_code_and_keeps_context() {
        let response = json!({
            "status":"error",
            "error":"WORKER_LIVENESS_TIMEOUT: provider idle timeout (workerId=worker-123, roundId=round-456, lastActivityAtUnixMs=1700000000123, waitingPhase=provider_event_stream, reason=provider_idle_timeout)"
        });
        let error = wait_failure(&response).expect("failed run must be a CLI error");
        assert_eq!(error.code, "WORKER_LIVENESS_TIMEOUT");
        assert!(error.message.contains("workerId=worker-123"));
        assert!(error.message.contains("roundId=round-456"));
        assert!(error.message.contains("waitingPhase=provider_event_stream"));
    }

    #[test]
    fn other_failed_turns_keep_the_generic_stable_cli_code() {
        let response = json!({"status":"error","error":"provider rejected the request"});
        let error = wait_failure(&response).expect("failed run must be a CLI error");
        assert_eq!(error.code, "AGENT_TURN_FAILED");
        assert_eq!(error.message, "provider rejected the request");
    }

    #[test]
    fn successful_wait_has_no_cli_failure() {
        assert!(wait_failure(&json!({"status":"idle"})).is_none());
    }
}
