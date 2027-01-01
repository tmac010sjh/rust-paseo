//! SDK access to persisted schedules. No timer or provider is started here.
use super::{DispatchError, Result, SessionDispatcher, reply, text};
use crate::discovery_query::trim;
use paseo_protocol::{
    DaemonSessionMessageScheduleListResponsePayloadSchedulesItem as Summary,
    DaemonSessionMessageScheduleListResponsePayloadSchedulesItemTarget as Target, Nullable,
    Optional, host_operator::is_full_agent_id,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fs, io::ErrorKind, os::unix::fs::OpenOptionsExt, path::Path};

#[derive(Deserialize, Serialize)]
struct Schedule {
    #[serde(flatten)]
    summary: Summary,
    runs: Vec<Run>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Run {
    id: String,
    scheduled_for: String,
    started_at: String,
    ended_at: Nullable<String>,
    status: RunStatus,
    agent_id: Nullable<String>,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    workspace_id: Optional<Nullable<String>>,
    output: Nullable<String>,
    error: Nullable<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum RunStatus {
    Running,
    Succeeded,
    Failed,
}

fn failed(message: impl Into<std::borrow::Cow<'static, str>>) -> DispatchError {
    DispatchError::coded("schedule_request_failed", message)
}

fn storage_error(_: impl Sized) -> DispatchError {
    failed("Schedule storage operation failed")
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn check_dir(dir: &Path) -> Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) if meta.is_dir() => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        _ => Err(failed("Invalid schedule directory")),
    }
}

fn read(path: &Path) -> Result<Option<Schedule>> {
    let file = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(storage_error(e)),
    };
    if !file.metadata().map_err(storage_error)?.is_file() {
        return Err(failed("Invalid schedule file"));
    }
    let parsed = serde_json::from_reader::<_, Schedule>(std::io::BufReader::new(file));
    Ok(parsed.ok().filter(|s| {
        valid_id(&s.summary.id)
            && path.file_stem() == Some(s.summary.id.as_ref())
            && s.runs
                .iter()
                .all(|run| run.agent_id.as_ref().is_none_or(|id| is_full_agent_id(id)))
    }))
}

pub(super) async fn list(home: &Path, request_id: &str) -> Result<Value> {
    let dir = home.join("schedules");
    let schedules = tokio::task::spawn_blocking(move || {
        check_dir(&dir)?;
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(storage_error(e)),
        };
        let mut summaries = Vec::new();
        for entry in entries {
            let entry = entry.map_err(storage_error)?;
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "json")
                && entry.file_type().map_err(storage_error)?.is_file()
                && let Some(record) = read(&path)?
            {
                summaries.push(record.summary);
            }
        }
        summaries.sort_by(|a, b| (&a.created_at, &a.id).cmp(&(&b.created_at, &b.id)));
        Ok(summaries)
    })
    .await
    .map_err(storage_error)??;
    Ok(reply(
        "schedule/list/response",
        json!({
            "requestId":request_id, "schedules":schedules, "error":null
        }),
    ))
}

pub(super) fn is_history_request(kind: &str) -> bool {
    matches!(
        kind,
        "schedule/inspect"
            | "schedule/logs"
            | "schedule/update"
            | "schedule/delete"
            | "schedule/pause"
            | "schedule/resume"
    )
}

pub(super) async fn history(daemon: &SessionDispatcher, request: Value) -> Result<Value> {
    let kind = text(&request, "type")?;
    let id = text(&request, "scheduleId")?;
    text(&request, "requestId")?;
    if !valid_id(id) {
        return Err(failed(format!("Invalid schedule id: {}", json!(id))));
    }
    let dir = daemon.storage().home.path().join("schedules");
    let guard = if matches!(kind, "schedule/update" | "schedule/delete") {
        Some(daemon.schedule_locks.lock(id.to_owned()).await)
    } else {
        None
    };
    tokio::task::spawn_blocking(move || {
        // Keep the lock through rename/unlink even if the client disconnects.
        let _guard = guard;
        check_dir(&dir)?;
        let id = text(&request, "scheduleId")?;
        let path = dir.join(format!("{id}.json"));
        let kind = text(&request, "type")?;
        let mut payload = json!({"requestId":request["requestId"],"error":null});
        if kind == "schedule/delete" {
            match fs::remove_file(&path) {
                Ok(()) => fs::File::open(dir)
                    .and_then(|f| f.sync_all())
                    .map_err(storage_error)?,
                Err(e) if e.kind() == ErrorKind::NotFound => (),
                Err(e) => return Err(storage_error(e)),
            }
            payload["scheduleId"] = json!(id);
        } else {
            let mut record =
                read(&path)?.ok_or_else(|| failed(format!("Schedule not found: {id}")))?;
            match kind {
                "schedule/logs" => {
                    record.runs.sort_by(|a, b| a.started_at.cmp(&b.started_at));
                    payload["runs"] = json!(record.runs);
                }
                "schedule/inspect" => payload["schedule"] = json!(record),
                "schedule/update" => {
                    edit(&mut record.summary, &request)?;
                    // Node uses JSON.stringify(record, null, 2) without a final newline.
                    let bytes = serde_json::to_vec_pretty(&record).map_err(storage_error)?;
                    paseo_storage::write_file_atomic(&path, &bytes).map_err(storage_error)?;
                    payload["schedule"] = json!(record);
                }
                "schedule/pause" | "schedule/resume"
                    if record.summary.status.as_str() == "completed" =>
                {
                    return Err(failed(format!("Schedule {id} is already completed")));
                }
                _ => {
                    return Err(DispatchError::unsupported(
                        "Schedule execution is unavailable",
                    ));
                }
            }
        }
        Ok(reply(&format!("{kind}/response"), payload))
    })
    .await
    .map_err(storage_error)?
}

fn edit(summary: &mut Summary, request: &Value) -> Result<()> {
    if request.get("prompt").is_some() {
        let prompt = trim(text(request, "prompt")?);
        if prompt.is_empty() {
            return Err(failed("Schedule prompt is required"));
        }
        summary.prompt = prompt.to_owned();
    }
    if let Some(name) = request.get("name") {
        summary.name = match name {
            Value::Null => Nullable::Null,
            Value::String(s) if trim(s).is_empty() => Nullable::Null,
            Value::String(s) => Nullable::Value(trim(s).to_owned()),
            _ => return Err(failed("Invalid schedule name")),
        };
    }
    if request.get("newAgentConfig").is_some() && matches!(summary.target, Target::Agent(_)) {
        return Err(failed(
            "new-agent config updates are only valid for new-agent target schedules",
        ));
    }
    if request.get("cadence").is_some() || request.get("newAgentConfig").is_some() {
        return Err(DispatchError::unsupported(
            "Schedule execution settings are unavailable",
        ));
    }
    if let Some(limit) = request.get("maxRuns") {
        summary.max_runs = match limit {
            Value::Null => Nullable::Null,
            _ => Nullable::Value(
                limit
                    .as_i64()
                    .filter(|n| (1..=9_007_199_254_740_991).contains(n))
                    .ok_or_else(|| failed("maxRuns must be a positive integer"))?,
            ),
        };
    }
    if let Some(expiry) = request.get("expiresAt") {
        summary.expires_at = serde_json::from_value(expiry.clone())
            .map_err(|_| failed("Invalid schedule expiry"))?;
    }
    summary.updated_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    Ok(())
}
