use super::SessionDispatcher;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

fn seed(home: &Path, id: &str, created: &str) -> (PathBuf, Value) {
    let dir = home.join("schedules");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{id}.json"));
    let record = json!({
        "id":id, "name":null, "prompt":"历史", "cadence":{"type":"every","everyMs":60000},
        "target":{"type":"agent","agentId":"90000090-0000-4000-8000-000000000000"},
        "status":"completed", "createdAt":created, "updatedAt":created, "nextRunAt":null,
        "lastRunAt":null, "pausedAt":null, "expiresAt":null, "maxRuns":2, "runs":[]
    });
    fs::write(&path, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    (path, record)
}

fn summary(mut record: Value) -> Value {
    record.as_object_mut().unwrap().remove("runs");
    record
}

fn assert_file_unchanged(path: &Path, before: &fs::Metadata, bytes: &[u8]) {
    let after = fs::symlink_metadata(path).unwrap();
    assert!(after.is_file(), "{path:?} is no longer a regular file");
    assert_eq!(after.nlink(), 1, "{path:?} has extra links");
    assert_eq!(after.dev(), before.dev(), "{path:?} changed device");
    assert_eq!(after.ino(), before.ino(), "{path:?} was replaced");
    assert_eq!(after.mode(), before.mode(), "{path:?} changed mode");
    assert_eq!(
        after.modified().unwrap(),
        before.modified().unwrap(),
        "{path:?} was rewritten"
    );
    assert_eq!(fs::read(path).unwrap(), bytes, "{path:?} changed contents");
}

async fn call(daemon: &SessionDispatcher, kind: &str, mut fields: Value) -> Value {
    fields["type"] = json!(kind);
    fields["requestId"] = json!("test");
    let response = daemon.dispatch(fields).await;
    assert_eq!(response["payload"]["requestId"], "test");
    if response["type"] == "rpc_error" {
        assert_eq!(response["payload"]["requestType"], kind);
        assert_eq!(response["payload"]["code"], "schedule_request_failed");
    } else {
        assert_eq!(response["type"], format!("{kind}/response"));
        assert_eq!(response["payload"].get("error"), Some(&Value::Null));
    }
    response["payload"].clone()
}

#[tokio::test]
async fn schedule_edit_readback_reopen_and_idempotent_delete() {
    let home = tempfile::tempdir().unwrap();
    let (path, mut record) = seed(home.path(), "z-task", "2025-01-01T00:00:00.000Z");
    let (control, other) = seed(home.path(), "a-other", "2025-01-02T00:00:00.000Z");
    let original = fs::metadata(&control).unwrap();
    let control_bytes = fs::read(&control).unwrap();
    // The SDK checks the whole directory, including files omitted from schedule/list.
    let assert_files = |expected: &[&Path]| {
        let mut files = fs::read_dir(home.path().join("schedules"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>();
        files.sort_unstable();
        assert_eq!(files, expected);
        assert_file_unchanged(&control, &original, &control_bytes);
    };
    record["name"] = json!("复查");
    record["lastRunAt"] = json!("2025-01-06T00:00:00.000Z");
    record["expiresAt"] = json!("2025-01-09T00:00:00.000Z");
    record["runs"] = json!([
        {"id":"late","scheduledFor":"03","startedAt":"03","endedAt":"04","status":"failed",
            "agentId":null,"workspaceId":null,"output":null,"error":"离线"},
        {"id":"early","scheduledFor":"01","startedAt":"01","endedAt":"02","status":"succeeded",
            "agentId":record["target"]["agentId"],"output":"一\n二","error":null}
    ]);
    let initial_bytes = serde_json::to_vec_pretty(&record).unwrap();
    fs::write(&path, &initial_bytes).unwrap();
    let before = fs::metadata(&path).unwrap();
    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    let task = json!({"scheduleId":"z-task"});
    let survivor = summary(other.clone());
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([summary(record.clone()), survivor])
    );
    let logs = call(&daemon, "schedule/logs", task.clone()).await;
    assert_eq!(logs["runs"], json!([record["runs"][1], record["runs"][0]]));
    assert_eq!(
        call(&daemon, "schedule/inspect", task.clone()).await["schedule"],
        record
    );
    assert_file_unchanged(&path, &before, &initial_bytes);
    assert_files(&[&control, &path]);
    let started = chrono::Utc::now().timestamp_millis();
    let edit = call(
        &daemon,
        "schedule/update",
        json!({
            "scheduleId":"z-task", "prompt":"  离线\n记录  ", "name":"  已核对 二  ", "maxRuns":null
        }),
    )
    .await;
    let finished = chrono::Utc::now().timestamp_millis();
    record["name"] = json!("已核对 二");
    record["prompt"] = json!("离线\n记录");
    let stamp = edit["schedule"]["updatedAt"].as_str().unwrap();
    let updated = stamp.parse::<chrono::DateTime<chrono::Utc>>().unwrap();
    assert_eq!(
        stamp,
        updated.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    );
    assert!((started..=finished).contains(&updated.timestamp_millis()));
    record["updatedAt"] = json!(stamp);
    record["maxRuns"] = Value::Null;
    assert_eq!(edit["schedule"], record);
    let edited_bytes = serde_json::to_vec_pretty(&record).unwrap();
    assert_eq!(fs::read(&path).unwrap(), edited_bytes);
    let replaced = fs::metadata(&path).unwrap();
    assert_ne!(replaced.ino(), before.ino());
    assert_eq!(replaced.mode() & 0o777, 0o600);
    let edited_list = json!([summary(record), survivor]);
    let assert_edited_files = || {
        assert_files(&[&control, &path]);
        assert_file_unchanged(&path, &replaced, &edited_bytes);
    };
    let assert_edited_state = async |daemon: &SessionDispatcher| {
        assert_eq!(call(daemon, "schedule/inspect", task.clone()).await, edit);
        assert_eq!(
            call(daemon, "schedule/list", json!({})).await["schedules"],
            edited_list
        );
        assert_eq!(call(daemon, "schedule/logs", task.clone()).await, logs);
        assert_edited_files();
    };
    assert_edited_state(&daemon).await;
    // A rejected follow-up must leave the last successful edit intact across restart.
    let rejected = call(
        &daemon,
        "schedule/update",
        json!({"scheduleId":"z-task", "name":"未保存", "maxRuns":0}),
    )
    .await;
    assert_eq!(rejected["error"], "maxRuns must be a positive integer");
    assert_edited_state(&daemon).await;
    drop(daemon);
    assert_edited_files();

    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_edited_state(&daemon).await;
    let remaining = json!([survivor]);
    let keep = json!({"scheduleId":"a-other"});
    let assert_deleted_state = async |daemon: &SessionDispatcher| {
        assert_files(&[&control]);
        for op in ["schedule/inspect", "schedule/logs"] {
            assert_eq!(
                call(daemon, op, task.clone()).await["error"],
                "Schedule not found: z-task"
            );
        }
        assert_eq!(
            call(daemon, "schedule/list", json!({})).await["schedules"],
            remaining
        );
        assert_eq!(
            call(daemon, "schedule/inspect", keep.clone()).await["schedule"],
            other
        );
        assert_eq!(
            call(daemon, "schedule/logs", keep.clone()).await["runs"],
            json!([])
        );
        assert_files(&[&control]);
    };
    let deleted = call(&daemon, "schedule/delete", task.clone()).await;
    assert_eq!(deleted["scheduleId"], "z-task");
    assert_deleted_state(&daemon).await;
    assert_eq!(
        call(&daemon, "schedule/delete", task.clone()).await,
        deleted
    );
    assert_deleted_state(&daemon).await;
    drop(daemon);
    assert_files(&[&control]);

    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_deleted_state(&daemon).await;
    drop(daemon);
    assert_files(&[&control]);
}

#[tokio::test]
async fn schedule_missing_directory_stays_absent_on_reads_and_delete_retry() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("schedules");
    let task = json!({"scheduleId":"missing"});
    for _ in 0..2 {
        let daemon = SessionDispatcher::open(home.path()).await.unwrap();
        assert_eq!(
            call(&daemon, "schedule/list", json!({})).await["schedules"],
            json!([])
        );
        for op in ["schedule/inspect", "schedule/logs"] {
            assert_eq!(
                call(&daemon, op, task.clone()).await["error"],
                "Schedule not found: missing"
            );
        }
        assert!(!dir.try_exists().unwrap());
        let deleted = call(&daemon, "schedule/delete", task.clone()).await;
        assert_eq!(deleted["scheduleId"], "missing");
        drop(daemon);
        assert!(!dir.try_exists().unwrap());
    }
}

#[tokio::test]
async fn schedule_partial_edits_distinguish_omitted_fields_from_null_on_reopen() {
    let home = tempfile::tempdir().unwrap();
    let (path, mut record) = seed(home.path(), "done", "2025-01-01T00:00:00.000Z");
    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    let expiry = "2025-02-01T00:00:00.000Z";
    let limit = 9_007_199_254_740_991_i64;
    for (mut patch, name, expires_at, max_runs) in [
        (
            json!({"name":"  已完成  ","expiresAt":expiry,"maxRuns":1}),
            Some("已完成"),
            Some(expiry),
            1,
        ),
        (
            json!({"maxRuns":limit}),
            Some("已完成"),
            Some(expiry),
            limit,
        ),
        (json!({"name":null}), None, Some(expiry), limit),
        (
            json!({"name":"新名称"}),
            Some("新名称"),
            Some(expiry),
            limit,
        ),
        (json!({"name":" \t ","expiresAt":null}), None, None, limit),
    ] {
        patch["scheduleId"] = json!("done");
        let edit = call(&daemon, "schedule/update", patch).await;
        record["name"] = json!(name);
        record["expiresAt"] = json!(expires_at);
        record["maxRuns"] = json!(max_runs);
        record["updatedAt"] = json!(edit["schedule"]["updatedAt"].as_str().unwrap());
        assert_eq!(edit["schedule"], record);
    }
    drop(daemon);

    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        fs::read(path).unwrap(),
        serde_json::to_vec_pretty(&record).unwrap()
    );
    assert_eq!(
        call(&daemon, "schedule/inspect", json!({"scheduleId":"done"})).await["schedule"],
        record
    );
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([summary(record)])
    );
}

#[tokio::test]
async fn schedule_ties_use_id_for_summaries_and_stored_order_for_logs() {
    let home = tempfile::tempdir().unwrap();
    let created = "2025-01-01T00:00:00.000Z";
    let (path, mut last) = seed(home.path(), "z-task", created);
    let (_, first) = seed(home.path(), "a-task", created);
    last["runs"] = json!(["z-run", "a-run"].map(|id| json!({
        "id":id, "scheduledFor":created, "startedAt":created, "endedAt":created,
        "status":"succeeded", "agentId":null, "output":id, "error":null
    })));
    fs::write(&path, serde_json::to_vec_pretty(&last).unwrap()).unwrap();
    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([summary(first), summary(last.clone())])
    );
    let task = json!({"scheduleId":"z-task"});
    assert_eq!(
        call(&daemon, "schedule/logs", task.clone()).await["runs"],
        last["runs"]
    );
    assert_eq!(
        call(&daemon, "schedule/inspect", task).await["schedule"],
        last
    );
}

#[tokio::test]
async fn schedule_delete_last_record_is_idempotent_across_restart() {
    let home = tempfile::tempdir().unwrap();
    let (path, record) = seed(home.path(), "last", "2025-01-01T00:00:00.000Z");
    let task = json!({"scheduleId":"last"});
    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([summary(record)])
    );
    let deleted = call(&daemon, "schedule/delete", task.clone()).await;
    assert_eq!(deleted["scheduleId"], "last");
    assert!(!path.exists());
    drop(daemon);

    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([])
    );
    for kind in ["schedule/inspect", "schedule/logs"] {
        assert_eq!(
            call(&daemon, kind, task.clone()).await["error"],
            "Schedule not found: last"
        );
    }
    let update = call(
        &daemon,
        "schedule/update",
        json!({"scheduleId":"last","prompt":"changed"}),
    )
    .await;
    assert_eq!(update["error"], "Schedule not found: last");
    assert!(!path.exists());
    assert_eq!(call(&daemon, "schedule/delete", task).await, deleted);
    assert!(!path.exists());
}

#[tokio::test]
async fn schedule_rejections_do_not_replace_the_record() {
    let home = tempfile::tempdir().unwrap();
    let (path, original) = seed(home.path(), "done", "2025-01-01T00:00:00.000Z");
    let before = fs::metadata(&path).unwrap();
    let bytes = fs::read(&path).unwrap();
    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    for (kind, fields, error) in [
        (
            "schedule/pause",
            json!({"scheduleId":"done"}),
            "Schedule done is already completed",
        ),
        (
            "schedule/resume",
            json!({"scheduleId":"missing"}),
            "Schedule not found: missing",
        ),
        (
            "schedule/update",
            json!({"scheduleId":"done","prompt":" \t "}),
            "Schedule prompt is required",
        ),
        (
            "schedule/update",
            json!({"scheduleId":"done","name":"change","newAgentConfig":{"archiveOnFinish":true}}),
            "new-agent config updates are only valid for new-agent target schedules",
        ),
        (
            "schedule/update",
            json!({"scheduleId":"done","name":"change","expiresAt":false}),
            "Invalid schedule expiry",
        ),
        (
            "schedule/update",
            json!({"scheduleId":"done","prompt":"changed","name":false}),
            "Invalid schedule name",
        ),
    ] {
        assert_eq!(call(&daemon, kind, fields).await["error"], error);
    }
    for limit in [
        json!(0),
        json!(-1),
        json!(1.5),
        json!("1"),
        json!(9_007_199_254_740_992_i64),
    ] {
        let rejected = call(
            &daemon,
            "schedule/update",
            json!({"scheduleId":"done","prompt":"changed","maxRuns":limit}),
        )
        .await;
        assert_eq!(rejected["error"], "maxRuns must be a positive integer");
    }
    assert_eq!(
        call(&daemon, "schedule/inspect", json!({"scheduleId":"done"})).await["schedule"],
        original
    );
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([summary(original)])
    );
    assert_file_unchanged(&path, &before, &bytes);
}

#[tokio::test]
async fn schedule_list_skips_invalid_entries_and_ids_cannot_escape_home() {
    let home = tempfile::tempdir().unwrap();
    let daemon = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        call(&daemon, "schedule/list", json!({})).await["schedules"],
        json!([])
    );
    let (path, _) = seed(home.path(), "keep", "2025-01-01T00:00:00.000Z");
    let dir = path.parent().unwrap();
    fs::write(dir.join("broken.json"), b"{}").unwrap();
    fs::copy(&path, dir.join("mismatch.json")).unwrap();
    let other = home.path().join("outside.json");
    fs::copy(&path, &other).unwrap();
    symlink(&other, dir.join("alias.json")).unwrap();
    let list = call(&daemon, "schedule/list", json!({})).await;
    assert_eq!(list["schedules"].as_array().unwrap().len(), 1);
    assert_eq!(list["schedules"][0]["id"], "keep");
    for id in ["broken", "mismatch"] {
        let result = call(&daemon, "schedule/inspect", json!({"scheduleId":id})).await;
        assert_eq!(result["error"], format!("Schedule not found: {id}"));
    }
    for (kind, id) in [
        ("schedule/delete", "../outside"),
        ("schedule/inspect", "alias"),
    ] {
        assert!(call(&daemon, kind, json!({"scheduleId":id})).await["error"].is_string());
    }
    assert!(other.exists());
}

// Run with PASEO_SCHEDULE_BINARY pointing at the queued rust-paseo build and
// `test -p paseo-daemon --lib schedule_history_matches_both_sdks -- --ignored --nocapture`.
// Set PASEO_SCHEDULE_REPORT_DIR to an existing parent to retain both reports.
#[test]
#[ignore = "requires the rust-paseo CLI and both pinned Node SDK installations"]
fn schedule_history_matches_both_sdks() {
    let binary = std::env::var_os("PASEO_SCHEDULE_BINARY").expect("set PASEO_SCHEDULE_BINARY");
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR").expect("run with cargo test");
    let parent = std::env::var_os("PASEO_SCHEDULE_REPORT_DIR").map(PathBuf::from);
    let retain = parent.is_some();
    let report_dir = tempfile::Builder::new()
        .prefix("schedule-history-")
        .disable_cleanup(retain)
        .tempdir_in(parent.unwrap_or_else(std::env::temp_dir))
        .expect("create private schedule report directory");
    // The Python runner changes directories before opening these paths.
    let output = fs::canonicalize(report_dir.path()).unwrap();
    if retain {
        eprintln!("Schedule reports in {}", output.display());
    }
    // The product runner owns the reviewed fixtures, isolated peers and restart sequence.
    let probe = r#"
from pathlib import Path
import sys
from verify import check_schedule, rejects
import run, schedule

with run.candidate(Path(sys.argv[1])) as (binary, identity):
    for legacy, load in ((False, run.load), (True, run.load_legacy)):
        oracle, plan = load()
        items = [dict(item, cases=cases) for item in plan
                 if (cases := [c for c in item['cases'] if c.get('journey') == schedule.JOURNEY])]
        rows = run.execute(items, binary, oracle)
        check_schedule(plan, rows, rejects, legacy=legacy)
        report = run.summarize(items, 'services', identity, rows, legacy=legacy, focused=True)
        run.write_report(Path(sys.argv[2]) / (report['upstream_version'] + '.json'), report)
"#;
    let status = std::process::Command::new("python3")
        .current_dir(Path::new(&manifest).join("../../scripts/product_cases/catalog"))
        .args(["-B", "-c", probe])
        .arg(fs::canonicalize(binary).unwrap())
        .arg(&output)
        .status()
        .expect("launch schedule-history product comparison");
    assert!(status.success(), "schedule-history runner exited {status}");
    let [current, legacy] = ["0.21.0", "0.18.2"].map(|version| {
        let path = output.join(format!("{version}.json"));
        let mut report: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(report["upstream_version"], version);
        let rows = report["results"].as_array_mut().unwrap();
        assert_eq!(rows.len(), 22, "incomplete {version} schedule history");
        // Reports are grouped by API method, not by execution order.
        rows.sort_unstable_by_key(|row| row["step"].as_u64().unwrap());
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["step"], index + 1, "{version} schedule step");
            assert!(
                row["status"] == "matched"
                    && row["node"]["assertion_ok"] == true
                    && row["rust"]["assertion_ok"] == true,
                "{version} step {} (boot {}) {}: {}",
                row["step"],
                row["boot"],
                row["scenario"],
                row["differences"]
            );
        }
        for (step, boot, scenario) in [
            (10_usize, 1, "schedule-readback"),
            (11, 2, "schedule-reopen"),
            (12, 2, "schedule-summary"),
            (19, 3, "schedule-still-gone"),
        ] {
            let row = &rows[step - 1];
            assert_eq!(row["scenario"], scenario, "{version} step {step}");
            assert_eq!(row["boot"], boot, "{version} {scenario}");
            eprintln!("{version} step {step} (boot {boot}) {scenario} matched");
        }
        assert_eq!(report["matched"], 22, "{version} matched steps");
        assert_eq!(report["unresolved_differences"], 0, "{version} differences");
        report
    });
    assert_eq!(
        current["candidate"]["sha256"].as_str().unwrap(),
        legacy["candidate"]["sha256"].as_str().unwrap(),
        "SDK comparisons used different candidates"
    );
    let rows = current["results"].as_array().unwrap();
    for (row, old) in rows.iter().zip(legacy["results"].as_array().unwrap()) {
        let scenario = row["scenario"].as_str().unwrap();
        assert_eq!(old["scenario"], scenario, "step {}", row["step"]);
        assert_eq!(old["boot"], row["boot"], "{scenario}");
        for field in ["trace_sha256", "disk_sha256"] {
            assert_eq!(
                row["rust"][field].as_str().unwrap(),
                old["rust"][field].as_str().unwrap(),
                "{scenario} {field}"
            );
        }
    }
}
