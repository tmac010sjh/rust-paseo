//! One-shot query output contract in docs/prd/rp-3c-rust-cli.md.
//! Use persisted data so even a failed agent needs no provider process.
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    provider_runs::ProviderLaunchConfig,
    server::{SessionServer, SessionServerConfig},
};
use paseo_storage::{Storage, TimelineEntry};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{process::Command, time::timeout};

const ID: &str = "abc12345-0000-4000-8000-000000000015";
const TITLE: &str = "项目 🚲\n第二行 \"café\"";
const LAST_ERROR: &str = "warning: 离线记录\r\n路径 C:\\项目\t未找到";
const MESSAGE: &str = "  第一行 🌍\nwarning: 这是正文\n{\"ok\":false}\n\u{1b}[31m结束\u{1b}[0m\n";

async fn seed(home: &Path) {
    let storage = Storage::open(home).await.unwrap();
    let timestamp = "2026-12-01T00:00:00Z";
    // Directory queries only list agents whose workspace and project both exist.
    let project = json!({
        "projectId": "prj-test", "rootPath": home, "kind": "non_git",
        "displayName": "Test", "createdAt": timestamp, "updatedAt": timestamp
    });
    storage.projects.upsert(project).await.unwrap();
    let workspace = json!({
        "workspaceId": "wks-test", "projectId": "prj-test", "cwd": home,
        "kind": "directory", "displayName": "Test",
        "createdAt": timestamp, "updatedAt": timestamp
    });
    storage.workspaces.upsert(workspace).await.unwrap();
    let agent = serde_json::from_value(json!({
        "id": ID, "provider": "pi", "cwd": home, "title": TITLE,
        "workspaceId": "wks-test", "createdAt": timestamp, "updatedAt": timestamp,
        "lastStatus": "error", "lastError": LAST_ERROR
    }))
    .unwrap();
    storage.agents.upsert(agent).await.unwrap();
    let entry = TimelineEntry {
        timestamp: timestamp.into(),
        item: json!({"type": "assistant_message", "text": MESSAGE}),
        extra: [("provider".into(), json!("pi"))].into(),
    };
    storage.timelines.append(ID, entry).await.unwrap();
}

async fn serve(home: &Path) -> SessionServer {
    let unavailable = home.join("no-provider");
    let providers = ProviderLaunchConfig {
        pi: unavailable.clone(),
        claude: unavailable.clone(),
        codex: unavailable.clone(),
        antigravity: unavailable,
        ..Default::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home, providers)
        .await
        .unwrap();
    let token = dispatcher
        .storage()
        .home
        .rotate_local_credential()
        .await
        .unwrap();
    let mut config = SessionServerConfig::default();
    config.transport.listen = "127.0.0.1:0".parse().unwrap();
    let server = SessionServer::bind(
        config,
        dispatcher,
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    assert!(address.ip().is_loopback() && !matches!(address.port(), 0 | 6767));
    let instance = json!({"pid": std::process::id(), "listen": address.to_string()});
    std::fs::write(home.join("paseo.pid"), instance.to_string()).unwrap();
    server
}

async fn query(home: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    command
        .env_clear()
        .env("HOME", home)
        .current_dir(home)
        .arg("--home")
        .arg(home)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    timeout(Duration::from_secs(15), command.output())
        .await
        .unwrap_or_else(|_| panic!("CLI timed out for {args:?}"))
        .expect("run rust-paseo")
}

#[track_caller]
fn document(bytes: &[u8]) -> Value {
    // Parse the entire pipe. Even one warning or a second document must fail.
    let value = serde_json::from_slice(bytes).expect("one complete JSON document");
    assert!(
        (bytes.starts_with(b"{") && bytes.ends_with(b"}\n"))
            || (bytes.starts_with(b"[") && bytes.ends_with(b"]\n")),
        "expected an unprefixed JSON object or array with exactly one final LF"
    );
    value
}

#[track_caller]
fn success(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty(), "unexpected diagnostics on stderr");
    document(&output.stdout)
}

#[track_caller]
fn failure(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty(), "failed query wrote to stdout");
    document(&output.stderr)
}

#[tokio::test]
async fn ls_and_inspect_keep_unicode_and_persisted_errors_on_stdout() {
    let home = tempfile::tempdir().unwrap();
    seed(home.path()).await;
    let server = serve(home.path()).await;

    let list = success(&query(home.path(), &["ls", "--global", "--json"]).await);
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["id"], ID);
    assert_eq!(list[0]["shortId"], "abc1234");
    assert_eq!(list[0]["workspaceId"], "wks-test");
    assert_eq!(list[0]["name"], TITLE);
    assert_eq!(list[0]["status"], "error");

    let output = query(home.path(), &["inspect", ID, "--json"]).await;
    let inspected = success(&output);
    assert_eq!(inspected["Id"], ID);
    assert_eq!(inspected["Name"], TITLE);
    assert_eq!(inspected["Status"], "error");
    assert_eq!(inspected["LastError"], LAST_ERROR);
    let escaped = r#"项目 🚲\n第二行 \"café\""#.as_bytes();
    assert!(output.stdout.windows(escaped.len()).any(|w| w == escaped));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn logs_preserve_multiline_text_and_return_an_empty_tail_as_json() {
    let home = tempfile::tempdir().unwrap();
    seed(home.path()).await;
    let server = serve(home.path()).await;

    let output = query(home.path(), &["logs", ID, "--format", "json"]).await;
    let logs = success(&output);
    assert!(!output.stdout.contains(&0x1b), "unescaped terminal control");
    assert_eq!(
        logs,
        json!({"agentId": ID, "items": [{"type": "assistant_message", "text": MESSAGE}]})
    );

    let empty = query(home.path(), &["logs", ID, "--tail", "0", "--json"]).await;
    assert_eq!(success(&empty), json!({"agentId": ID, "items": []}));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_directory_is_success_but_missing_agent_is_a_stderr_diagnostic() {
    let home = tempfile::tempdir().unwrap();
    let server = serve(home.path()).await;
    let empty = query(home.path(), &["ls", "--global", "--json"]).await;
    assert_eq!(success(&empty), json!([]));
    assert_eq!(empty.stdout, b"[]\n");

    let missing = "不存在 🦀\nwarning: 第二行";
    let output = query(home.path(), &["inspect", missing, "--json"]).await;
    assert_eq!(
        failure(&output),
        json!({"error": {
            "code": "AGENT_NOT_FOUND",
            "message": format!("Agent not found: {missing}"),
            "details": "Use \"paseo ls\" to list available agents"
        }})
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn offline_status_is_data_but_ls_fails_only_on_stderr() {
    let home = tempfile::tempdir().unwrap();
    let status = success(&query(home.path(), &["status", "--json"]).await);
    assert_eq!(status["localDaemon"], "stopped");
    assert_eq!(status["connectedDaemon"], "not_probed");

    let error = failure(&query(home.path(), &["ls", "--json"]).await);
    assert_eq!(error["error"]["code"], "DAEMON_NOT_RUNNING");
    assert!(!error["error"]["message"].as_str().unwrap().is_empty());
}
