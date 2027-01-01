//! Contract and resource checks for docs/prd/rp-3i-provider-catalog-compat.md.
use paseo_daemon::{dispatch::SessionDispatcher, provider_runs::ProviderLaunchConfig};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

#[path = "provider_catalog_native/modes.rs"]
mod modes;
#[path = "provider_catalog_native/mod.rs"]
mod native;
#[path = "provider_catalog_native/refresh.rs"]
mod refresh;

struct Fixture {
    root: TempDir,
    cwd: std::path::PathBuf,
    dispatcher: Arc<SessionDispatcher>,
    config: ProviderLaunchConfig,
}
impl Fixture {
    async fn new(deadline: Duration) -> Self {
        Self::setup(deadline, false).await
    }
    async fn native(deadline: Duration) -> Self {
        Self::setup(deadline, true).await
    }
    async fn setup(deadline: Duration, native: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().join("project-a");
        tokio::fs::create_dir(&cwd).await.unwrap();
        for role in ["pi", "agy", "claude", "codex"] {
            let binary = root.path().join(format!("{role}-catalog"));
            tokio::fs::write(
                &binary,
                include_bytes!("../../../tests/rp-3i-provider-fixture.py"),
            )
            .await
            .unwrap();
            tokio::fs::set_permissions(binary, std::fs::Permissions::from_mode(0o700))
                .await
                .unwrap();
        }
        let opencode = root.path().join("opencode-catalog");
        if native {
            tokio::fs::write(
                &opencode,
                r#"#!/bin/sh
set -eu
test "$#" -eq 1 && test "$1" = models || exit 1
test "$XDG_CONFIG_HOME" = "$RP3I_FIXTURE_ROOT/daemon/provider-home/.config"
printf '%s\n' 'local/probe' 'local/probe'
"#,
            )
            .await
            .unwrap();
            tokio::fs::set_permissions(&opencode, std::fs::Permissions::from_mode(0o700))
                .await
                .unwrap();
        }
        let config = ProviderLaunchConfig {
            pi: root.path().join("pi-catalog"),
            opencode,
            antigravity: root.path().join("agy-catalog"),
            claude: root.path().join(if native {
                "claude-catalog"
            } else {
                "absent-claude"
            }),
            codex: root.path().join(if native {
                "codex-catalog"
            } else {
                "absent-codex"
            }),
            max_processes: 1,
            startup_timeout: deadline,
            shutdown_timeout: Duration::from_millis(80),
            env: [
                (
                    "RP3I_FIXTURE_ROOT".into(),
                    root.path().to_string_lossy().into_owned(),
                ),
                ("PATH".into(), "/usr/bin:/bin".into()),
            ]
            .into(),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher =
            SessionDispatcher::open_with_providers(root.path().join("daemon"), config.clone())
                .await
                .unwrap();
        Self {
            root,
            cwd,
            dispatcher,
            config,
        }
    }
    async fn logs(&self) -> Vec<Value> {
        tokio::fs::read_to_string(self.root.path().join("catalog.jsonl"))
            .await
            .unwrap_or_default()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }
    async fn query(&self, kind: &str, provider: &str, cwd: &Path) -> Value {
        call(
            &self.dispatcher,
            json!({"type":kind,"provider":provider,"cwd":cwd,"requestId":"catalog"}),
        )
        .await
    }
    async fn wait_for(&self, kind: &str) {
        timeout(Duration::from_secs(5), async {
            while !self.logs().await.iter().any(|row| row["kind"] == kind) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn case(&self, case: &str) {
        tokio::fs::write(self.cwd.join(".catalog-case"), case)
            .await
            .unwrap();
    }
}
async fn call(d: &SessionDispatcher, request: Value) -> Value {
    let response = d.dispatch(request).await;
    serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
    assert_ne!(response["type"], "rpc_error", "{response}");
    response["payload"].clone()
}
fn no_process(pid: i32) -> bool {
    !Path::new(&format!("/proc/{pid}")).exists()
}

#[tokio::test]
async fn agy_catalog_resolves_private_path_like_availability() {
    // A separate process lets the test own PATH without mutating sibling tests.
    if std::env::var_os("RP4D_MOCK_CHILD").is_none() {
        let tmp = tempfile::tempdir().unwrap();
        let agy = tmp.path().join("agy");
        std::fs::write(
            &agy,
            "#!/bin/sh\n[ -z \"$RP4D_MOCK_CHILD\" ] || exit 1\ncase $1 in\n--help) echo '--print --input-format --output-format';;\nmodels) echo 'fixture-low  Fixture Low';;\n*) exit 1;;\nesac\n",
        )
        .unwrap();
        std::fs::set_permissions(&agy, std::fs::Permissions::from_mode(0o700)).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "agy_catalog_resolves_private_path_like_availability",
            ])
            .env("PATH", tmp.path())
            .env("RP4D_MOCK_CHILD", "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open_with_providers(home.path(), ProviderLaunchConfig::default())
        .await
        .unwrap();
    let payload = call(
        &d,
        json!({"type":"list_provider_models_request","provider":"antigravity","requestId":"rp4d"}),
    )
    .await;
    assert_eq!(payload["models"][0]["id"], "fixture-low");
}

#[tokio::test]
async fn concurrent_models_and_modes_share_a_real_pi_discovery_and_schema() {
    let f = Fixture::new(Duration::from_secs(3)).await;
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..24 {
        let d = f.dispatcher.clone();
        let cwd = f.cwd.clone();
        tasks.spawn(async move { call(&d, json!({"type":if i % 2 == 0 { "list_provider_models_request" } else { "list_provider_modes_request" }, "provider":"pi","cwd":cwd,"requestId":format!("r{i}")})).await });
    }
    while let Some(result) = tasks.join_next().await {
        assert!(result.unwrap()["error"].is_null());
    }
    let models = f.query("list_provider_models_request", "pi", &f.cwd).await;
    assert_eq!(models["models"][0]["provider"], "pi");
    assert_eq!(models["models"][0]["id"], "offline/fixture-project-a");
    assert_eq!(models["models"][0]["label"], "Fixture Pi");
    assert_eq!(models["models"][0]["isDefault"], true);
    assert_eq!(
        models["models"][0]["contextWindowMaxTokens"].as_f64(),
        Some(8192.0)
    );
    assert_eq!(models["models"][0]["defaultThinkingOptionId"], "medium");
    assert!(
        models["models"][0]["thinkingOptions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["id"] == "max")
    );
    assert!(!models.to_string().contains("sensitive"));
    let rows = f.logs().await;
    assert_eq!(rows.iter().filter(|r| r["kind"] == "spawn").count(), 1);
    assert_eq!(rows.iter().filter(|r| r["kind"] == "request").count(), 2);
    assert_eq!(
        f.query("list_provider_modes_request", "pi", &f.cwd).await["modes"],
        json!([])
    );
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    for row in rows.iter().filter(|r| r["kind"] == "spawn") {
        assert!(no_process(row["pid"].as_i64().unwrap() as i32));
    }
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn cwd_and_launch_configuration_are_isolated_and_antigravity_is_not_pi() {
    let f = Fixture::new(Duration::from_secs(3)).await;
    let cwd2 = f.root.path().join("project-b");
    tokio::fs::create_dir(&cwd2).await.unwrap();
    let a = f.query("list_provider_models_request", "pi", &f.cwd).await;
    let b = f.query("list_provider_models_request", "pi", &cwd2).await;
    assert_ne!(a["models"][0]["id"], b["models"][0]["id"]);
    let agy = f
        .query("list_provider_models_request", "antigravity", &f.cwd)
        .await;
    assert_eq!(agy["models"][0]["provider"], "antigravity");
    assert_eq!(agy["models"][0]["id"], "fixture-project-a");
    assert_eq!(
        f.query("list_provider_modes_request", "antigravity", &f.cwd)
            .await["modes"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    let mut config2 = f.config.clone();
    config2.pi = f.root.path().join("missing-pi");
    let d2 = SessionDispatcher::open_with_providers(f.root.path().join("daemon2"), config2)
        .await
        .unwrap();
    let missing = call(&d2, json!({"type":"list_provider_models_request","provider":"pi","cwd":f.cwd,"requestId":"new-config"})).await;
    assert!(missing["error"].is_string());
    assert!(missing.get("models").is_none());
    let rows = f.logs().await;
    assert_eq!(
        rows.iter()
            .filter(|r| r["kind"] == "spawn" && r["role"] == "pi")
            .count(),
        2
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r["kind"] == "spawn" && r["role"] == "agy")
            .count(),
        2
    );
    tokio::join!(f.dispatcher.shutdown(), d2.shutdown());
}

#[tokio::test]
async fn missing_models_is_a_failure_and_failure_ttl_allows_retry() {
    let f = Fixture::new(Duration::from_secs(3)).await;
    f.case("missing-models").await;
    let bad = f.query("list_provider_models_request", "pi", &f.cwd).await;
    assert!(bad["error"].is_string());
    assert!(bad.get("models").is_none());
    f.case("ok").await;
    assert!(f.query("list_provider_models_request", "pi", &f.cwd).await["error"].is_string());
    assert_eq!(
        f.logs()
            .await
            .iter()
            .filter(|r| r["kind"] == "spawn")
            .count(),
        1
    );
    sleep(Duration::from_millis(280)).await;
    assert!(f.query("list_provider_models_request", "pi", &f.cwd).await["models"].is_array());
    assert_eq!(
        f.logs()
            .await
            .iter()
            .filter(|r| r["kind"] == "spawn")
            .count(),
        2
    );
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn unknown_providers_bad_cwd_and_unimplemented_controls_have_no_side_effects() {
    let f = Fixture::new(Duration::from_secs(3)).await;
    let response = f
        .query("list_provider_models_request", "unknown", &f.cwd)
        .await;
    assert!(response["error"].is_string());
    assert!(response.get("models").is_none());
    for cwd in [
        json!("relative"),
        json!(17),
        json!(""),
        json!(f.root.path().join("missing")),
        json!(null),
    ] {
        let bad = f.dispatcher.dispatch(json!({"type":"list_provider_models_request","provider":"pi","cwd":cwd,"requestId":"bad"})).await;
        assert_eq!(bad["payload"]["code"], "INVALID_REQUEST");
    }
    for provider in ["antigravity", "claude", "codex", "unknown"] {
        let features = call(&f.dispatcher, json!({"type":"list_provider_features_request","draftConfig":{"provider":provider,"cwd":f.cwd},"requestId":"features"})).await;
        assert!(features["error"].is_string());
        assert!(features.get("features").is_none());
    }
    let good = call(&f.dispatcher, json!({"type":"list_provider_features_request","draftConfig":{"provider":"pi","cwd":f.cwd},"requestId":"features"})).await;
    assert_eq!(good["features"], json!([]));
    let controls = call(&f.dispatcher, json!({"type":"provider.controls.list.request","draftConfig":{"provider":"pi","cwd":f.cwd},"requestId":"controls"})).await;
    assert_eq!(controls["controls"], json!([]));
    assert_eq!(controls["options"], json!({}));
    assert!(controls["error"].is_null());
    let options = call(&f.dispatcher, json!({"type":"provider.controls.list.request","draftConfig":{"provider":"pi","cwd":f.cwd,"providerOptions":{"unknown":true}},"requestId":"options"})).await;
    assert!(options["error"].is_string());
    assert!(options.get("controls").is_none());
    assert!(f.logs().await.is_empty());
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    assert!(f.dispatcher.storage().workspaces.list_active().is_empty());
    let features = &f.dispatcher.initial_state()["payload"]["features"];
    assert_eq!(features["providersSnapshot"], true);
    assert_eq!(features["providersSnapshotCwd"], true);
    assert!(features.get("providerOptionControls").is_none());
    assert!(features.get("explicitEventSubscriptions").is_none());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn available_and_full_snapshot_resolve_all_entries_without_loading_placeholders() {
    let f = Fixture::new(Duration::from_secs(3)).await;
    let available = call(
        &f.dispatcher,
        json!({"type":"list_available_providers_request","requestId":"available"}),
    )
    .await;
    let providers = available["providers"].as_array().unwrap();
    assert_eq!(providers.len(), 5);
    assert!(
        providers
            .iter()
            .any(|p| p["provider"] == "pi" && p["available"] == true)
    );
    assert!(
        providers
            .iter()
            .any(|p| p["provider"] == "codex" && p["available"] == false)
    );
    let snapshot = call(
        &f.dispatcher,
        json!({"type":"get_providers_snapshot_request","cwd":f.cwd,"requestId":"snapshot"}),
    )
    .await;
    let entries = snapshot["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 5);
    assert!(
        entries
            .iter()
            .any(|e| e["provider"] == "opencode" && e["status"] == "unavailable")
    );
    assert!(entries.iter().all(|e| e["status"] != "loading"));
    assert!(
        entries
            .iter()
            .any(|e| e["provider"] == "pi" && e["status"] == "ready")
    );
    assert!(
        entries
            .iter()
            .any(|e| e["provider"] == "codex" && e["status"] == "unavailable")
    );
    assert!(
        entries
            .iter()
            .any(|e| e["provider"] == "antigravity" && e["status"] == "ready")
    );
    // One process permit means different-provider probes may not overlap.
    let rows = f.logs().await;
    for row in rows.iter().filter(|r| r["kind"] == "spawn") {
        assert!(no_process(row["pid"].as_i64().unwrap() as i32));
    }
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn cancelled_waiter_does_not_break_other_waiters_and_shutdown_reaps_timeout_descendants() {
    let f = Fixture::new(Duration::from_millis(400)).await;
    f.case("hang").await;
    let d = f.dispatcher.clone();
    let cwd = f.cwd.clone();
    let first = tokio::spawn(async move {
        d.dispatch(json!({"type":"list_provider_models_request","provider":"pi","cwd":cwd,"requestId":"cancel"})).await
    });
    f.wait_for("child").await;
    let rows = f.logs().await;
    first.abort();
    let _ = first.await;
    let waiter = f.query("list_provider_modes_request", "pi", &f.cwd);
    let (response, ()) = timeout(Duration::from_secs(3), async {
        tokio::join!(waiter, f.dispatcher.shutdown())
    })
    .await
    .unwrap();
    // Depending on admission order the waiter either shares the timeout or sees shutdown.
    assert!(response["error"].is_string());
    for row in rows {
        for key in ["pid", "child_pid"] {
            if let Some(pid) = row[key].as_i64() {
                assert!(no_process(pid as i32), "unreaped fixture process {pid}");
            }
        }
    }
    assert_eq!(
        f.logs()
            .await
            .iter()
            .filter(|r| r["kind"] == "spawn")
            .count(),
        1
    );
}

#[tokio::test]
async fn oversized_and_failed_probes_are_bounded_and_diagnostics_are_redacted() {
    for case in ["oversized", "fail"] {
        let f = Fixture::new(Duration::from_millis(500)).await;
        f.case(case).await;
        let response = timeout(
            Duration::from_secs(3),
            f.query("list_provider_models_request", "pi", &f.cwd),
        )
        .await
        .unwrap();
        assert!(response["error"].is_string());
        assert!(!response.to_string().contains("sensitive"));
        assert!(response.get("models").is_none());
        f.dispatcher.shutdown().await;
        for row in f.logs().await {
            if let Some(pid) = row["pid"].as_i64() {
                assert!(no_process(pid as i32));
            }
        }
    }
}

#[tokio::test]
async fn cancelling_one_normal_waiter_preserves_the_shared_success() {
    let f = Fixture::new(Duration::from_secs(3)).await;
    let d = f.dispatcher.clone();
    let cwd = f.cwd.clone();
    let first = tokio::spawn(async move {
        d.dispatch(json!({"type":"list_provider_models_request","provider":"pi","cwd":cwd,"requestId":"cancel-one"})).await
    });
    f.wait_for("spawn").await;
    first.abort();
    let _ = first.await;
    let second = f.query("list_provider_models_request", "pi", &f.cwd).await;
    assert!(second["error"].is_null());
    assert_eq!(second["models"][0]["id"], "offline/fixture-project-a");
    assert_eq!(
        f.logs()
            .await
            .iter()
            .filter(|r| r["kind"] == "spawn")
            .count(),
        1
    );
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn running_agent_and_catalog_share_one_process_budget_and_release_it_after_cancel() {
    let f = Fixture::new(Duration::from_millis(400)).await;
    let peer = f.root.path().join("pi-peer");
    tokio::fs::write(&peer, include_bytes!("fixtures/provider_peer.py"))
        .await
        .unwrap();
    tokio::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let peer_log = f.root.path().join("agent-peer.jsonl");
    let mut config = f.config.clone();
    config.pi = peer;
    config.env.insert(
        "DAEMON_PEER_LOG".into(),
        peer_log.to_string_lossy().into_owned(),
    );
    let d = SessionDispatcher::open_with_providers(f.root.path().join("budget-daemon"), config)
        .await
        .unwrap();
    let created = call(&d, json!({"type":"create_agent_request","requestId":"agent","config":{"provider":"pi","cwd":f.cwd}})).await;
    let agent = created["agentId"].as_str().unwrap();
    call(&d, json!({"type":"send_agent_message_request","requestId":"send","agentId":agent,"text":"hang"})).await;
    timeout(Duration::from_secs(3), async {
        loop {
            if tokio::fs::read_to_string(&peer_log)
                .await
                .unwrap_or_default()
                .lines()
                .any(|line| serde_json::from_str::<Value>(line).unwrap()["kind"] == "descendant")
            {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let denied = call(&d, json!({"type":"list_provider_models_request","provider":"antigravity","cwd":f.cwd,"requestId":"occupied"})).await;
    assert_eq!(denied["error"], "Provider catalog discovery timed out");
    assert!(
        f.logs().await.is_empty(),
        "catalog must not bypass the running-agent budget"
    );
    call(
        &d,
        json!({"type":"cancel_agent_request","requestId":"stop","agentId":agent}),
    )
    .await;
    sleep(Duration::from_millis(280)).await;
    let recovered = call(&d, json!({"type":"list_provider_models_request","provider":"antigravity","cwd":f.cwd,"requestId":"released"})).await;
    assert!(recovered["error"].is_null(), "{recovered}");
    assert_eq!(recovered["models"][0]["id"], "fixture-project-a");
    tokio::join!(d.shutdown(), f.dispatcher.shutdown());
    for line in tokio::fs::read_to_string(&peer_log).await.unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        if let Some(pid) = row["pid"].as_i64() {
            assert!(
                no_process(pid as i32),
                "unreaped agent fixture process {pid}"
            );
        }
    }
}
