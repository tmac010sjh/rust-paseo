//! PRD §5.4: exercise the real process -> writer -> query boundary, offline.
use crate::{
    dispatch::SessionDispatcher,
    lifecycle::{
        log_worker::{LogWorker, LogWorkerConfig},
        metrics::RuntimeMetrics,
    },
    provider_runs::ProviderLaunchConfig,
};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};

struct Fixture {
    home: tempfile::TempDir,
    cwd: tempfile::TempDir,
    config: ProviderLaunchConfig,
    dispatcher: Arc<SessionDispatcher>,
    logs: LogWorker,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        for name in ["pi", "claude", "codex"] {
            let binary = home.path().join(format!("{name}-peer"));
            std::fs::write(
                &binary,
                include_bytes!("../tests/fixtures/provider_peer.py"),
            )
            .unwrap();
            std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let config = ProviderLaunchConfig {
            pi: home.path().join("pi-peer"),
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_millis(150),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.path()
                    .join("peer.jsonl")
                    .to_string_lossy()
                    .into_owned(),
            )]
            .into(),
            ..ProviderLaunchConfig::default()
        };
        let logs = LogWorker::start(
            home.path(),
            "diagnostic-test".into(),
            LogWorkerConfig::default(),
            Arc::new(RuntimeMetrics::default()),
        )
        .await
        .unwrap();
        let dispatcher = SessionDispatcher::open_with_providers_and_log(
            home.path(),
            config.clone(),
            logs.handle(),
        )
        .await
        .unwrap();
        Self {
            home,
            cwd,
            config,
            dispatcher,
            logs,
        }
    }
    async fn create(&self, provider: &str) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        let response = self.dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":id,"config":{"provider":provider,"cwd":self.cwd.path()}})).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        id
    }
    async fn send(&self, id: &str, text: &str) {
        let response = self.dispatcher.dispatch(json!({"type":"send_agent_message_request","requestId":"send","agentId":id,"messageId":uuid::Uuid::new_v4().to_string(),"text":text})).await;
        assert_eq!(
            response["payload"]["accepted"], true,
            "runtime fault must follow admission: {response}"
        );
    }
}
async fn fetch(dispatcher: &SessionDispatcher, id: &str) -> Value {
    let response = dispatcher
        .dispatch(json!({"type":"fetch_agent_request","requestId":"fetch","agentId":id}))
        .await;
    assert_eq!(response["type"], "fetch_agent_response", "{response}");
    response["payload"]["agent"].clone()
}
fn no_secrets(value: &Value) {
    let text = value.to_string();
    for secret in [
        "fixture-credential-do-not-store",
        "fixture-cookie-do-not-store",
        "Authorization:",
    ] {
        assert!(!text.contains(secret), "diagnostic leaked dummy credential");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failure_diagnostics_survive_provider_exit_protocol_errors_and_429() {
    let fixture = Fixture::new().await;
    for provider in ["pi", "claude", "codex"] {
        for (fault, code) in [
            ("exit", "PROVIDER_EXITED"),
            ("protocol", "PROVIDER_PROTOCOL_ERROR"),
            ("rate-limit", "PROVIDER_RATE_LIMITED"),
        ] {
            let id = fixture.create(provider).await;
            let mut stream = fixture
                .dispatcher
                .timeline_for_test()
                .subscribe(&id, None)
                .await
                .unwrap();
            fixture.send(&id, &format!("diagnostic:{fault}")).await;
            let terminal = timeout(Duration::from_secs(10), async {
                loop {
                    let wire = stream.recv().await.unwrap();
                    if wire["payload"]["event"]["type"] == "turn_failed" {
                        break (*wire).clone();
                    }
                }
            })
            .await
            .unwrap();
            let event = &terminal["payload"]["event"];
            assert_eq!(event["code"], code, "{provider}/{fault}: {event}");
            let diagnostic: Value =
                serde_json::from_str(event["diagnostic"].as_str().unwrap()).unwrap();
            assert_eq!(diagnostic["agentId"], id);
            assert_eq!(diagnostic["provider"], provider);
            assert_eq!(diagnostic["turnId"], event["turnId"]);
            assert_eq!(diagnostic["code"], code);
            assert!(
                chrono::DateTime::parse_from_rfc3339(diagnostic["timestamp"].as_str().unwrap())
                    .is_ok()
            );
            if fault == "exit" {
                assert_eq!(diagnostic["exitCode"], 23, "{provider}/{fault}: {event}");
            }
            if fault == "rate-limit" {
                assert!(event["error"].as_str().unwrap().contains("429"));
            }
            no_secrets(&terminal);
            let snapshot = fetch(&fixture.dispatcher, &id).await;
            assert_eq!(snapshot["status"], "error");
            assert_eq!(snapshot["metadata"]["paseo.lastFailure"], diagnostic);
            assert!(snapshot["lastError"].as_str().unwrap().contains(code));
            no_secrets(&snapshot);
            let page = fixture
                .dispatcher
                .storage()
                .timelines
                .tail(&id, 10)
                .await
                .unwrap();
            let error = page
                .rows
                .iter()
                .find(|row| row.entry.item["type"] == "error")
                .expect("failure must be readable after the live stream has ended");
            assert_eq!(error.entry.item["message"], snapshot["lastError"]);
            no_secrets(&serde_json::to_value(&error.entry).unwrap());
            let reopened =
                SessionDispatcher::open_with_providers(fixture.home.path(), fixture.config.clone())
                    .await
                    .unwrap();
            assert_eq!(
                fetch(&reopened, &id).await["metadata"]["paseo.lastFailure"],
                diagnostic
            );
            reopened.shutdown().await;
            fixture.send(&id, "healthy retry").await;
            timeout(Duration::from_secs(10), async {
                loop {
                    if fetch(&fixture.dispatcher, &id).await["status"] == "idle" {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let healthy = fetch(&fixture.dispatcher, &id).await;
            assert!(healthy.get("lastError").is_none());
            assert!(healthy["metadata"].get("paseo.lastFailure").is_none());
        }
    }
    fixture.dispatcher.shutdown().await;
    fixture.logs.shutdown().await.unwrap();
    let daemon_log = std::fs::read_to_string(fixture.home.path().join("daemon.log")).unwrap();
    assert_eq!(
        daemon_log.matches("\"event\":\"session_failed\"").count(),
        9
    );
    assert!(daemon_log.contains("\"agentId\":"));
    assert!(daemon_log.contains("PROVIDER_RATE_LIMITED"));
    for secret in [
        "fixture-credential-do-not-store",
        "fixture-cookie-do-not-store",
        "Authorization:",
    ] {
        assert!(
            !daemon_log.contains(secret),
            "daemon log leaked dummy credential"
        );
    }
}
