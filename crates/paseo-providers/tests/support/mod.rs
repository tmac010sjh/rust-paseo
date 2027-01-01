#![allow(dead_code)]
use paseo_providers::{ProviderRegistry, SessionHandle, contract::*};
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tempfile::TempDir;
use tokio::time::timeout;

pub struct Peer {
    pub home: TempDir,
    pub spec: SessionSpec,
}
impl Peer {
    pub fn new(provider: ProviderKind, scenario: &str) -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("provider-mock");
        fs::write(
            &binary,
            if provider == ProviderKind::Antigravity {
                include_str!("../fixtures/fake_agy.py")
            } else {
                include_str!("mock_peer.py")
            },
        )
        .unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let mut spec = SessionSpec::new(provider, binary, home.path());
        for name in ["HOME", "CODEX_HOME", "TMPDIR"] {
            spec.env
                .insert(name.into(), home.path().to_str().unwrap().into());
        }
        spec.env.insert(
            "MOCK_PROVIDER".into(),
            match provider {
                ProviderKind::Claude => "claude",
                ProviderKind::Codex => "codex",
                ProviderKind::Antigravity => "antigravity",
                ProviderKind::OpenCode => "opencode",
            }
            .into(),
        );
        spec.env.insert("MOCK_SCENARIO".into(), scenario.into());
        if provider == ProviderKind::Antigravity {
            spec.env.insert("FAKE_AGY_CASE".into(), scenario.into());
        }
        spec.env
            .insert("PYTHONDONTWRITEBYTECODE".into(), "1".into());
        spec.handshake_timeout = Duration::from_secs(3);
        spec.shutdown_timeout = Duration::from_millis(500);
        Self { home, spec }
    }
    pub fn mode(&mut self, mode: PermissionMode) {
        self.spec.permission_mode = mode;
        self.spec.env.insert(
            "MOCK_MODE".into(),
            match mode {
                PermissionMode::Default => "default",
                PermissionMode::AutoReview => "auto",
                PermissionMode::AcceptEdits => "acceptEdits",
                PermissionMode::Plan => "plan",
                PermissionMode::Bypass => "bypassPermissions",
            }
            .into(),
        );
    }
    pub async fn spawn(&self) -> SessionHandle {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            match ProviderRegistry::new().spawn(self.spec.clone()).await {
                Ok(session) => return session,
                // Parallel tests can fork while another thread publishes a mock
                // script, briefly inheriting its writable descriptor (ETXTBSY).
                // Retry only this transient launch error; never retry a live peer.
                Err(ProviderError::Io(ref error))
                    if error.raw_os_error() == Some(libc::ETXTBSY)
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("mock launch failed: {error}"),
            }
        }
    }
    pub fn file(&self, name: &str) -> PathBuf {
        self.home.path().join(name)
    }
}

pub async fn next(session: &mut SessionHandle) -> ProviderEvent {
    timeout(Duration::from_secs(5), session.events.recv())
        .await
        .expect("event deadline")
        .expect("event stream closed")
}
pub async fn ready(session: &mut SessionHandle) -> ResumeHandle {
    let mut ready = false;
    let mut handle = None;
    while !ready || handle.is_none() {
        match next(session).await {
            ProviderEvent::Ready => ready = true,
            ProviderEvent::PersistenceUpdated(h) => handle = Some(h),
            e => panic!("unexpected initialization event: {e:?}"),
        }
    }
    handle.unwrap()
}

pub async fn conversation(peer: &Peer, deny: bool) -> ResumeHandle {
    let mut session = peer.spawn().await;
    let handle = ready(&mut session).await;
    for ordinal in 1..=2 {
        let id = format!("local-{ordinal}");
        session
            .send(Command::Send {
                turn_id: id.clone(),
                text: "offline prompt".into(),
            })
            .await
            .unwrap();
        let (mut text, mut thinking, mut tools, mut permissions) =
            (String::new(), String::new(), 0, 0);
        loop {
            match next(&mut session).await {
                ProviderEvent::TextDelta {
                    turn_id,
                    text: delta,
                    ..
                } => {
                    assert_eq!(turn_id, id);
                    text.push_str(&delta);
                }
                ProviderEvent::ThinkingDelta { turn_id, text, .. } => {
                    assert_eq!(turn_id, id);
                    thinking.push_str(&text);
                }
                ProviderEvent::ToolCall {
                    turn_id, tool_id, ..
                } => {
                    assert_eq!(turn_id, id);
                    assert_eq!(tool_id, format!("tool-{ordinal}"));
                    tools += 1;
                }
                ProviderEvent::PermissionRequest {
                    request_id,
                    turn_id,
                    ..
                } => {
                    assert_eq!(turn_id, Some(id.clone()));
                    permissions += 1;
                    let decision = if deny {
                        PermissionDecision::Deny {
                            message: Some("test deny".into()),
                        }
                    } else {
                        PermissionDecision::Allow {
                            updated_input: if peer.spec.provider == ProviderKind::Claude {
                                Some(serde_json::json!({"command":"echo allowed"}))
                            } else {
                                None
                            },
                        }
                    };
                    session
                        .send(Command::ReplyPermission {
                            request_id,
                            decision,
                        })
                        .await
                        .unwrap();
                }
                ProviderEvent::TurnFinished { turn_id, outcome } => {
                    assert_eq!(turn_id, id);
                    assert_eq!(outcome, TurnOutcome::Completed);
                    break;
                }
                ProviderEvent::ProviderSubagent { turn_id, event } => {
                    assert_eq!(peer.spec.provider, ProviderKind::Claude);
                    assert_eq!(turn_id, id);
                    assert_eq!(
                        event,
                        serde_json::json!({"type":"upsert","id":"child-tool","title":"Claude subagent","description":null,"status":"running","toolCallId":"child-tool"})
                    );
                }
                event => panic!("unexpected conversation event: {event:?}"),
            }
        }
        assert_eq!(text, "Hello 🌏\u{2028}\n done");
        assert_eq!(thinking, "reason");
        assert_eq!((tools, permissions), (1, 1));
    }
    let report = session.close().await.unwrap();
    assert_eq!(report.pending_count, 0, "{report:?}");
    assert!(report.error.is_none(), "{report:?}");
    assert!(
        session.events.recv().await.is_none(),
        "duplicate terminal event"
    );
    handle
}

pub async fn interrupted(peer: &Peer) {
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    for ordinal in 0..2 {
        let id = format!("interrupt-{ordinal}");
        session
            .send(Command::Send {
                turn_id: id.clone(),
                text: "wait".into(),
            })
            .await
            .unwrap();
        assert!(matches!(
            next(&mut session).await,
            ProviderEvent::TextDelta { .. }
        ));
        session.interrupt().unwrap();
        session.interrupt().unwrap();
        loop {
            match next(&mut session).await {
                ProviderEvent::TurnFinished { turn_id, outcome } => {
                    assert_eq!(turn_id, id);
                    assert_eq!(outcome, TurnOutcome::Interrupted);
                    break;
                }
                ProviderEvent::TextDelta { .. } => {}
                event => panic!("unexpected interrupt event {event:?}"),
            }
        }
    }
    let report = session.close().await.unwrap();
    assert_eq!(report.pending_count, 0);
    assert!(report.error.is_none(), "{report:?}");
}
