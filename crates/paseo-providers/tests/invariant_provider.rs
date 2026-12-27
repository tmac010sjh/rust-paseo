//! A real persistent actor and OS pipes. The peer chooses the wire order;
//! acceptance, first identity and terminal status are observed separately.
#![allow(clippy::bool_assert_comparison)]

use paseo_providers::{
    AgentProvider, PiEventTranslator, PiProvider, PiSession, PiTurn, ProviderError, ProviderEvent,
    ProviderLimits, SessionConfig, TurnStatus,
};
use serde_json::json;
use std::{fs, time::Duration};
use tempfile::{TempDir, tempdir};
use tokio::time::timeout;

async fn open() -> (TempDir, PiSession) {
    let dir = tempdir().unwrap();
    // A concurrent fork can inherit a freshly written executable's writable
    // descriptor until exec. Share only the read-only script, never its cwd.
    let exe = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/invariant_peer.py"
    );
    let config = SessionConfig::new(dir.path(), dir.path(), "");
    let provider = PiProvider::new(exe, config.clone(), ProviderLimits::default()).unwrap();
    (dir, provider.open_session(config).await.unwrap())
}

async fn ends(turn: &mut PiTurn) -> Vec<TurnStatus> {
    timeout(Duration::from_secs(5), async {
        let mut out = Vec::new();
        while let Some(event) = turn.recv().await {
            if let ProviderEvent::TurnEnd { status } = event {
                out.push(status);
            }
        }
        out
    })
    .await
    .expect("peer did not finish")
}

async fn admitted(message: &str, rejection: &str) -> bool {
    let (_dir, mut session) = open().await;
    let mut turn = session.send(message).await.unwrap();
    let result = turn.wait_started().await;
    assert_eq!(ends(&mut turn).await.len(), 1);
    session.close().await.unwrap();
    match result {
        Ok(()) => true,
        Err(ProviderError::Rpc(reason)) if reason == rejection => false,
        Err(error) => panic!("unexpected admission result: {error}"),
    }
}

#[tokio::test]
async fn rejected_after_write() {
    assert_eq!(admitted("reject", "refused").await, false, "INV:A1");
}

#[tokio::test]
async fn no_native_turn() {
    assert_eq!(
        admitted("no-turn", "Pi prompt started no turn").await,
        false,
        "INV:A2"
    );
}

#[tokio::test]
async fn first_identity() {
    let (_dir, mut session) = open().await;
    let mut turn = session.send("identity").await.unwrap();
    let identity = turn.prompt_identity();
    turn.wait_started().await.unwrap();
    assert_eq!(ends(&mut turn).await, [TurnStatus::Completed]);
    session.close().await.unwrap();
    assert_eq!(identity.borrow().as_deref(), Some("first"), "INV:A3");
}

#[tokio::test]
async fn accepted_abort() {
    let (dir, mut session) = open().await;
    let mut turn = session.send("running").await.unwrap();
    turn.wait_started().await.unwrap();
    session.interrupt().await.unwrap();
    let statuses = ends(&mut turn).await;
    // Closing the session may itself send an extra teardown abort.
    let order = fs::read_to_string(dir.path().join("order")).unwrap();
    session.close().await.unwrap();
    assert_eq!(
        order.lines().collect::<Vec<_>>(),
        ["prompt", "clear_queue", "abort"],
        "INV:A4"
    );
    assert_eq!(statuses, [TurnStatus::Canceled], "INV:C2");
}

#[tokio::test]
async fn rejected_abort() {
    let (_dir, mut session) = open().await;
    let mut turn = session.send("too-late").await.unwrap();
    turn.wait_started().await.unwrap();
    assert!(
        matches!(session.interrupt().await, Err(ProviderError::Rpc(s)) if s == "already finished")
    );
    let statuses = ends(&mut turn).await;
    session.close().await.unwrap();
    assert_eq!(statuses, [TurnStatus::Completed], "INV:C1");
}

fn canceled() -> PiEventTranslator {
    let mut tx = PiEventTranslator::default();
    assert!(matches!(
        tx.cancel().as_slice(),
        [ProviderEvent::TurnEnd {
            status: TurnStatus::Canceled
        }]
    ));
    assert_eq!(tx.status(), Some(TurnStatus::Canceled));
    tx
}

#[test]
fn late_frames() {
    let frame = json!({"type":"message_update", "assistantMessageEvent":{"type":"text_delta", "delta":"late"}});
    let mut live = PiEventTranslator::default();
    assert!(
        matches!(live.translate(&frame).as_slice(), [ProviderEvent::Text { text, .. }] if text == "late")
    );
    let mut tx = canceled();
    assert_eq!(tx.translate(&frame).len(), 0, "INV:C3");
    assert!(tx.translate(&json!({"type":"agent_settled"})).is_empty());
    assert_eq!(tx.status(), Some(TurnStatus::Canceled));
}

#[test]
fn late_failure() {
    let mut tx = canceled();
    assert_eq!(tx.fail("late failure").len(), 0, "INV:C4");
    assert_eq!(tx.status(), Some(TurnStatus::Canceled));
}

#[test]
fn repeated_cancel() {
    let mut tx = canceled();
    assert_eq!(tx.cancel().len(), 0, "INV:C5");
    assert_eq!(tx.status(), Some(TurnStatus::Canceled));
}
