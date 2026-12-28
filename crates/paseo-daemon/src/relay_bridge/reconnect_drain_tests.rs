use super::*;
use crate::relay_bridge::ingress::{RequestIngress, schedule};
use serde_json::json;
use tokio::sync::mpsc;

#[test]
fn invalid_retry_windows_are_rejected_before_start_and_capped_retries_reset() {
    let second = Duration::from_secs(1);
    for initial in [Duration::ZERO, second * 2] {
        let limits = RelayLimits {
            reconnect_initial: initial,
            reconnect_max: second,
            ..Default::default()
        };
        assert!(matches!(
            limits.validate(),
            Err(BridgeError::Config("invalid relay limits"))
        ));
        assert!(std::panic::catch_unwind(|| ReconnectBackoff::new(initial, second, 0)).is_err());
    }
    let mut retry = ReconnectBackoff::new(second, second * 8, 0);
    for _ in 0..2 {
        for i in 0..140 {
            let max = second * (1 << i.min(3));
            assert!((max / 2..=max).contains(&retry.next_delay()));
            assert_eq!(retry.attempt(), i + 1);
        }
        retry.reset();
        assert_eq!(retry.attempt(), 0);
    }
}

#[tokio::test]
async fn queued_disconnect_and_duplicate_cancel_leave_only_the_new_generation() {
    let mut data = DataTasks::default();
    let old = SessionToken {
        connection_id: "reconnect".into(),
        generation: 1,
    };
    let new = SessionToken {
        generation: 2,
        ..old.clone()
    };
    let url = Url::parse("ws://127.0.0.1:0/ws").unwrap();
    data.pending.push_back((old.clone(), url.clone()));
    data.pending.push_back((new.clone(), url.clone()));
    data.cancel(&old);
    data.cancel(&old);
    assert_eq!(data.pending, [(new, url)]);
    data.clear().await;
    assert!(
        data.pending.is_empty()
            && data.jobs.is_empty()
            && data.tokens.is_empty()
            && data.aborts.is_empty()
    );
}

#[tokio::test]
async fn full_and_closed_destinations_never_consume_another_sessions_slot() {
    let (local, rx) = RequestIngress::channel(NonZeroUsize::new(1).unwrap());
    let remote = local.remote();
    let (tx, mut out) = mpsc::channel(1);
    let (other, mut healthy) = mpsc::channel(1);
    assert!(remote.deliver(&tx, json!("one")));
    assert!(!local.deliver(&tx, json!("full")));
    assert!(!remote.deliver(&other, json!("remote backlog")));
    assert_eq!(other.capacity(), 1);
    assert!(local.deliver(&other, json!("two")));
    let task = tokio::spawn(schedule(rx));
    assert_eq!(healthy.recv().await, Some(json!("two")));
    assert_eq!(out.recv().await, Some(json!("one")));
    drop(out);
    assert!(!remote.deliver(&tx, json!("closed")));
    assert!(remote.deliver(&other, json!("retry")));
    drop((local, remote));
    task.await.unwrap();
    assert_eq!(healthy.recv().await, Some(json!("retry")));
    drop(other);
    assert_eq!(healthy.recv().await, None);
}
