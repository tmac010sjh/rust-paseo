use super::*;
use crate::transport::SessionFrame;
use paseo_git::GitService;
use paseo_storage::JsonRegistry;
use std::time::Duration;
use tokio::{process::Command, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_owner_output_closes_only_that_connection_and_release_fences_replay() {
    let home = tempfile::tempdir().unwrap();
    let output = Command::new("/usr/bin/git")
        .args(["init", "-q", "-b", "main"])
        .arg(home.path())
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    registry.upsert(json!({"workspaceId":"a","cwd":home.path(),"kind":"local_checkout","branch":"main","archivedAt":null})).await.unwrap();
    let git = tokio::task::spawn_blocking(GitService::default)
        .await
        .unwrap();
    let pipeline = CheckoutPipeline::new(crate::git_execution::GitExecution::new(git), registry);
    let slow = CheckoutEvents::new();
    let healthy = CheckoutEvents::new();
    let (slow_output, _slow_receiver) = SessionOutput::channel(1);
    let (healthy_output, mut receiver) = SessionOutput::channel(16);
    let slow_stopping = watch::channel(false).0;
    let healthy_stopping = watch::channel(false).0;
    slow.start(
        pipeline.clone(),
        slow_output.clone(),
        slow_stopping.clone(),
        false,
    );
    healthy.start(
        pipeline.clone(),
        healthy_output.clone(),
        healthy_stopping.clone(),
        false,
    );
    let request = json!({"type":"session.events.set_subscription.request","requestId":"subscribe","events":["checkout_status_update"]});
    slow.control(&pipeline, &slow_output, &slow_stopping, &request)
        .unwrap();
    healthy
        .control(&pipeline, &healthy_output, &healthy_stopping, &request)
        .unwrap();
    let SessionFrame::Json(ack) = receiver.recv().await.unwrap() else {
        panic!("ACK must be JSON")
    };
    let id = ack["payload"]["subscriptionId"].as_str().unwrap();
    assert_eq!(ack["type"], "session.events.set_subscription.response");
    let update = timeout(Duration::from_secs(10), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    let SessionFrame::Json(update) = update else {
        panic!("status must be JSON")
    };
    assert_eq!(update["payload"]["subscriptionId"], id);
    timeout(Duration::from_secs(10), async {
        while !*slow_stopping.borrow() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!*healthy_stopping.borrow());
    slow.shutdown();
    healthy.control(&pipeline, &healthy_output, &healthy_stopping,
        &json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})).unwrap();
    let SessionFrame::Json(released) = receiver.recv().await.unwrap() else {
        panic!("release must be JSON")
    };
    assert_eq!(released["type"], "subscription.release.response");
    // Waking the worker after release cannot enqueue an old-owner replay.
    pipeline.invalidate();
    assert!(
        timeout(Duration::from_millis(650), receiver.recv())
            .await
            .is_err()
    );
    assert!(!*healthy_stopping.borrow());
    healthy.shutdown();
    pipeline.shutdown();
}
