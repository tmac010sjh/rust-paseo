use super::*;
use crate::transport::{SessionFrame, SessionOutputReceiver};
use paseo_git::GitService;
use serde_json::json;
use std::{os::unix::fs::PermissionsExt, path::Path};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(8);

async fn repo() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    assert!(
        tokio::process::Command::new("/usr/bin/git")
            .args(["init", "-q"])
            .arg(root.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .await
            .unwrap()
            .status
            .success()
    );
    root
}
async fn service() -> GitService {
    tokio::task::spawn_blocking(GitService::default)
        .await
        .unwrap()
}
fn request(root: &Path) -> Value {
    json!({"type":"subscribe_checkout_diff_request","requestId":"initial","subscriptionId":"slot","cwd":root,"compare":{"mode":"uncommitted"}})
}
async fn receive(rx: &mut SessionOutputReceiver) -> Value {
    match timeout(WAIT, rx.recv()).await.unwrap().unwrap() {
        SessionFrame::Json(value) => value,
        SessionFrame::Binary(_) | SessionFrame::Stream(_) => panic!("diff updates are JSON"),
    }
}
async fn exists(path: &Path) {
    timeout(WAIT, async {
        while !tokio::fs::try_exists(path).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn idle(execution: &GitExecution) {
    timeout(WAIT, async {
        while execution.metrics().0 != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn owned_diffs_assign_host_ids_keep_multiple_streams_and_reject_client_ids() {
    let repo = repo().await;
    let execution = GitExecution::new(service().await);
    let (output, mut rx) = SessionOutput::channel(8);
    let subscriptions = DiffSubscriptions::with_ownership(output, watch::channel(false).0, true);
    let mut request = request(repo.path());
    assert_eq!(
        subscriptions
            .subscribe(execution.clone(), &request)
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST"
    );
    request.as_object_mut().unwrap().remove("subscriptionId");
    subscriptions
        .subscribe(execution.clone(), &request)
        .await
        .unwrap();
    let a = receive(&mut rx).await["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    subscriptions.subscribe(execution, &request).await.unwrap();
    let b = receive(&mut rx).await["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, b);
    assert_eq!(subscriptions.state.lock().unwrap().slots.len(), 2);
    assert!(subscriptions.release(&a));
    assert!(!subscriptions.release(&a));
    tokio::fs::write(repo.path().join("owned.txt"), "owned\n")
        .await
        .unwrap();
    let update = receive(&mut rx).await;
    assert_eq!(update["payload"]["subscriptionId"], b);
    assert_eq!(update["payload"]["files"][0]["path"], "owned.txt");
    subscriptions.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturated_diff_output_stops_only_its_owner_and_shutdown_stops_polling() {
    let repo = repo().await;
    let execution = GitExecution::new(service().await);
    let (slow_out, _slow_rx) = SessionOutput::channel(1);
    let slow_stop = watch::channel(false).0;
    let mut stopped = slow_stop.subscribe();
    let slow = DiffSubscriptions::new(slow_out, slow_stop);
    slow.subscribe(execution.clone(), &request(repo.path()))
        .await
        .unwrap();
    let (fast_out, mut fast_rx) = SessionOutput::channel(4);
    let fast_stop = watch::channel(false).0;
    let fast = DiffSubscriptions::new(fast_out, fast_stop.clone());
    fast.subscribe(execution.clone(), &request(repo.path()))
        .await
        .unwrap();
    assert_eq!(
        receive(&mut fast_rx).await["type"],
        "subscribe_checkout_diff_response"
    );
    tokio::fs::write(repo.path().join("file.txt"), "new\n")
        .await
        .unwrap();
    timeout(WAIT, stopped.changed()).await.unwrap().unwrap();
    assert!(*stopped.borrow());
    let updated = receive(&mut fast_rx).await;
    assert_eq!(updated["type"], "checkout_diff_update");
    assert_eq!(updated["payload"]["files"][0]["path"], "file.txt");
    assert!(!*fast_stop.borrow());
    slow.shutdown();
    fast.shutdown();
    assert!(slow.state.lock().unwrap().slots.is_empty());
    assert!(fast.state.lock().unwrap().slots.is_empty());
    idle(&execution).await;
    let loads = execution.metrics().2;
    tokio::time::sleep(POLL * 3).await;
    assert_eq!(
        execution.metrics().2,
        loads,
        "closed subscriptions must not launch new reads"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_and_unsubscribe_fence_inflight_results_without_releasing_git_permits() {
    let first = repo().await;
    let second = repo().await;
    let control = tempfile::tempdir().unwrap();
    let block = control.path().join("block");
    let started = control.path().join("started");
    let release = control.path().join("release");
    let program = control.path().join("git-delayed");
    tokio::fs::write(&program, format!("#!/bin/sh\nif [ -f '{}' ]; then\n  printf started > '{}'\n  while [ ! -f '{}' ]; do /bin/sleep 0.01; done\nfi\nexec /usr/bin/git \"$@\"\n", block.display(), started.display(), release.display())).await.unwrap();
    tokio::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let execution = GitExecution::with_program(service().await, program);
    let (output, mut rx) = SessionOutput::channel(4);
    let stop = watch::channel(false).0;
    let subscriptions = DiffSubscriptions::new(output, stop.clone());
    subscriptions
        .subscribe(execution.clone(), &request(first.path()))
        .await
        .unwrap();
    receive(&mut rx).await;
    tokio::fs::write(&block, "block").await.unwrap();
    tokio::fs::write(first.path().join("old.txt"), "old owner\n")
        .await
        .unwrap();
    exists(&started).await;
    tokio::fs::remove_file(&block).await.unwrap();
    subscriptions
        .subscribe(execution.clone(), &request(second.path()))
        .await
        .unwrap();
    let replaced = receive(&mut rx).await;
    assert_eq!(replaced["payload"]["cwd"], json!(second.path()));
    assert_eq!(replaced["payload"]["files"], json!([]));
    assert_eq!(
        execution.metrics().0,
        1,
        "the replaced poll's Git flight is still owned"
    );
    tokio::fs::write(&release, "go").await.unwrap();
    idle(&execution).await;
    assert!(
        timeout(POLL * 2, rx.recv()).await.is_err(),
        "old results must not cross the replacement ack"
    );

    tokio::fs::remove_file(&release).await.unwrap();
    tokio::fs::remove_file(&started).await.unwrap();
    tokio::fs::write(&block, "block").await.unwrap();
    exists(&started).await;
    subscriptions
        .unsubscribe(&json!({"subscriptionId":"slot"}))
        .await
        .unwrap();
    assert!(subscriptions.state.lock().unwrap().slots.is_empty());
    assert_eq!(
        execution.metrics().0,
        1,
        "unsubscribe cannot release a running Git flight's permit"
    );
    tokio::fs::remove_file(&block).await.unwrap();
    tokio::fs::write(&release, "go").await.unwrap();
    idle(&execution).await;
    let loads = execution.metrics().2;
    assert!(timeout(POLL * 3, rx.recv()).await.is_err());
    assert_eq!(execution.metrics().2, loads);
    assert!(!*stop.borrow());
    subscriptions.shutdown();
}

#[tokio::test]
async fn full_initial_output_and_closed_state_never_publish_a_polling_slot() {
    let repo = repo().await;
    let execution = GitExecution::new(service().await);
    let (output, _rx) = SessionOutput::channel(1);
    output.try_send(json!({"type":"occupied"})).unwrap();
    let stop = watch::channel(false).0;
    let subscriptions = DiffSubscriptions::new(output, stop.clone());
    let error = subscriptions
        .subscribe(execution.clone(), &request(repo.path()))
        .await
        .unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert!(*stop.borrow());
    assert!(subscriptions.state.lock().unwrap().slots.is_empty());
    subscriptions.shutdown();
    let loads = execution.metrics().2;
    assert!(
        subscriptions
            .subscribe(execution.clone(), &request(repo.path()))
            .await
            .is_err()
    );
    assert_eq!(execution.metrics().2, loads);
}

#[tokio::test]
async fn disconnect_during_real_diff_bootstrap_never_publishes_the_late_ack() {
    let repository = repo().await;
    let execution = GitExecution::new(service().await);
    let (output, mut rx) = SessionOutput::channel(4);
    let stop = watch::channel(false).0;
    let subscriptions = DiffSubscriptions::new(output, stop.clone());
    let input = request(repository.path());
    let pending = subscriptions.subscribe(execution.clone(), &input);
    tokio::pin!(pending);
    // The serial lock is uncontended. The first pending poll is in the
    // asynchronous Git bootstrap after validation and before owner publication.
    tokio::select! {
        biased;
        _=&mut pending=>panic!("bootstrap completed inline"),
        _=std::future::ready(())=>{}
    }
    assert!(subscriptions.serial.try_lock().is_err());
    subscriptions.shutdown();
    let error = timeout(WAIT, pending).await.unwrap().unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert_eq!(error.message, "Session is closing");
    assert!(subscriptions.state.lock().unwrap().slots.is_empty());
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    idle(&execution).await;
    let (output, mut rx) = SessionOutput::channel(4);
    let replacement = DiffSubscriptions::new(output, stop.clone());
    replacement
        .subscribe(execution.clone(), &input)
        .await
        .unwrap();
    let response = receive(&mut rx).await;
    assert_eq!(response["payload"]["requestId"], "initial");
    assert_eq!(response["payload"]["files"], json!([]));
    stop.send_replace(true);
    timeout(WAIT, async {
        while stop.receiver_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for _ in 0..2 {
        replacement.unsubscribe(&input).await.unwrap();
    }
    assert!(replacement.state.lock().unwrap().slots.is_empty());
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    idle(&execution).await;
}

#[path = "diff_retirement_tests.rs"]
mod diff_retirement_tests;
