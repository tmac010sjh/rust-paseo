#![cfg(target_os = "linux")]

use paseo_daemon::lifecycle::{
    metrics::{Phase, RuntimeMetrics},
    shutdown::{DEFAULT_SHUTDOWN_GRACE, ShutdownCoordinator, ShutdownReason},
};
use std::{
    sync::{Arc, Barrier},
    time::Duration,
};

#[test]
fn health_follows_startup_and_cannot_return_to_ready_after_shutdown() {
    let metrics = RuntimeMetrics::default();
    assert_eq!(metrics.health_response().0, 503);
    assert!(!metrics.advance(Phase::Ready));
    assert!(metrics.advance(Phase::Recovering));
    assert!(metrics.advance(Phase::Ready));
    assert_eq!(metrics.health_response().0, 200);
    assert!(metrics.advance(Phase::Draining));
    assert!(!metrics.advance(Phase::Ready));
    assert_eq!(metrics.health_response().0, 503);
    assert!(metrics.advance(Phase::Stopped));
    assert!(!metrics.advance(Phase::Draining));
    assert!(!metrics.advance(Phase::Stopped));
    let failed_start = RuntimeMetrics::default();
    assert!(failed_start.advance(Phase::Draining));
    assert!(!failed_start.advance(Phase::Recovering));
    assert!(failed_start.advance(Phase::Stopped));
    let json = serde_json::to_value(metrics.health_response().1).unwrap();
    assert_eq!(json["schemaVersion"], 1);
    assert_eq!(json["phase"], "stopped");
    assert!(json.get("home").is_none());
}

#[test]
fn metrics_balance_cancellation_guards_across_threads() {
    let metrics = Arc::new(RuntimeMetrics::default());
    let barrier = Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let metrics = &metrics;
            let barrier = &barrier;
            scope.spawn(move || {
                let _session = metrics.session();
                let _connection = metrics.connection();
                barrier.wait();
                barrier.wait();
                for _ in 0..100 {
                    let _guard = metrics.session();
                    metrics.add_recovered(1);
                    metrics.add_gc_removed(2);
                }
            });
        }
        barrier.wait();
        let snapshot = metrics.health_response().1;
        assert_eq!(snapshot.active_sessions, 8);
        assert_eq!(snapshot.active_connections, 8);
        barrier.wait();
    });
    let snapshot = metrics.health_response().1;
    assert_eq!(snapshot.active_sessions, 0);
    assert_eq!(snapshot.active_connections, 0);
    assert_eq!(snapshot.recovered_sessions, 800);
    assert_eq!(snapshot.gc_removed, 1600);
    metrics.add_log_dropped(u64::MAX);
    metrics.add_log_dropped(1);
    assert_eq!(metrics.health_response().1.log_dropped, u64::MAX);
}

#[tokio::test]
async fn shutdown_broadcast_reaches_existing_and_late_workers_without_extending_deadline() {
    let coordinator = ShutdownCoordinator::default();
    let mut early = coordinator.subscribe();
    assert!(early.borrow().is_none());
    let before = tokio::time::Instant::now();
    assert!(coordinator.request(ShutdownReason::Sigterm));
    tokio::time::timeout(Duration::from_secs(1), early.changed())
        .await
        .unwrap()
        .unwrap();
    let first = early.borrow_and_update().unwrap();
    assert_eq!(first.reason, ShutdownReason::Sigterm);
    assert!(first.deadline >= before + DEFAULT_SHUTDOWN_GRACE);
    assert!(first.deadline <= tokio::time::Instant::now() + DEFAULT_SHUTDOWN_GRACE);
    assert!(!coordinator.request(ShutdownReason::Sigint));
    assert!(!coordinator.request(ShutdownReason::Rpc));
    let late = coordinator.subscribe();
    assert_eq!(*late.borrow(), Some(first));
    assert!(!early.has_changed().unwrap());
}

#[test]
fn shutdown_racing_requests_have_one_winner_even_without_subscribers() {
    let coordinator = ShutdownCoordinator::default();
    let barrier = Barrier::new(8);
    let winners: usize = std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let coordinator = &coordinator;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    usize::from(coordinator.request(ShutdownReason::Internal))
                })
            })
            .collect();
        tasks.into_iter().map(|task| task.join().unwrap()).sum()
    });
    assert_eq!(winners, 1);
    assert!(coordinator.subscribe().borrow().is_some());
    assert!(ShutdownCoordinator::new(Duration::ZERO).is_err());
    assert!(ShutdownCoordinator::new(Duration::from_secs(301)).is_err());
}
