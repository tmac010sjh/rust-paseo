#![cfg(target_os = "linux")]

use paseo_daemon::lifecycle::{
    log::{JsonLogWriter, LifecycleEvent, LogLevel, LogRecord, RotationPolicy},
    log_worker::{
        LogEnqueueError, LogWorker, LogWorkerConfig, MAX_LOG_HOSTNAME_BYTES, MAX_LOG_QUEUE_CAPACITY,
    },
    metrics::RuntimeMetrics,
};
use std::{
    collections::BTreeSet,
    fs, io,
    os::unix::fs::symlink,
    sync::{Arc, Barrier},
    time::Duration,
};

fn logged_times(home: &std::path::Path) -> Vec<u64> {
    fs::read_to_string(home.join("daemon.log"))
        .unwrap()
        .lines()
        .map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(value["hostname"], "fixture-host");
            value["time"].as_u64().unwrap()
        })
        .collect()
}

#[tokio::test]
async fn worker_repairs_before_ready_drains_then_releases_lock_for_restart() {
    let home = tempfile::tempdir().unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let prefix = LogRecord::new(
        1000,
        LogLevel::Info,
        "fixture-host",
        LifecycleEvent::Started,
    )
    .json_line()
    .unwrap();
    let mut interrupted = prefix.clone();
    interrupted.extend_from_slice(b"{\"time\":");
    fs::write(home.path().join("daemon.log"), interrupted).unwrap();
    let worker = LogWorker::start(
        home.path(),
        "fixture-host".to_owned(),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), prefix);
    let handle = worker.handle();
    for time in 1001..1065 {
        handle
            .try_log(time, LogLevel::Info, LifecycleEvent::Stopped)
            .unwrap();
    }
    let report = worker.shutdown().await.unwrap();
    assert_eq!(report.written_records, 64);
    assert_eq!(report.repaired_tail_bytes, 8);
    assert_eq!(logged_times(home.path()), (1000..1065).collect::<Vec<_>>());
    assert_eq!(metrics.health_response().1.log_dropped, 0);
    handle.closed().await;
    assert_eq!(
        handle.try_log(1065, LogLevel::Info, LifecycleEvent::Started),
        Err(LogEnqueueError::Closed)
    );
    assert_eq!(metrics.health_response().1.log_dropped, 1);

    // Retaining the old producer must neither keep the worker alive nor block restart.
    let next = LogWorker::start(
        home.path(),
        "fixture-host".to_owned(),
        LogWorkerConfig::default(),
        metrics,
    )
    .await
    .unwrap();
    next.handle()
        .try_log(1065, LogLevel::Info, LifecycleEvent::Started)
        .unwrap();
    let report = next.shutdown().await.unwrap();
    assert_eq!(report.written_records, 1);
    assert_eq!(report.repaired_tail_bytes, 0);
    assert_eq!(logged_times(home.path()), (1000..1066).collect::<Vec<_>>());
}

#[tokio::test]
async fn concurrent_producers_have_exact_admission_drop_and_write_accounting() {
    let home = tempfile::tempdir().unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let worker = LogWorker::start(
        home.path(),
        "fixture-host".to_owned(),
        LogWorkerConfig {
            queue_capacity: 32,
            ..LogWorkerConfig::default()
        },
        metrics.clone(),
    )
    .await
    .unwrap();
    let handle = worker.handle();
    let barrier = Barrier::new(8);
    let admitted: BTreeSet<u64> = std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..8)
            .map(|producer| {
                let handle = handle.clone();
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    let mut accepted = Vec::new();
                    for sequence in 0..1000 {
                        let time = producer * 100_000 + sequence;
                        match handle.try_log(time, LogLevel::Info, LifecycleEvent::GcComplete) {
                            Ok(()) => accepted.push(time),
                            Err(error) => assert_eq!(error, LogEnqueueError::Full),
                        }
                    }
                    accepted
                })
            })
            .collect();
        tasks
            .into_iter()
            .flat_map(|task| task.join().unwrap())
            .collect()
    });
    let report = worker.shutdown().await.unwrap();
    let times = logged_times(home.path());
    assert!(!admitted.is_empty());
    assert_eq!(
        times.len(),
        admitted.len(),
        "no duplication or lost admitted record"
    );
    assert_eq!(times.iter().copied().collect::<BTreeSet<_>>(), admitted);
    assert_eq!(report.written_records, admitted.len() as u64);
    assert_eq!(
        metrics.health_response().1.log_dropped,
        8000 - admitted.len() as u64
    );
    for producer in 0..8 {
        let producer_times: Vec<_> = times
            .iter()
            .filter(|time| **time / 100_000 == producer)
            .collect();
        assert!(producer_times.windows(2).all(|pair| pair[0] < pair[1]));
    }
}

#[tokio::test]
async fn io_failure_closes_admission_counts_unwritten_records_and_surfaces_at_shutdown() {
    let home = tempfile::tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    fs::write(outside.path(), b"sentinel").unwrap();
    symlink(outside.path(), home.path().join("daemon.log.1")).unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let max_bytes = LogRecord::new(
        1000,
        LogLevel::Info,
        "fixture-host",
        LifecycleEvent::Started,
    )
    .json_line()
    .unwrap()
    .len() as u64;
    let worker = LogWorker::start(
        home.path(),
        "fixture-host".to_owned(),
        LogWorkerConfig {
            rotation: RotationPolicy {
                max_bytes,
                archives: 3,
            },
            queue_capacity: 16,
        },
        metrics.clone(),
    )
    .await
    .unwrap();
    let handle = worker.handle();
    let mut accepted = 0;
    let mut closed = 0;
    for time in 1000..1008 {
        match handle.try_log(time, LogLevel::Info, LifecycleEvent::Started) {
            Ok(()) => accepted += 1,
            Err(LogEnqueueError::Closed) => closed += 1,
            Err(LogEnqueueError::Full) => panic!("8 records fit in 16 queue slots"),
        }
    }
    tokio::time::timeout(Duration::from_secs(3), handle.closed())
        .await
        .unwrap();
    assert_eq!(
        worker.shutdown().await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(accepted >= 2);
    assert_eq!(accepted + closed, 8);
    assert_eq!(metrics.health_response().1.log_dropped, 7);
    assert_eq!(logged_times(home.path()), [1000]);
    assert_eq!(fs::read(outside.path()).unwrap(), b"sentinel");
    // Failed workers also release their exclusive guard.
    JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
}

#[tokio::test]
async fn dropping_owner_or_unpolled_shutdown_drains_with_retained_producer() {
    for cancel_shutdown in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let metrics = Arc::new(RuntimeMetrics::default());
        let worker = LogWorker::start(
            home.path(),
            "fixture-host".to_owned(),
            LogWorkerConfig::default(),
            metrics.clone(),
        )
        .await
        .unwrap();
        let handle = worker.handle();
        for time in 1000..1064 {
            handle
                .try_log(time, LogLevel::Info, LifecycleEvent::Started)
                .unwrap();
        }
        if cancel_shutdown {
            drop(worker.shutdown());
        } else {
            drop(worker);
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            handle.closed().await;
            loop {
                match JsonLogWriter::open(home.path(), RotationPolicy::default()) {
                    Ok(writer) => break writer,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(error) => panic!("unexpected reopen failure: {error}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(logged_times(home.path()), (1000..1064).collect::<Vec<_>>());
        assert_eq!(metrics.health_response().1.log_dropped, 0);
    }
}

#[tokio::test]
async fn startup_propagates_path_errors_and_validates_memory_bounds() {
    let home = tempfile::tempdir().unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    for capacity in [0, MAX_LOG_QUEUE_CAPACITY + 1] {
        let result = LogWorker::start(
            home.path(),
            "fixture-host".to_owned(),
            LogWorkerConfig {
                queue_capacity: capacity,
                ..LogWorkerConfig::default()
            },
            metrics.clone(),
        )
        .await;
        assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidInput));
    }
    let result = LogWorker::start(
        home.path(),
        "h".repeat(MAX_LOG_HOSTNAME_BYTES + 1),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await;
    assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidInput));
    assert!(!home.path().join("daemon.log").exists());
    let outside = tempfile::NamedTempFile::new().unwrap();
    fs::write(outside.path(), b"sentinel").unwrap();
    symlink(outside.path(), home.path().join("daemon.log")).unwrap();
    assert!(
        LogWorker::start(
            home.path(),
            "fixture-host".to_owned(),
            LogWorkerConfig::default(),
            metrics,
        )
        .await
        .is_err()
    );
    assert_eq!(fs::read(outside.path()).unwrap(), b"sentinel");
}

#[tokio::test]
async fn worker_rotates_whole_records_and_retains_three_archives() {
    let home = tempfile::tempdir().unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let size = LogRecord::new(
        1000,
        LogLevel::Info,
        "fixture-host",
        LifecycleEvent::Started,
    )
    .json_line()
    .unwrap()
    .len() as u64;
    let worker = LogWorker::start(
        home.path(),
        "fixture-host".to_owned(),
        LogWorkerConfig {
            rotation: RotationPolicy {
                max_bytes: size * 2,
                archives: 3,
            },
            ..LogWorkerConfig::default()
        },
        metrics.clone(),
    )
    .await
    .unwrap();
    for time in 1000..1010 {
        worker
            .handle()
            .try_log(time, LogLevel::Info, LifecycleEvent::Started)
            .unwrap();
    }
    let report = worker.shutdown().await.unwrap();
    assert_eq!(report.written_records, 10);
    assert_eq!(logged_times(home.path()), [1008, 1009]);
    for (archive, expected) in [(1, [1006, 1007]), (2, [1004, 1005]), (3, [1002, 1003])] {
        let text = fs::read_to_string(home.path().join(format!("daemon.log.{archive}"))).unwrap();
        let times: Vec<_> = text
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["time"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(times, expected);
    }
    assert!(!home.path().join("daemon.log.4").exists());
    assert_eq!(metrics.health_response().1.log_dropped, 0);
}
