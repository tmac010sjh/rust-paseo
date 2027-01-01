//! Bounded, nonblocking admission with disk work confined to a dedicated thread.

use super::{
    log::{ControlLogRecord, JsonLogWriter, LifecycleEvent, LogLevel, LogRecord, RotationPolicy},
    metrics::RuntimeMetrics,
};
use std::{io, path::Path, sync::Arc, thread};
use tokio::sync::{mpsc, oneshot};

pub const DEFAULT_LOG_QUEUE_CAPACITY: usize = 1024;
pub const MAX_LOG_QUEUE_CAPACITY: usize = 65_536;
pub const MAX_LOG_HOSTNAME_BYTES: usize = 255;

#[derive(Clone, Copy, Debug)]
pub struct LogWorkerConfig {
    pub rotation: RotationPolicy,
    pub queue_capacity: usize,
}

impl Default for LogWorkerConfig {
    fn default() -> Self {
        Self {
            rotation: RotationPolicy::default(),
            queue_capacity: DEFAULT_LOG_QUEUE_CAPACITY,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogEnqueueError {
    Full,
    Closed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogWorkerReport {
    pub written_records: u64,
    pub repaired_tail_bytes: u64,
}

// Lifecycle records allocate nothing. Startup and session evidence contain only
// bounded, sanitized fields; no arbitrary JSON, raw stderr, argv or environment.
struct PendingRecord {
    time_ms: u64,
    level: LogLevel,
    event: LifecycleEvent,
    startup: Option<Box<crate::provider_runs::startup::StartupDiagnostic>>,
    control: Option<Box<ControlLogRecord>>,
    failure_stage: Option<&'static str>,
    failure_os_error: Option<i32>,
    failure: Option<crate::failure_diagnostics::FailureDiagnostic>,
}

#[derive(Clone)]
pub struct LogHandle {
    sender: mpsc::Sender<PendingRecord>,
    metrics: Arc<RuntimeMetrics>,
}

impl LogHandle {
    /// Never waits for disk or queue space. Every rejected record is counted.
    pub fn try_log(
        &self,
        time_ms: u64,
        level: LogLevel,
        event: LifecycleEvent,
    ) -> Result<(), LogEnqueueError> {
        self.try_log_with_failure(time_ms, level, event, None, None)
    }

    pub fn try_log_shutdown_failure(
        &self,
        time_ms: u64,
        failure_stage: &'static str,
        failure_os_error: Option<i32>,
    ) -> Result<(), LogEnqueueError> {
        self.try_log_with_failure(
            time_ms,
            LogLevel::Error,
            LifecycleEvent::ShutdownFailed,
            Some(failure_stage),
            failure_os_error,
        )
    }

    fn try_log_with_failure(
        &self,
        time_ms: u64,
        level: LogLevel,
        event: LifecycleEvent,
        failure_stage: Option<&'static str>,
        failure_os_error: Option<i32>,
    ) -> Result<(), LogEnqueueError> {
        self.sender
            .try_send(PendingRecord {
                time_ms,
                level,
                event,
                startup: None,
                control: None,
                failure_stage,
                failure_os_error,
                failure: None,
            })
            .map_err(|error| {
                self.metrics.add_log_dropped(1);
                match error {
                    mpsc::error::TrySendError::Full(_) => LogEnqueueError::Full,
                    mpsc::error::TrySendError::Closed(_) => LogEnqueueError::Closed,
                }
            })
    }

    pub(crate) fn try_startup(
        &self,
        diagnostic: crate::provider_runs::startup::StartupDiagnostic,
    ) -> Result<(), LogEnqueueError> {
        self.sender
            .try_send(PendingRecord {
                time_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
                level: LogLevel::Error,
                event: LifecycleEvent::ProviderStartupFailed,
                startup: Some(Box::new(diagnostic)),
                control: None,
                failure_stage: None,
                failure_os_error: None,
                failure: None,
            })
            .map_err(|error| {
                self.metrics.add_log_dropped(1);
                match error {
                    mpsc::error::TrySendError::Full(_) => LogEnqueueError::Full,
                    mpsc::error::TrySendError::Closed(_) => LogEnqueueError::Closed,
                }
            })
    }

    pub(crate) fn try_control(
        &self,
        event: LifecycleEvent,
        control: ControlLogRecord,
    ) -> Result<(), LogEnqueueError> {
        self.sender
            .try_send(PendingRecord {
                time_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
                level: LogLevel::Info,
                event,
                control: Some(Box::new(control)),
                startup: None,
                failure_stage: None,
                failure_os_error: None,
                failure: None,
            })
            .map_err(|error| {
                self.metrics.add_log_dropped(1);
                match error {
                    mpsc::error::TrySendError::Full(_) => LogEnqueueError::Full,
                    mpsc::error::TrySendError::Closed(_) => LogEnqueueError::Closed,
                }
            })
    }

    pub(crate) fn try_session_failure(
        &self,
        failure: crate::failure_diagnostics::FailureDiagnostic,
    ) -> Result<(), LogEnqueueError> {
        let time_ms = chrono::DateTime::parse_from_rfc3339(&failure.timestamp)
            .map(|time| time.timestamp_millis().max(0) as u64)
            .unwrap_or_default();
        self.sender
            .try_send(PendingRecord {
                time_ms,
                level: LogLevel::Error,
                event: LifecycleEvent::SessionFailed,
                startup: None,
                control: None,
                failure_stage: None,
                failure_os_error: None,
                failure: Some(failure),
            })
            .map_err(|error| {
                self.metrics.add_log_dropped(1);
                match error {
                    mpsc::error::TrySendError::Full(_) => LogEnqueueError::Full,
                    mpsc::error::TrySendError::Closed(_) => LogEnqueueError::Closed,
                }
            })
    }

    /// Admission has closed; only successful `LogWorker::shutdown` confirms flush.
    pub async fn closed(&self) {
        self.sender.closed().await;
    }
}

/// The owner controls lifetime even when producer handles remain alive. Dropping
/// it (including cancellation during shutdown) triggers close, drain and sync.
/// Await `shutdown` to observe I/O errors and confirm durable completion.
#[must_use = "retain the worker owner until shutdown to keep logging active"]
pub struct LogWorker {
    handle: LogHandle,
    stop: oneshot::Sender<()>,
    thread: thread::JoinHandle<io::Result<LogWorkerReport>>,
}

impl LogWorker {
    /// All filesystem work, including startup tail repair, runs on the log thread.
    pub async fn start(
        home: &Path,
        hostname: String,
        config: LogWorkerConfig,
        metrics: Arc<RuntimeMetrics>,
    ) -> io::Result<Self> {
        if !(1..=MAX_LOG_QUEUE_CAPACITY).contains(&config.queue_capacity)
            || hostname.len() > MAX_LOG_HOSTNAME_BYTES
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid log queue capacity or hostname length",
            ));
        }
        let (sender, receiver) = mpsc::channel(config.queue_capacity);
        let (stop, stop_receiver) = oneshot::channel();
        let (ready_sender, ready_receiver) = oneshot::channel();
        let home = home.to_path_buf();
        let worker_metrics = metrics.clone();
        let thread = thread::Builder::new()
            .name("paseo-json-log".to_owned())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().build()?;
                let writer = JsonLogWriter::open(&home, config.rotation)?;
                // If startup was cancelled, stop_receiver is also closed; the
                // loop below still releases the writer and syncs before exit.
                let _ = ready_sender.send(());
                runtime.block_on(run_writer(
                    writer,
                    hostname,
                    receiver,
                    stop_receiver,
                    worker_metrics,
                ))
            })?;
        let handle = LogHandle { sender, metrics };
        if ready_receiver.await.is_err() {
            drop(stop);
            drop(handle);
            return match join_worker(thread).await {
                Err(error) => Err(error),
                Ok(_) => Err(io::Error::other("log worker exited before startup")),
            };
        }
        Ok(Self {
            handle,
            stop,
            thread,
        })
    }

    pub fn handle(&self) -> LogHandle {
        self.handle.clone()
    }

    /// Stop admission through an independent control channel, drain every
    /// admitted record, sync, release the log lock and join without blocking Tokio.
    pub async fn shutdown(self) -> io::Result<LogWorkerReport> {
        let Self {
            handle,
            stop,
            thread,
        } = self;
        let _ = stop.send(());
        drop(handle);
        join_worker(thread).await
    }
}

async fn join_worker(
    thread: thread::JoinHandle<io::Result<LogWorkerReport>>,
) -> io::Result<LogWorkerReport> {
    tokio::task::spawn_blocking(move || {
        thread
            .join()
            .map_err(|_| io::Error::other("log worker panicked"))?
    })
    .await
    .map_err(|_| io::Error::other("log worker join cancelled"))?
}

async fn run_writer(
    mut writer: JsonLogWriter,
    hostname: String,
    mut receiver: mpsc::Receiver<PendingRecord>,
    mut stop: oneshot::Receiver<()>,
    metrics: Arc<RuntimeMetrics>,
) -> io::Result<LogWorkerReport> {
    let mut written_records = 0_u64;
    let mut failure = None;
    loop {
        let record = tokio::select! {
            biased;
            _ = &mut stop => break,
            record = receiver.recv() => match record {
                Some(record) => record,
                None => break,
            },
        };
        match write_pending(&mut writer, &hostname, &record) {
            Ok(()) => written_records = written_records.saturating_add(1),
            Err(error) => {
                fallback_startup(&record);
                metrics.add_log_dropped(1);
                failure = Some(error);
                break;
            }
        }
    }
    // The separate stop channel cannot be starved by a full log queue. Closing
    // the receiver linearizes admission: racing successful try_send calls are
    // included in the drain; all later calls receive Closed.
    receiver.close();
    while let Some(record) = receiver.recv().await {
        if failure.is_none() {
            match write_pending(&mut writer, &hostname, &record) {
                Ok(()) => written_records = written_records.saturating_add(1),
                Err(error) => {
                    fallback_startup(&record);
                    metrics.add_log_dropped(1);
                    failure = Some(error);
                }
            }
        } else {
            fallback_startup(&record);
            metrics.add_log_dropped(1);
        }
    }
    // Attempt to sync the remaining writer after an error. A failed partial
    // write may already have closed its file; successful shutdown is the only
    // durability guarantee. Preserve the original error if sync also fails.
    let sync = writer.sync_all();
    if let Some(error) = failure {
        return Err(error);
    }
    sync?;
    Ok(LogWorkerReport {
        written_records,
        repaired_tail_bytes: writer.repaired_tail_bytes(),
    })
}

fn fallback_startup(record: &PendingRecord) {
    if let Some(diagnostic) = &record.startup {
        diagnostic.journal_fallback();
    }
}

fn write_pending(
    writer: &mut JsonLogWriter,
    hostname: &str,
    record: &PendingRecord,
) -> io::Result<()> {
    let mut entry = LogRecord::new(record.time_ms, record.level, hostname, record.event);
    entry.startup = record.startup.as_deref();
    entry.control = record.control.as_deref();
    entry.failure_stage = record.failure_stage;
    entry.failure_os_error = record.failure_os_error;
    entry.failure = record.failure.as_ref();
    writer.write_record(&entry)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn startup_disk_failure_keeps_journal_correlation() {
        use crate::provider_runs::startup::StartupDiagnostic;
        use paseo_providers::startup::{StartupCategory, StartupFailure, StartupStage, sanitize};
        let ids = [uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2)];
        if std::env::var_os("RUST_PASEO_TEST_STARTUP_LOG_FAILURE").is_none() {
            // A subprocess captures the actual journal output without mutating
            // process-wide stderr or environment in concurrent lib tests.
            let output = tokio::time::timeout(
                std::time::Duration::from_secs(15),
                tokio::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "lifecycle::log_worker::tests::startup_disk_failure_keeps_journal_correlation",
                        "--nocapture",
                    ])
                    .env("RUST_PASEO_TEST_STARTUP_LOG_FAILURE", "1")
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                output.status.success(),
                "child regression failed: {output:?}"
            );
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(!stderr.contains("CANARY"));
            let rows: Vec<serde_json::Value> = stderr
                .lines()
                .map(|line| serde_json::from_str(line).expect("safe JSON journal record"))
                .collect();
            assert_eq!(rows.len(), 2);
            for (row, id) in rows.iter().zip(ids) {
                assert_eq!(row["event"], "provider_startup_failed");
                assert_eq!(row["correlation_id"], id.to_string());
                assert_eq!(row["provider"], "pi");
                assert_eq!(row["category"], "timeout");
                assert_eq!(row["stage"], "handshake");
                assert_eq!(row["elapsed_ms"], 1234);
                assert_eq!(row["active_provider_processes"], 4);
                assert_eq!(row["provider_process_limit"], 64);
                assert_eq!(row["termination"], "timeout_cancellation");
                assert!(row["stderr"].as_str().unwrap().contains("module not found"));
            }
            return;
        }
        let home = tempfile::tempdir().unwrap();
        // A real writer failure with no filesystem or production manipulation.
        let writer = JsonLogWriter::open(
            home.path(),
            RotationPolicy {
                max_bytes: 1,
                archives: 1,
            },
        )
        .unwrap();
        let metrics = Arc::new(RuntimeMetrics::default());
        let (sender, receiver) = mpsc::channel(2);
        let handle = LogHandle {
            sender,
            metrics: metrics.clone(),
        };
        for id in ids {
            handle
                .try_startup(StartupDiagnostic {
                    correlation_id: id.to_string(),
                    provider: "pi",
                    active_provider_processes: 4,
                    provider_process_limit: 64,
                    termination: "timeout_cancellation",
                    failure: StartupFailure::new(
                        StartupCategory::Timeout,
                        StartupStage::Handshake,
                        "handshake timeout /CANARY_PRIVATE/path",
                    )
                    .with_elapsed(std::time::Duration::from_millis(1234))
                    .with_evidence(
                        None,
                        sanitize(
                            "error module not found\nAuthorization: Bearer CANARY_SECRET",
                            2048,
                        ),
                    ),
                })
                .unwrap();
        }
        let (_stop, stop_receiver) = oneshot::channel();
        let error = run_writer(
            writer,
            "fixture-host".into(),
            receiver,
            stop_receiver,
            metrics.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(metrics.health_response().1.log_dropped, 2);
        assert!(
            tokio::fs::read(home.path().join("daemon.log"))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(handle.sender.is_closed());
    }

    #[tokio::test]
    async fn full_queue_cannot_prevent_close_and_durable_drain() {
        let home = tempfile::tempdir().unwrap();
        let writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
        let metrics = Arc::new(RuntimeMetrics::default());
        let (sender, receiver) = mpsc::channel(1);
        let handle = LogHandle {
            sender,
            metrics: metrics.clone(),
        };
        // Keep the consumer unpolled to make saturation deterministic. Disk I/O
        // uses the real writer; only scheduling is controlled by the fixture.
        handle
            .try_log(1000, LogLevel::Info, LifecycleEvent::Started)
            .unwrap();
        assert_eq!(
            handle.try_log(1001, LogLevel::Info, LifecycleEvent::Started),
            Err(LogEnqueueError::Full)
        );
        assert_eq!(
            handle.try_control(
                LifecycleEvent::AgentStop,
                ControlLogRecord {
                    request_id: "saturated-stop".into(),
                    agent_id: "offline".into(),
                    phase: "agent_lock",
                    phase_ms: 0,
                    elapsed_ms: 0,
                    outcome: "started",
                }
            ),
            Err(LogEnqueueError::Full)
        );
        let (stop, stop_receiver) = oneshot::channel();
        stop.send(()).unwrap();
        let report = run_writer(
            writer,
            "fixture-host".to_owned(),
            receiver,
            stop_receiver,
            metrics.clone(),
        )
        .await
        .unwrap();
        assert_eq!(report.written_records, 1);
        assert_eq!(
            handle.try_log(1002, LogLevel::Info, LifecycleEvent::Started),
            Err(LogEnqueueError::Closed)
        );
        assert_eq!(metrics.health_response().1.log_dropped, 3);
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(home.path().join("daemon.log")).unwrap())
                .unwrap();
        assert_eq!(value["time"], 1000);
        // The durable drain releases the exclusive writer lock even with a live handle.
        JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
    }
}
