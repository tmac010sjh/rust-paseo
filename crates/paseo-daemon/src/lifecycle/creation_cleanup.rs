//! Daemon-owned timer over storage's shared lease/stripe/cursor TTL sweep.

use std::{io, sync::Arc, time::Duration};

use paseo_storage::{CreationStore, TtlPolicy};
use tokio::{sync::oneshot, task::JoinHandle, time::MissedTickBehavior};

use super::{
    log::{LifecycleEvent, LogLevel},
    log_worker::LogHandle,
    metrics::RuntimeMetrics,
};

#[derive(Clone, Debug)]
pub struct CreationCleanupConfig {
    pub policy: TtlPolicy,
    pub interval: Duration,
}

impl Default for CreationCleanupConfig {
    fn default() -> Self {
        Self {
            policy: TtlPolicy::default(),
            interval: Duration::from_secs(3600),
        }
    }
}

pub struct CreationCleanup {
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl CreationCleanup {
    pub fn start(
        store: CreationStore,
        config: CreationCleanupConfig,
        metrics: Arc<RuntimeMetrics>,
        log: LogHandle,
    ) -> io::Result<Self> {
        if config.interval.is_zero() || config.policy.scan_budget == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cleanup interval and scan budget must be positive",
            ));
        }
        let (stop, mut stopping) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval(config.interval);
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopping => break,
                    _ = timer.tick() => {
                        // Do not cancel a sweep: its blocking transaction must
                        // finish before the service releases exclusive PID ownership.
                        let (level, event) = match store.cleanup(config.policy.clone()).await {
                            Ok(report) => {
                                let removed = (report.removed_receipts as u64)
                                    .saturating_add(report.removed_claims as u64)
                                    .saturating_add(report.removed_lease_files as u64);
                                metrics.add_gc_removed(removed);
                                if report.errors > 0 {
                                    (LogLevel::Error, LifecycleEvent::GcFailed)
                                } else if removed > 0 {
                                    (LogLevel::Info, LifecycleEvent::GcComplete)
                                } else {
                                    continue;
                                }
                            }
                            Err(_) => (LogLevel::Error, LifecycleEvent::GcFailed),
                        };
                        let _ = log.try_log(
                            chrono::Utc::now().timestamp_millis().max(0) as u64,
                            level,
                            event,
                        );
                    }
                }
            }
        });
        Ok(Self {
            stop: Some(stop),
            task: Some(task),
        })
    }

    /// Stop admitting ticks, then join the current sweep rather than aborting it.
    pub async fn shutdown(mut self) -> io::Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            task.await
                .map_err(|_| io::Error::other("creation cleanup task failed"))?;
        }
        Ok(())
    }
}

impl Drop for CreationCleanup {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

#[cfg(test)]
#[path = "sweep_drain_tests.rs"]
mod sweep_drain_tests;
