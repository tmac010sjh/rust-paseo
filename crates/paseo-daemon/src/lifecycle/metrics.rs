//! Lock-free daemon health and diagnostic metrics. Snapshots are intentionally
//! approximate: independent atomics avoid blocking request and provider paths.

use serde::{Deserialize, Serialize};
use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

const HISTOGRAM_BUCKETS_MS: [u64; 8] = [1, 5, 10, 25, 50, 100, 250, 1_000];
const HISTOGRAM_SLOTS: usize = HISTOGRAM_BUCKETS_MS.len() + 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Phase {
    Starting,
    Recovering,
    Ready,
    Draining,
    Stopped,
}

impl Phase {
    fn from_byte(value: u8) -> Self {
        match value {
            0 => Self::Starting,
            1 => Self::Recovering,
            2 => Self::Ready,
            3 => Self::Draining,
            _ => Self::Stopped,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthSnapshot {
    pub schema_version: u8,
    pub phase: Phase,
    pub uptime_ms: u64,
    pub active_sessions: u64,
    pub active_connections: u64,
    pub recovered_sessions: u64,
    pub gc_removed: u64,
    pub log_dropped: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistogramSnapshot {
    /// Upper bounds in milliseconds; the last bucket is +Inf.
    pub bounds_ms: Vec<u64>,
    /// Non-cumulative buckets. Prometheus exposition converts these to cumulative.
    pub buckets: Vec<u64>,
    pub count: u64,
    pub sum_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeSnapshot {
    pub active_provider_processes: u64,
    pub queue_depth: u64,
    pub storage_operations: u64,
    pub requests: HistogramSnapshot,
    pub stream_first_byte: HistogramSnapshot,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessSnapshot {
    pub rss_bytes: Option<u64>,
    pub open_file_descriptors: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticsSnapshot {
    pub health: HealthSnapshot,
    pub runtime: RuntimeSnapshot,
    pub process: ProcessSnapshot,
}

struct AtomicHistogram {
    buckets: [AtomicU64; HISTOGRAM_SLOTS],
    sum_ms: AtomicU64,
}

impl Default for AtomicHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_ms: AtomicU64::new(0),
        }
    }
}

impl AtomicHistogram {
    fn observe(&self, duration: Duration) {
        let millis = duration.as_millis().min(u64::MAX as u128) as u64;
        let bucket = HISTOGRAM_BUCKETS_MS
            .iter()
            .position(|bound| millis <= *bound)
            .unwrap_or(HISTOGRAM_SLOTS - 1);
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        saturating_add(&self.sum_ms, millis);
    }

    fn snapshot(&self) -> HistogramSnapshot {
        let buckets: Vec<u64> = self
            .buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .collect();
        // Derive count from these exact samples: concurrent observations must not
        // make Prometheus +Inf disagree with _count. The sum remains approximate.
        let count = buckets
            .iter()
            .fold(0u64, |sum, count| sum.saturating_add(*count));
        HistogramSnapshot {
            bounds_ms: HISTOGRAM_BUCKETS_MS.to_vec(),
            buckets,
            count,
            sum_ms: self.sum_ms.load(Ordering::Relaxed),
        }
    }
}

#[path = "timeline_metrics.rs"]
pub(crate) mod timeline;

pub struct RuntimeMetrics {
    timeline: timeline::TimelineMetrics,
    started: Instant,
    phase: AtomicU8,
    sessions: AtomicU64,
    connections: AtomicU64,
    recovered: AtomicU64,
    gc_removed: AtomicU64,
    log_dropped: AtomicU64,
    provider_processes: AtomicU64,
    queue_depth: AtomicU64,
    storage_operations: AtomicU64,
    requests: AtomicHistogram,
    stream_first_byte: AtomicHistogram,
}

impl Default for RuntimeMetrics {
    fn default() -> Self {
        Self {
            timeline: timeline::TimelineMetrics::default(),
            started: Instant::now(),
            phase: AtomicU8::new(Phase::Starting as u8),
            sessions: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            recovered: AtomicU64::new(0),
            gc_removed: AtomicU64::new(0),
            log_dropped: AtomicU64::new(0),
            provider_processes: AtomicU64::new(0),
            queue_depth: AtomicU64::new(0),
            storage_operations: AtomicU64::new(0),
            requests: AtomicHistogram::default(),
            stream_first_byte: AtomicHistogram::default(),
        }
    }
}

impl RuntimeMetrics {
    /// Ordinary transitions are adjacent; failures/signals may drain any startup phase.
    pub fn advance(&self, next: Phase) -> bool {
        self.phase
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                if next as u8 == current + 1 || (next == Phase::Draining && current < next as u8) {
                    Some(next as u8)
                } else {
                    None
                }
            })
            .is_ok()
    }

    pub fn session(self: &Arc<Self>) -> ActivityGuard {
        self.activity(ActivityKind::Session)
    }
    pub fn connection(self: &Arc<Self>) -> ActivityGuard {
        self.activity(ActivityKind::Connection)
    }
    pub fn provider_process(self: &Arc<Self>) -> ActivityGuard {
        self.activity(ActivityKind::ProviderProcess)
    }

    pub(crate) fn queued_request(self: &Arc<Self>) -> ActivityGuard {
        self.activity(ActivityKind::QueuedRequest)
    }

    fn activity(self: &Arc<Self>, kind: ActivityKind) -> ActivityGuard {
        self.activity_counter(kind).fetch_add(1, Ordering::Relaxed);
        ActivityGuard {
            metrics: self.clone(),
            kind,
        }
    }

    fn activity_counter(&self, kind: ActivityKind) -> &AtomicU64 {
        match kind {
            ActivityKind::QueuedRequest => &self.queue_depth,
            ActivityKind::Session => &self.sessions,
            ActivityKind::Connection => &self.connections,
            ActivityKind::ProviderProcess => &self.provider_processes,
        }
    }

    pub fn observe_request(&self, duration: Duration) {
        self.requests.observe(duration);
    }
    pub fn observe_stream_first_byte(&self, duration: Duration) {
        self.stream_first_byte.observe(duration);
    }
    pub fn set_queue_depth(&self, depth: u64) {
        self.queue_depth.store(depth, Ordering::Relaxed);
    }
    pub fn add_queue_depth(&self, count: u64) {
        saturating_add(&self.queue_depth, count);
    }
    pub fn remove_queue_depth(&self, count: u64) {
        let _ = self
            .queue_depth
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(count))
            });
    }
    pub fn add_storage_operations(&self, count: u64) {
        saturating_add(&self.storage_operations, count);
    }

    pub fn add_recovered(&self, count: u64) {
        saturating_add(&self.recovered, count);
    }
    pub fn add_gc_removed(&self, count: u64) {
        saturating_add(&self.gc_removed, count);
    }
    pub fn add_log_dropped(&self, count: u64) {
        saturating_add(&self.log_dropped, count);
    }

    pub fn health_response(&self) -> (u16, HealthSnapshot) {
        let snapshot = self.health_snapshot();
        let status = if snapshot.phase == Phase::Ready {
            200
        } else {
            503
        };
        (status, snapshot)
    }

    pub fn diagnostics_response(&self) -> (u16, DiagnosticsSnapshot) {
        let (status, health) = self.health_response();
        let snapshot = DiagnosticsSnapshot {
            health,
            runtime: RuntimeSnapshot {
                active_provider_processes: self.provider_processes.load(Ordering::Relaxed),
                queue_depth: self.queue_depth.load(Ordering::Relaxed),
                storage_operations: self.storage_operations.load(Ordering::Relaxed),
                requests: self.requests.snapshot(),
                stream_first_byte: self.stream_first_byte.snapshot(),
            },
            process: process_snapshot(),
        };
        (status, snapshot)
    }

    pub fn prometheus_text(&self) -> String {
        let diagnostics = self.diagnostics_response().1;
        let mut output = String::with_capacity(2048);
        macro_rules! gauge {
            ($name:literal, $help:literal, $value:expr) => {{
                output.push_str(concat!(
                    "# HELP ",
                    $name,
                    " ",
                    $help,
                    "\n# TYPE ",
                    $name,
                    " gauge\n"
                ));
                output.push_str($name);
                output.push(' ');
                output.push_str(&$value.to_string());
                output.push('\n');
            }};
        }
        gauge!(
            "paseo_daemon_active_sessions",
            "Currently active sessions.",
            diagnostics.health.active_sessions
        );
        gauge!(
            "paseo_daemon_active_connections",
            "Currently active transport connections.",
            diagnostics.health.active_connections
        );
        gauge!(
            "paseo_daemon_active_provider_processes",
            "Currently active provider processes.",
            diagnostics.runtime.active_provider_processes
        );
        gauge!(
            "paseo_daemon_queue_depth",
            "Current queued work depth.",
            diagnostics.runtime.queue_depth
        );
        output.push_str(
            "# HELP paseo_daemon_storage_operations_total Logical persistent-operation RPCs observed since process start.\n# TYPE paseo_daemon_storage_operations_total counter\n",
        );
        output.push_str(&format!(
            "paseo_daemon_storage_operations_total {}\n",
            diagnostics.runtime.storage_operations
        ));
        if let Some(rss) = diagnostics.process.rss_bytes {
            gauge!(
                "paseo_daemon_process_rss_bytes",
                "Resident memory of this process.",
                rss
            );
        }
        if let Some(fds) = diagnostics.process.open_file_descriptors {
            gauge!(
                "paseo_daemon_process_open_fds",
                "Open file descriptors owned by this process.",
                fds
            );
        }
        append_histogram(
            &mut output,
            "paseo_daemon_request_duration_milliseconds",
            "Request duration in milliseconds.",
            &diagnostics.runtime.requests,
        );
        append_histogram(
            &mut output,
            "paseo_daemon_stream_first_byte_duration_milliseconds",
            "Streaming first-byte latency in milliseconds.",
            &diagnostics.runtime.stream_first_byte,
        );
        output
    }

    fn health_snapshot(&self) -> HealthSnapshot {
        HealthSnapshot {
            schema_version: 1,
            phase: Phase::from_byte(self.phase.load(Ordering::Acquire)),
            uptime_ms: self.started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            active_sessions: self.sessions.load(Ordering::Relaxed),
            active_connections: self.connections.load(Ordering::Relaxed),
            recovered_sessions: self.recovered.load(Ordering::Relaxed),
            gc_removed: self.gc_removed.load(Ordering::Relaxed),
            log_dropped: self.log_dropped.load(Ordering::Relaxed),
        }
    }
}

fn append_histogram(output: &mut String, name: &str, help: &str, histogram: &HistogramSnapshot) {
    output.push_str(&format!("# HELP {name} {help}\n# TYPE {name} histogram\n"));
    let mut cumulative = 0u64;
    for (index, count) in histogram.buckets.iter().enumerate() {
        cumulative = cumulative.saturating_add(*count);
        let bound = HISTOGRAM_BUCKETS_MS
            .get(index)
            .map_or_else(|| "+Inf".to_owned(), u64::to_string);
        output.push_str(&format!("{name}_bucket{{le=\"{bound}\"}} {cumulative}\n"));
    }
    output.push_str(&format!(
        "{name}_count {}\n{name}_sum {}\n",
        histogram.count, histogram.sum_ms
    ));
}

fn process_snapshot() -> ProcessSnapshot {
    #[cfg(target_os = "linux")]
    {
        use std::fs;
        let rss_bytes = fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    let value = line
                        .strip_prefix("VmRSS:")?
                        .split_whitespace()
                        .next()?
                        .parse::<u64>()
                        .ok()?;
                    Some(value.saturating_mul(1024))
                })
            });
        let open_file_descriptors = fs::read_dir("/proc/self/fd")
            .ok()
            .and_then(|entries| entries.count().try_into().ok());
        ProcessSnapshot {
            rss_bytes,
            open_file_descriptors,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        ProcessSnapshot {
            rss_bytes: None,
            open_file_descriptors: None,
        }
    }
}

fn saturating_add(counter: &AtomicU64, count: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(count))
    });
}

#[derive(Clone, Copy)]
enum ActivityKind {
    QueuedRequest,
    Session,
    Connection,
    ProviderProcess,
}

/// Ownership ensures every increment has exactly one decrement, even on cancellation.
pub struct ActivityGuard {
    metrics: Arc<RuntimeMetrics>,
    kind: ActivityKind,
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.metrics
            .activity_counter(self.kind)
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_are_bounded_and_prometheus_is_cumulative() {
        let metrics = RuntimeMetrics::default();
        metrics.observe_request(Duration::from_millis(1));
        metrics.observe_request(Duration::from_millis(6));
        metrics.observe_request(Duration::from_secs(2));
        let snapshot = metrics.diagnostics_response().1;
        assert_eq!(snapshot.runtime.requests.count, 3);
        assert_eq!(snapshot.runtime.requests.sum_ms, 2007);
        assert_eq!(
            snapshot.runtime.requests.buckets,
            [1, 0, 1, 0, 0, 0, 0, 0, 1]
        );
        let text = metrics.prometheus_text();
        assert!(text.contains("paseo_daemon_request_duration_milliseconds_bucket{le=\"5\"} 1"));
        assert!(text.contains("paseo_daemon_request_duration_milliseconds_bucket{le=\"+Inf\"} 3"));
    }

    #[test]
    fn contended_histogram_count_matches_the_captured_bucket_total() {
        let metrics = Arc::new(RuntimeMetrics::default());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let metrics = metrics.clone();
                scope.spawn(move || {
                    for _ in 0..1_000 {
                        metrics.observe_request(Duration::from_millis(6));
                    }
                });
            }
        });
        let histogram = metrics.diagnostics_response().1.runtime.requests;
        assert_eq!(histogram.count, histogram.buckets.iter().sum::<u64>());
        assert_eq!(histogram.count, 8_000);
        assert!(
            metrics
                .prometheus_text()
                .contains("paseo_daemon_request_duration_milliseconds_bucket{le=\"+Inf\"} 8000")
        );
    }

    #[test]
    fn contended_counters_do_not_drop_updates() {
        let metrics = Arc::new(RuntimeMetrics::default());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let metrics = metrics.clone();
                scope.spawn(move || {
                    for _ in 0..1_000 {
                        metrics.add_storage_operations(1);
                    }
                });
            }
        });
        assert_eq!(
            metrics.diagnostics_response().1.runtime.storage_operations,
            8_000
        );
    }

    #[test]
    fn provider_activity_guard_and_optional_process_snapshot_are_reported() {
        let metrics = Arc::new(RuntimeMetrics::default());
        metrics.set_queue_depth(7);
        metrics.add_storage_operations(3);
        {
            let _provider = metrics.provider_process();
            let snapshot = metrics.diagnostics_response().1;
            assert_eq!(snapshot.runtime.active_provider_processes, 1);
            assert_eq!(snapshot.runtime.queue_depth, 7);
            assert_eq!(snapshot.runtime.storage_operations, 3);
        }
        assert_eq!(
            metrics
                .diagnostics_response()
                .1
                .runtime
                .active_provider_processes,
            0
        );
    }
}

#[cfg(test)]
mod existing_tests {
    use super::*;

    #[test]
    fn existing_health_snapshot_shape_and_phase_semantics_are_preserved() {
        let metrics = RuntimeMetrics::default();
        assert_eq!(metrics.health_response().0, 503);
        assert!(metrics.advance(Phase::Recovering));
        assert!(metrics.advance(Phase::Ready));
        assert_eq!(metrics.health_response().0, 200);
        assert_eq!(
            serde_json::to_value(metrics.health_response().1)
                .unwrap()
                .as_object()
                .unwrap()
                .len(),
            8
        );
    }
}
