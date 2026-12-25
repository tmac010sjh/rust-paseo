//! Per-writer working sets and grouped storage calls. Keep the v1 health and
//! diagnostics schemas stable; these counts have their own authenticated route.
use super::{RuntimeMetrics, saturating_add};
use serde::Serialize;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

#[derive(Default)]
pub(super) struct TimelineMetrics {
    timeline_agents: AtomicU64,
    timeline_retained_bytes: AtomicU64,
    projection_encoded_bytes: AtomicU64,
    projection_rows: AtomicU64,
    projection_folded_rows: AtomicU64,
    timeline_broadcast_pending_events: AtomicU64,
    timeline_durable_append_inflight: AtomicU64,
    timeline_durable_append_committed: AtomicU64,
    timeline_durable_append_failures: AtomicU64,
    timeline_durable_append_wait_ms_total: AtomicU64,
    timeline_durable_append_wait_ms_max: AtomicU64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TimelineSnapshot {
    pub timeline_agents: u64,
    pub timeline_retained_bytes: u64,
    pub projection_encoded_bytes: u64,
    pub projection_rows: u64,
    pub projection_folded_rows: u64,
    /// Distinct timeline broadcast slots still held by any receiver, summed across agents at their last writer updates.
    pub timeline_broadcast_pending_events: u64,
    /// Number of timeline storage batches currently awaiting their storage call.
    pub timeline_durable_append_inflight: u64,
    /// Successful timeline storage batches since process start.
    pub timeline_durable_append_committed: u64,
    /// Failed timeline storage batches since process start.
    pub timeline_durable_append_failures: u64,
    /// Sum of time spent in timeline storage append calls, in milliseconds.
    pub timeline_durable_append_wait_ms_total: u64,
    /// Maximum single timeline storage append call, in milliseconds.
    pub timeline_durable_append_wait_ms_max: u64,
}

impl RuntimeMetrics {
    pub(crate) fn timeline_gauge(self: &Arc<Self>) -> Arc<TimelineGauge> {
        TimelineGauge::new(self.clone())
    }

    pub(crate) fn timeline_snapshot(&self) -> TimelineSnapshot {
        let totals = &self.timeline;
        TimelineSnapshot {
            timeline_agents: totals.timeline_agents.load(Ordering::Relaxed),
            timeline_retained_bytes: totals.timeline_retained_bytes.load(Ordering::Relaxed),
            projection_encoded_bytes: totals.projection_encoded_bytes.load(Ordering::Relaxed),
            projection_rows: totals.projection_rows.load(Ordering::Relaxed),
            projection_folded_rows: totals.projection_folded_rows.load(Ordering::Relaxed),
            timeline_broadcast_pending_events: totals
                .timeline_broadcast_pending_events
                .load(Ordering::Relaxed),
            timeline_durable_append_inflight: totals
                .timeline_durable_append_inflight
                .load(Ordering::Relaxed),
            timeline_durable_append_committed: totals
                .timeline_durable_append_committed
                .load(Ordering::Relaxed),
            timeline_durable_append_failures: totals
                .timeline_durable_append_failures
                .load(Ordering::Relaxed),
            timeline_durable_append_wait_ms_total: totals
                .timeline_durable_append_wait_ms_total
                .load(Ordering::Relaxed),
            timeline_durable_append_wait_ms_max: totals
                .timeline_durable_append_wait_ms_max
                .load(Ordering::Relaxed),
        }
    }
}

pub(crate) struct TimelineGauge {
    metrics: Arc<RuntimeMetrics>,
    history_bytes: AtomicU64,
    projection_bytes: AtomicU64,
    projection_rows: AtomicU64,
    projection_folded_rows: AtomicU64,
    broadcast_pending_events: AtomicU64,
}

impl TimelineGauge {
    fn new(metrics: Arc<RuntimeMetrics>) -> Arc<Self> {
        metrics
            .timeline
            .timeline_agents
            .fetch_add(1, Ordering::Relaxed);
        Arc::new(Self {
            metrics,
            history_bytes: AtomicU64::new(0),
            projection_bytes: AtomicU64::new(0),
            projection_rows: AtomicU64::new(0),
            projection_folded_rows: AtomicU64::new(0),
            broadcast_pending_events: AtomicU64::new(0),
        })
    }

    pub(crate) fn durable_append(&self) -> DurableAppendGuard {
        self.metrics
            .timeline
            .timeline_durable_append_inflight
            .fetch_add(1, Ordering::Relaxed);
        DurableAppendGuard {
            metrics: self.metrics.clone(),
            started: Instant::now(),
            committed: false,
        }
    }

    pub(crate) fn update(
        &self,
        history_bytes: usize,
        projection_bytes: usize,
        projection_rows: usize,
        projection_folded_rows: u64,
        // Tokio sender.len() counts distinct slots held by at least one receiver.
        broadcast_pending_events: usize,
    ) {
        replace_gauge(
            &self.metrics.timeline.timeline_retained_bytes,
            &self.history_bytes,
            history_bytes,
        );
        replace_gauge(
            &self.metrics.timeline.projection_encoded_bytes,
            &self.projection_bytes,
            projection_bytes,
        );
        replace_gauge(
            &self.metrics.timeline.projection_rows,
            &self.projection_rows,
            projection_rows,
        );
        replace_gauge_u64(
            &self.metrics.timeline.projection_folded_rows,
            &self.projection_folded_rows,
            projection_folded_rows,
        );
        replace_gauge(
            &self.metrics.timeline.timeline_broadcast_pending_events,
            &self.broadcast_pending_events,
            broadcast_pending_events,
        );
    }
}

pub(crate) struct DurableAppendGuard {
    metrics: Arc<RuntimeMetrics>,
    started: Instant,
    committed: bool,
}

impl DurableAppendGuard {
    pub(crate) fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for DurableAppendGuard {
    fn drop(&mut self) {
        self.metrics
            .timeline
            .timeline_durable_append_inflight
            .fetch_sub(1, Ordering::Relaxed);
        let millis = self.started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        saturating_add(
            &self.metrics.timeline.timeline_durable_append_wait_ms_total,
            millis,
        );
        self.metrics
            .timeline
            .timeline_durable_append_wait_ms_max
            .fetch_max(millis, Ordering::Relaxed);
        let counter = if self.committed {
            &self.metrics.timeline.timeline_durable_append_committed
        } else {
            &self.metrics.timeline.timeline_durable_append_failures
        };
        saturating_add(counter, 1);
    }
}

impl Drop for TimelineGauge {
    fn drop(&mut self) {
        replace_gauge(
            &self.metrics.timeline.timeline_retained_bytes,
            &self.history_bytes,
            0,
        );
        replace_gauge(
            &self.metrics.timeline.projection_encoded_bytes,
            &self.projection_bytes,
            0,
        );
        replace_gauge(
            &self.metrics.timeline.projection_rows,
            &self.projection_rows,
            0,
        );
        replace_gauge_u64(
            &self.metrics.timeline.projection_folded_rows,
            &self.projection_folded_rows,
            0,
        );
        replace_gauge(
            &self.metrics.timeline.timeline_broadcast_pending_events,
            &self.broadcast_pending_events,
            0,
        );
        self.metrics
            .timeline
            .timeline_agents
            .fetch_sub(1, Ordering::Relaxed);
    }
}

fn replace_gauge_u64(total: &AtomicU64, own: &AtomicU64, value: u64) {
    let previous = own.swap(value, Ordering::Relaxed);
    if value >= previous {
        total.fetch_add(value - previous, Ordering::Relaxed);
    } else {
        total.fetch_sub(previous - value, Ordering::Relaxed);
    }
}

fn replace_gauge(total: &AtomicU64, own: &AtomicU64, value: usize) {
    replace_gauge_u64(total, own, value as u64);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeline_gauges_sum_writers_and_balance_when_a_writer_is_dropped() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let first = metrics.timeline_gauge();
        let second = metrics.timeline_gauge();
        first.update(100, 300, 7, 3, 4);
        second.update(200, 500, 11, 0, 9);

        let snapshot = metrics.timeline_snapshot();
        assert_eq!(snapshot.timeline_agents, 2);
        assert_eq!(snapshot.timeline_retained_bytes, 300);
        assert_eq!(snapshot.projection_encoded_bytes, 800);
        assert_eq!(snapshot.projection_rows, 18);
        assert_eq!(snapshot.projection_folded_rows, 3);
        assert_eq!(snapshot.timeline_broadcast_pending_events, 13);

        drop(first);
        let snapshot = metrics.timeline_snapshot();
        assert_eq!(snapshot.timeline_agents, 1);
        assert_eq!(snapshot.timeline_retained_bytes, 200);
        assert_eq!(snapshot.projection_encoded_bytes, 500);
        assert_eq!(snapshot.projection_rows, 11);
        assert_eq!(snapshot.projection_folded_rows, 0);
        assert_eq!(snapshot.timeline_broadcast_pending_events, 9);
    }

    #[test]
    fn durable_append_guard_balances_inflight_and_records_outcomes() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let gauge = metrics.timeline_gauge();
        let mut committed = gauge.durable_append();
        assert_eq!(
            metrics.timeline_snapshot().timeline_durable_append_inflight,
            1
        );
        committed.commit();
        drop(committed);
        drop(gauge);
        let snapshot = metrics.timeline_snapshot();
        assert_eq!(snapshot.timeline_durable_append_inflight, 0);
        assert_eq!(snapshot.timeline_durable_append_committed, 1);
        assert_eq!(snapshot.timeline_durable_append_failures, 0);
        assert_eq!(
            snapshot.timeline_durable_append_wait_ms_total,
            snapshot.timeline_durable_append_wait_ms_max
        );

        let gauge = metrics.timeline_gauge();
        let pending = gauge.durable_append();
        assert_eq!(
            metrics.timeline_snapshot().timeline_durable_append_inflight,
            1
        );
        drop(pending);
        drop(gauge);
        let snapshot = metrics.timeline_snapshot();
        assert_eq!(snapshot.timeline_durable_append_inflight, 0);
        assert_eq!(snapshot.timeline_durable_append_committed, 1);
        assert_eq!(snapshot.timeline_durable_append_failures, 1);
    }

    #[test]
    fn timeline_snapshot_uses_camel_case_and_exposes_logical_encoded_bytes_by_name() {
        let metrics = Arc::new(RuntimeMetrics::default());
        let gauge = metrics.timeline_gauge();
        gauge.update(4096, 8192, 32, 5, 7);
        let value = serde_json::to_value(metrics.timeline_snapshot()).unwrap();
        assert_eq!(value["timelineRetainedBytes"], 4096);
        assert_eq!(value["projectionEncodedBytes"], 8192);
        assert_eq!(value["projectionRows"], 32);
        assert_eq!(value["projectionFoldedRows"], 5);
        assert_eq!(value["timelineBroadcastPendingEvents"], 7);
        assert_eq!(value["timelineDurableAppendInflight"], 0);
        assert_eq!(value["timelineDurableAppendCommitted"], 0);
        assert_eq!(value["timelineDurableAppendFailures"], 0);
        assert_eq!(value["timelineDurableAppendWaitMsTotal"], 0);
        assert_eq!(value["timelineDurableAppendWaitMsMax"], 0);
        assert!(value.get("cacheResidentBytes").is_none());
        assert!(value.get("subscriptionPendingBytes").is_none());
        assert!(value.get("allocatorResidentBytes").is_none());
    }
}
