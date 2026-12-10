//! Atomic, eventually consistent health snapshots, without a global mutex.

use serde::{Deserialize, Serialize};
use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicU64, Ordering},
};
use std::time::Instant;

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

pub struct RuntimeMetrics {
    started: Instant,
    phase: AtomicU8,
    sessions: AtomicU64,
    connections: AtomicU64,
    recovered: AtomicU64,
    gc_removed: AtomicU64,
    log_dropped: AtomicU64,
}

impl Default for RuntimeMetrics {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            phase: AtomicU8::new(Phase::Starting as u8),
            sessions: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            recovered: AtomicU64::new(0),
            gc_removed: AtomicU64::new(0),
            log_dropped: AtomicU64::new(0),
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
        self.activity(true)
    }
    pub fn connection(self: &Arc<Self>) -> ActivityGuard {
        self.activity(false)
    }

    fn activity(self: &Arc<Self>, session: bool) -> ActivityGuard {
        let counter = if session {
            &self.sessions
        } else {
            &self.connections
        };
        counter.fetch_add(1, Ordering::Relaxed);
        ActivityGuard {
            metrics: self.clone(),
            session,
        }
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

    /// The HTTP adapter must enforce the same authentication as the daemon API.
    pub fn health_response(&self) -> (u16, HealthSnapshot) {
        let snapshot = HealthSnapshot {
            schema_version: 1,
            phase: Phase::from_byte(self.phase.load(Ordering::Acquire)),
            uptime_ms: self.started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            active_sessions: self.sessions.load(Ordering::Relaxed),
            active_connections: self.connections.load(Ordering::Relaxed),
            recovered_sessions: self.recovered.load(Ordering::Relaxed),
            gc_removed: self.gc_removed.load(Ordering::Relaxed),
            log_dropped: self.log_dropped.load(Ordering::Relaxed),
        };
        let status = if snapshot.phase == Phase::Ready {
            200
        } else {
            503
        };
        (status, snapshot)
    }
}

fn saturating_add(counter: &AtomicU64, count: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(count))
    });
}

/// Ownership ensures every increment has exactly one decrement, even on cancellation.
pub struct ActivityGuard {
    metrics: Arc<RuntimeMetrics>,
    session: bool,
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        let counter = if self.session {
            &self.metrics.sessions
        } else {
            &self.metrics.connections
        };
        counter.fetch_sub(1, Ordering::Relaxed);
    }
}
