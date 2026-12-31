//! Bounded in-memory replay and fanout. These are internal, not wire timeline types.

use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use uuid::Uuid;

pub const MAX_SAFE_SEQUENCE: u64 = (1 << 53) - 1;

#[derive(Clone, Copy, Debug)]
pub struct TimelineLimits {
    pub history_entries: NonZeroUsize,
    pub history_bytes: NonZeroUsize,
    pub event_bytes: NonZeroUsize,
    pub broadcast_entries: NonZeroUsize,
}

impl Default for TimelineLimits {
    fn default() -> Self {
        Self {
            history_entries: NonZeroUsize::new(512).unwrap(),
            history_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
            event_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            broadcast_entries: NonZeroUsize::new(128).unwrap(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineCursor {
    pub epoch: String,
    pub seq: u64,
}

#[derive(Debug)]
pub struct TimelineEntry {
    pub seq: u64,
    pub payload: Value,
    encoded_bytes: usize,
}

#[derive(Debug)]
pub struct TimelinePage {
    pub entries: Vec<Arc<TimelineEntry>>,
    /// High water mark, including when no entries were returned.
    pub cursor: TimelineCursor,
    pub gap: bool,
    pub reset: bool,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TimelineError {
    #[error("event exceeds the configured byte limit")]
    EventTooLarge,
    #[error("timeline sequence space exhausted")]
    SequenceExhausted,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SubscriptionError {
    #[error("subscriber lagged by {skipped} events; reconnect and replay required")]
    Lagged { skipped: u64 },
    #[error("subscription closed")]
    Closed,
}

pub struct TimelineSubscription {
    pub snapshot: TimelinePage,
    receiver: Option<broadcast::Receiver<Arc<TimelineEntry>>>,
}

impl TimelineSubscription {
    /// Lag permanently closes this subscription. Missing rows must never be silent.
    pub async fn recv(&mut self) -> Result<Arc<TimelineEntry>, SubscriptionError> {
        let receiver = self.receiver.as_mut().ok_or(SubscriptionError::Closed)?;
        match receiver.recv().await {
            Ok(entry) => Ok(entry),
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                self.receiver = None;
                Err(SubscriptionError::Lagged { skipped })
            }
            Err(broadcast::error::RecvError::Closed) => {
                self.receiver = None;
                Err(SubscriptionError::Closed)
            }
        }
    }
}

pub(crate) struct Timeline {
    epoch: String,
    head: u64,
    retained_bytes: usize,
    history: VecDeque<Arc<TimelineEntry>>,
    sender: Option<broadcast::Sender<Arc<TimelineEntry>>>,
    limits: TimelineLimits,
}

impl Timeline {
    pub(crate) fn new(limits: TimelineLimits) -> Self {
        Self {
            epoch: Uuid::new_v4().to_string(),
            head: 0,
            retained_bytes: 0,
            history: VecDeque::new(),
            sender: None,
            limits,
        }
    }

    pub(crate) fn append(
        &mut self,
        payload: Value,
        encoded_bytes: usize,
    ) -> Result<Arc<TimelineEntry>, TimelineError> {
        if encoded_bytes > self.limits.event_bytes.get()
            || encoded_bytes > self.limits.history_bytes.get()
        {
            return Err(TimelineError::EventTooLarge);
        }
        if self.head >= MAX_SAFE_SEQUENCE {
            return Err(TimelineError::SequenceExhausted);
        }
        while self.history.len() >= self.limits.history_entries.get()
            || encoded_bytes > self.limits.history_bytes.get() - self.retained_bytes
        {
            let old = self.history.pop_front().expect("nonempty retention window");
            self.retained_bytes -= old.encoded_bytes;
        }
        self.head += 1;
        let entry = Arc::new(TimelineEntry {
            seq: self.head,
            payload,
            encoded_bytes,
        });
        self.retained_bytes += encoded_bytes;
        self.history.push_back(entry.clone());
        // broadcast never waits for any consumer; no receivers is not an error.
        if let Some(sender) = &self.sender {
            let _ = sender.send(entry.clone());
        }
        Ok(entry)
    }

    pub(crate) fn page(&self, after: Option<&TimelineCursor>) -> TimelinePage {
        let reset = after.is_some_and(|c| c.epoch != self.epoch || c.seq > self.head);
        let oldest = self.history.front().map_or(1, |e| e.seq);
        let gap = !reset && after.is_some_and(|c| c.seq < oldest.saturating_sub(1));
        let entries = self
            .history
            .iter()
            .filter(|entry| reset || after.is_none_or(|c| entry.seq > c.seq))
            .cloned()
            .collect();
        TimelinePage {
            entries,
            cursor: TimelineCursor {
                epoch: self.epoch.clone(),
                seq: self.head,
            },
            gap,
            reset,
        }
    }

    pub(crate) fn subscribe(&mut self, after: Option<&TimelineCursor>) -> TimelineSubscription {
        // Caller holds the same per-agent mutex as append().
        // Durable agents may never use this in-memory subscription path.
        // Replay already covers every append before the first receiver.
        let receiver = self
            .sender
            .get_or_insert_with(|| broadcast::channel(self.limits.broadcast_entries.get()).0)
            .subscribe();
        TimelineSubscription {
            snapshot: self.page(after),
            receiver: Some(receiver),
        }
    }
}

/// Count encoded JSON bytes without allocating another copy of the event.
/// An oversized value fails as soon as the limit is crossed.
pub(crate) fn encoded_size(value: &Value, limit: usize) -> Result<usize, TimelineError> {
    struct Counter {
        size: usize,
        limit: usize,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit - self.size {
                return Err(std::io::Error::other("event too large"));
            }
            self.size += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter { size: 0, limit };
    serde_json::to_writer(&mut counter, value).map_err(|_| TimelineError::EventTooLarge)?;
    Ok(counter.size)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn first_subscription_replays_history_then_shares_live_updates() {
        let mut timeline = Timeline::new(TimelineLimits::default());
        timeline.append(Value::Null, 4).unwrap();
        assert!(timeline.sender.is_none());
        let mut a = timeline.subscribe(None);
        assert_eq!(a.snapshot.cursor.seq, 1);
        assert_eq!(a.snapshot.entries[0].seq, 1);
        let mut b = timeline.subscribe(Some(&a.snapshot.cursor));
        assert!(b.snapshot.entries.is_empty());
        timeline.append(Value::Null, 4).unwrap();
        assert_eq!(a.recv().await.unwrap().seq, 2);
        assert_eq!(b.recv().await.unwrap().seq, 2);
        let cursor = a.snapshot.cursor.clone();
        drop((a, b));
        timeline.append(Value::Null, 4).unwrap();
        let mut c = timeline.subscribe(Some(&cursor));
        assert_eq!(
            c.snapshot.entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
            [2, 3]
        );
        drop(timeline);
        assert_eq!(c.recv().await.unwrap_err(), SubscriptionError::Closed);
    }

    #[test]
    fn sequence_does_not_wrap_or_exceed_javascript_precision() {
        let mut timeline = Timeline::new(TimelineLimits::default());
        timeline.head = MAX_SAFE_SEQUENCE - 1;
        assert_eq!(
            timeline.append(Value::Null, 4).unwrap().seq,
            MAX_SAFE_SEQUENCE
        );
        assert_eq!(
            timeline.append(Value::Null, 4).unwrap_err(),
            TimelineError::SequenceExhausted
        );
        assert_eq!(timeline.page(None).cursor.seq, MAX_SAFE_SEQUENCE);
    }
}
