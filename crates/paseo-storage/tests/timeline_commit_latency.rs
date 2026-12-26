//! Storage-only companion to rp-12d (91a8ab61, r17-warmup-diagnostic/plan.json).
//! Run from this worktree using the queued cargo on PATH.
//! CARGO_INCREMENTAL=1 CARGO_TARGET_DIR=$HOME/ws/project/rust-paseo/target/shared-dev \
//!   cargo test --locked --offline -p paseo-storage --test timeline_commit_latency -- --ignored --nocapture
//! Omit --ignored for the short sample. Both use one user row, then 24 Hz per
//! agent. The event is a local notification after the storage API returns.
//! Append latency includes lock waits, blocking work and task resumption.
//! The public API has no timing boundaries for fsync or index maintenance.
//! No provider, daemon fanout, socket, slow client, reconnect or RPC is measured.

use std::time::Duration;

use paseo_storage::{TimelineEntry, TimelineRow, TimelineStore};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, MissedTickBehavior, interval_at, sleep_until},
};

#[derive(Clone, Copy)]
struct Window {
    events: usize,
    burst: Duration,
    cutoff: Duration,
}

fn entry(agent: usize, event: usize) -> TimelineEntry {
    let item = if event == 0 {
        json!({"type": "user_message", "text": format!("bench-stream:{agent}")})
    } else {
        let text = json!({"agent": agent, "seq": event, "payload": "x".repeat(1024)});
        json!({"type": "assistant_message", "messageId": format!("bench-{agent}-{event}"),
               "text": text.to_string()})
    };
    TimelineEntry {
        timestamp: "2026-12-25T00:00:00.000Z".into(),
        item,
        extra: Default::default(),
    }
}

struct Commit {
    due: Instant,
    sent: Instant,
    started: Instant,
    ack: Instant,
    row: TimelineRow,
}

struct Sample {
    commit: Commit,
    received: Instant,
    read_started: Instant,
    read_done: Instant,
}

async fn stream(store: TimelineStore, agent: usize, epoch: Instant, window: Window) -> Vec<Sample> {
    let id = format!("agent-{agent}");
    let writer = store.writer(&id).unwrap();
    let total = window.events + 1;
    // A complete window fits even if storage stalls. Never move subsequent
    // source deadlines forward in response to a slow acknowledgement.
    let (source, mut input) = mpsc::channel(total);
    let (publish, mut events) = mpsc::channel(total);
    let producer = tokio::spawn(async move {
        for n in 0..total {
            let due = if n == 0 {
                epoch
            } else {
                epoch + window.burst + Duration::from_secs_f64((n - 1) as f64 / 24.0)
            };
            sleep_until(due).await;
            let batch = vec![entry(agent, n)];
            source.try_send((due, Instant::now(), batch)).unwrap();
        }
    });
    let commits = tokio::spawn(async move {
        // The daemon keeps one active writer per agent. Ordinary appends to
        // these fresh timelines leave the control generation at zero.
        for head in 0..total as u64 {
            let (due, sent, batch) = input.recv().await.unwrap();
            let started = Instant::now();
            let (mut rows, snapshot) = writer
                .append_batch_if_version(batch, head, 0)
                .await
                .unwrap();
            let ack = Instant::now();
            assert_eq!(snapshot.head, head + 1);
            assert_eq!(rows.len(), 1);
            let row = rows.pop().unwrap();
            assert_eq!(row.seq, snapshot.head);
            publish
                .try_send(Commit {
                    due,
                    sent,
                    started,
                    ack,
                    row,
                })
                .unwrap();
        }
    });

    // Keep the event receiver free while indexed reads take place. Reads can
    // contend with later appends, so record their dispatch and API times apart.
    let mut reads = Vec::with_capacity(total);
    while let Some(commit) = events.recv().await {
        let received = Instant::now();
        let n = reads.len();
        assert_eq!(commit.row.seq, n as u64 + 1);
        let reader = store.clone();
        let id = id.clone();
        reads.push(tokio::spawn(async move {
            let read_started = Instant::now();
            let rows = reader.read_range(&id, commit.row.seq, 1).await.unwrap();
            let read_done = Instant::now();
            assert_eq!(rows.as_slice(), std::slice::from_ref(&commit.row));
            assert_eq!(commit.row.entry, entry(agent, n));
            Sample {
                commit,
                received,
                read_started,
                read_done,
            }
        }));
    }
    producer.await.unwrap();
    commits.await.unwrap();
    assert_eq!(reads.len(), total);
    let mut samples = Vec::with_capacity(total);
    for read in reads {
        samples.push(read.await.unwrap());
    }
    samples
}

async fn heartbeat(epoch: Instant, mut stop: oneshot::Receiver<()>) -> Vec<Duration> {
    // Match the 8 Hz probe phase (+62.5 ms). Skip missed ticks rather than
    // populating the distribution with a burst of catch-up observations.
    let period = Duration::from_millis(125);
    let mut timer = interval_at(epoch + period / 2, period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut delays = Vec::new();
    loop {
        tokio::select! {
            biased;
            due = timer.tick() => delays.push(Instant::now() - due),
            _ = &mut stop => return delays,
        }
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_micros() as f64 / 1000.0
}

fn quantiles(values: impl Iterator<Item = Duration>) -> Value {
    let mut values: Vec<_> = values.collect();
    assert!(!values.is_empty());
    values.sort_unstable();
    let n = values.len();
    // Nearest rank, in milliseconds with microsecond resolution.
    let rank = |p: usize| ms(values[(p * n).div_ceil(100) - 1]);
    json!({"count": n, "p50": rank(50), "p95": rank(95), "p99": rank(99), "max": rank(100)})
}

#[test]
fn nearest_rank_includes_the_tail_of_a_small_sample() {
    let values = (1..=24).rev().map(Duration::from_millis);
    assert_eq!(
        quantiles(values),
        json!({
            "count": 24, "p50": 12.0, "p95": 23.0, "p99": 24.0, "max": 24.0
        })
    );
}

async fn measure(writers: usize, window: Window) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("timelines");
    let store = TimelineStore::new(&path);
    let epoch = Instant::now();
    let cutoff = epoch + window.cutoff;
    let (stop, stopped) = oneshot::channel();
    let pulse = tokio::spawn(heartbeat(epoch, stopped));
    let mut streams = Vec::new();
    for agent in 0..writers {
        streams.push(tokio::spawn(stream(store.clone(), agent, epoch, window)));
    }
    let mut runs = Vec::new();
    for task in streams {
        runs.push(task.await.unwrap());
    }
    // The cutoff is observational. Always drain and check every late row.
    sleep_until(cutoff).await;
    stop.send(()).unwrap();
    let delays = pulse.await.unwrap();
    drop(store);

    let reopened = TimelineStore::new(path);
    for (agent, run) in runs.iter().enumerate() {
        let page = reopened
            .tail(&format!("agent-{agent}"), run.len() + 1)
            .await
            .unwrap();
        assert_eq!(page.rows.len(), run.len());
        for (row, sample) in page.rows.iter().zip(run) {
            assert_eq!(row, &sample.commit.row);
        }
    }

    // User rows count towards the cutoff but not business event distributions.
    let all = runs.iter().flatten();
    let business = runs.iter().flat_map(|run| &run[1..]);
    let stage = |f: fn(&Sample) -> Duration| quantiles(business.clone().map(f));
    // Keep the actual timestamps around the largest gap. Percentiles from
    // different stages can belong to different rows and cannot be added.
    let gaps = runs.iter().enumerate().flat_map(|(agent, run)| {
        run[1..].windows(2).map(move |pair| {
            let previous = pair[0].received;
            (pair[1].received - previous, agent, previous, &pair[1])
        })
    });
    let (_, agent, previous, next) = gaps.clone().max_by_key(|g| g.0).unwrap();
    let report = json!({
        "writers": writers, "events_per_writer": window.events, "rows_verified": all.clone().count(),
        "burst_ms": window.burst.as_millis(), "cutoff_ms": window.cutoff.as_millis(),
        "acked_by_cutoff": all.clone().filter(|s| s.commit.ack <= cutoff).count(),
        "local_events_by_cutoff": all.filter(|s| s.received <= cutoff).count(),
        "fsync_ms": "unknown", "index_update_ms": "unknown",
        "largest_local_gap": {
            "agent": agent, "seq": next.commit.row.seq,
            "previous_event_ms": ms(previous - epoch), "scheduled_ms": ms(next.commit.due - epoch),
            "send_ms": ms(next.commit.sent - epoch), "append_ms": ms(next.commit.started - epoch),
            "ack_ms": ms(next.commit.ack - epoch), "event_ms": ms(next.received - epoch),
        },
        "ms": {
            "scheduled_to_send": stage(|s| s.commit.sent - s.commit.due),
            "send_to_append": stage(|s| s.commit.started - s.commit.sent),
            "append_to_ack": stage(|s| s.commit.ack - s.commit.started),
            "ack_to_local_event": stage(|s| s.received - s.commit.ack),
            "local_event_to_read_start": stage(|s| s.read_started - s.received),
            "read_range": stage(|s| s.read_done - s.read_started),
            "send_to_local_event": stage(|s| s.received - s.commit.sent),
            "ack_to_read_done": stage(|s| s.read_done - s.commit.ack),
            "local_event_gap": quantiles(gaps.map(|g| g.0)),
            "heartbeat_lag": quantiles(delays.into_iter()),
        },
    });
    println!("timeline_commit_latency {report}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeline_commit_latency() {
    let short = Window {
        events: 24,
        burst: Duration::from_millis(125),
        cutoff: Duration::from_millis(1250),
    };
    for writers in [1, 4] {
        measure(writers, short).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit rp-12d storage replay, one window per writer count"]
async fn r17_warmup_diagnostic() {
    let r17 = Window {
        events: 144,
        burst: Duration::from_millis(1500),
        cutoff: Duration::from_millis(7800),
    };
    for writers in [1, 4] {
        measure(writers, r17).await;
    }
}
