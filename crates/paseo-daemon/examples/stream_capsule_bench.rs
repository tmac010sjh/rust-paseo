//! Fixed-input release benchmark for the actual old/new fanout and egress expressions.
//! Bounded FIFO batches model queued consumers; this is not a provider workload.
use paseo_daemon::stream_capsule::{StreamCapsule, SubscriptionId};
use serde_json::{Value, json};
use std::{collections::VecDeque, hint::black_box, sync::Arc, time::Instant};

// Independent copy of the baseline bounded counting writer.
fn encoded_size(value: &Value, limit: usize) -> Result<usize, serde_json::Error> {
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
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.size)
}

enum Queued {
    Old(Value),
    New(Arc<StreamCapsule>, Arc<SubscriptionId>),
}
fn percentile(mut values: Vec<u64>) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_unstable();
    values[(values.len() * 99).div_ceil(100) - 1] as f64 / 1000.0
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = &args[1];
    let readers: usize = args[2].parse().unwrap();
    let events: usize = args.get(3).map_or(3000, |s| s.parse().unwrap());
    assert!(["old", "capsule", "legacy", "mixed"].contains(&mode.as_str()));
    let items: Vec<_> = (0..64).map(|i| json!({"index":i,"subscriptionId":null,"nested":{"text":"中🦀 null \\\"subscriptionId\\\":null".repeat(6),"a":[null,1,true]}})).collect();
    let source = json!({"type":"agent_stream","payload":{"agentId":"00000000-0000-4000-8000-000000000123","timestamp":"2026-01-01T00:00:00.000Z","seq":42,"epoch":"benchmark","event":{"type":"timeline","provider":"pi","item":{"type":"plugin","id":"fixture","kind":"c2","version":1,"data":items}}}});
    let ids: Vec<_> = (0..readers).map(|i| format!("sub_{i:032}")).collect();
    let encoded: Vec<_> = ids
        .iter()
        .map(|id| Arc::new(SubscriptionId::new(id)))
        .collect();
    let mut queues: Vec<VecDeque<(Queued, Instant)>> =
        (0..readers).map(|_| VecDeque::new()).collect();
    let mut publish = Vec::with_capacity(events);
    let mut delivery = Vec::with_capacity(events * readers);
    let mut control = Vec::with_capacity(events / 32 + 1);
    let mut checksum = 0usize;
    let mut peak_pages = 0;
    let mut peak_capacity = 0;
    let mut common_encodes = 0;
    let mut held_pages: Vec<Arc<StreamCapsule>> = Vec::new();
    let start = Instant::now();
    for n in 0..events {
        let published = Instant::now();
        // The writer must still return its original Value to its caller.
        let wire = source.clone();
        if mode == "old" {
            let shared = Arc::new(wire.clone());
            for (reader, queue) in queues.iter_mut().enumerate() {
                let mut event = (*shared).clone();
                event["payload"]["subscriptionId"] = json!(ids[reader]);
                queue.push_back((Queued::Old(event), published));
            }
        } else if readers != 0 {
            let shared = Arc::new(StreamCapsule::from_wire(&wire));
            common_encodes += 1;
            for (reader, queue) in queues.iter_mut().enumerate() {
                if mode == "legacy" || (mode == "mixed" && reader == 0) {
                    let mut event = (*shared.legacy()).clone();
                    event["payload"]["subscriptionId"] = json!(ids[reader]);
                    queue.push_back((Queued::Old(event), published));
                } else {
                    queue.push_back((
                        Queued::New(shared.clone(), encoded[reader].clone()),
                        published,
                    ));
                }
            }
            held_pages.push(shared);
            peak_pages = peak_pages.max(held_pages.len());
            peak_capacity =
                peak_capacity.max(held_pages.iter().map(|page| page.capacity()).sum::<usize>());
        }
        black_box(wire);
        publish.push(published.elapsed().as_nanos() as u64);
        if (n + 1) % 32 == 0 || n + 1 == events {
            let tick = Instant::now();
            black_box(serde_json::to_vec(&json!({"type":"pong"})).unwrap());
            control.push(tick.elapsed().as_nanos() as u64);
            for queue in &mut queues {
                while let Some((item, sent)) = queue.pop_front() {
                    let text = match item {
                        Queued::Old(event) => {
                            let envelope = json!({"type":"session","message":event});
                            let size = encoded_size(&envelope, 128 * 1024).unwrap();
                            let mut bytes = Vec::with_capacity(size);
                            serde_json::to_writer(&mut bytes, &envelope).unwrap();
                            String::from_utf8(bytes).unwrap()
                        }
                        Queued::New(page, id) => page.render(&id, 128 * 1024).unwrap(),
                    };
                    checksum = checksum.wrapping_add(black_box(text.len()));
                    delivery.push(sent.elapsed().as_nanos() as u64);
                }
            }
            held_pages.clear();
        }
    }
    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let hwm_kib: u64 = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    // SAFETY: getrusage writes exactly one initialized rusage object.
    let cpu_ms = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut usage), 0);
        (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.0
            + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.0
    };
    println!(
        "{}",
        json!({"mode":mode,"readers":readers,"events":events,"wall_ms":wall_ms,
        "cpu_ms":cpu_ms,"vmhwm_kib":hwm_kib,"publish_p99_us":percentile(publish),
        "control_p99_us":percentile(control),"delivery_p99_us":percentile(delivery),
        "common_encodes":common_encodes,"peak_unique_pages":peak_pages,
        "peak_page_capacity_bytes":peak_capacity,"checksum":checksum,"writer_rejections":0,
        "scope":"bounded FIFO pipeline expressions; no disk, provider or network"})
    );
}
