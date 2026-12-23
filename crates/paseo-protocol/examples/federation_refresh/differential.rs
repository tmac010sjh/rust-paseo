//! Short exhaustive schedules plus seeded, longer interleavings. No wall clock or I/O.

#[path = "model.rs"]
mod model;

use super::*;
use Shape::*;
use Step::*;
use serde::{Deserialize, Serialize};

const START_MS: u64 = 10;
const SEED: u64 = 0x8fed_2026;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Shape {
    Full,
    Empty,
    Degraded,
    ShortLease,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Step {
    Start(char),
    Remove(char),
    Reply(usize, Shape), // 1-based issue order, even for evicted requests
    Timeout(usize),
    Tick(u8),
}

// Common input fixtures only. The oracle does not use the cache's tickets,
// clock, accepted replies, eviction decisions, or view construction.
fn payload(id: &str, now: u64, request: usize, shape: Shape) -> FederationNodeSnapshot {
    let mut data = sample(id, now, request as u64);
    match shape {
        Full => {}
        Empty => {
            data.agents.clear();
            data.timeline.clear();
        }
        Degraded => data.link_state = LinkState::Degraded,
        ShortLease => data.node.expires_at_ms = now + 3,
    }
    data
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    accepted: bool,                   // Did the last step close an open request?
    active: Vec<(String, u64, bool)>, // node, generation, still pending
    view: FederatedReadView,
}

fn incremental(log: &[Step]) -> Observation {
    let mut cache = Cache::default();
    cache.advance(START_MS);
    // Only the simulated sender keeps the old tickets for delayed delivery.
    let mut tickets: Vec<Ticket> = Vec::new();
    let mut accepted = false;
    for &step in log {
        accepted = false;
        match step {
            Start(id) => {
                let node = sample(&id.to_string(), cache.now_ms, 0).node;
                tickets.push(cache.begin(&node).unwrap());
            }
            Remove(id) => cache.remove(&id.to_string()),
            Reply(n, shape) => {
                let ticket = &tickets[n - 1];
                let data = payload(&ticket.node_id, cache.now_ms, n, shape);
                accepted = cache.reply(ticket, &data).unwrap();
            }
            Timeout(n) => accepted = cache.timeout(&tickets[n - 1]),
            Tick(delta) => cache.advance(delta.into()),
        }
    }
    assert!(cache.slots.len() <= MAX_NODES);
    let active = cache
        .slots
        .iter()
        .map(|(id, slot)| {
            assert!(slot.agents.len() <= MAX_AGENTS && slot.timeline.len() <= MAX_EVENTS);
            (id.clone(), slot.generation, slot.pending)
        })
        .collect();
    Observation {
        accepted,
        active,
        view: cache.view(),
    }
}

fn exhaustive(log: &mut Vec<Step>, issued: usize, schedules: &mut Vec<Vec<Step>>) {
    if log.len() == 5 {
        schedules.push(log.clone());
        return;
    }
    let deliveries = (1..=issued).flat_map(|n| [Reply(n, Full), Reply(n, Empty), Timeout(n)]);
    for action in [Start('a'), Start('b'), Remove('a'), Remove('b')]
        .into_iter()
        .chain(deliveries)
    {
        log.push(action);
        exhaustive(
            log,
            issued + usize::from(matches!(action, Start(_))),
            schedules,
        );
        log.pop();
    }
}

fn seeded(schedules: &mut Vec<Vec<Step>>) {
    let mut seed = SEED;
    let mut draw = |limit: usize| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as usize % limit
    };
    for _ in 0..64 {
        let mut log = vec![Start('a')];
        let mut issued = 1;
        while log.len() < 48 {
            let id = ['a', 'b', 'c', 'd'][draw(4)];
            let request = if draw(2) == 0 {
                issued
            } else {
                1 + draw(issued)
            };
            log.push(match draw(10) {
                0..=2 => {
                    issued += 1;
                    Start(id)
                }
                3 => Remove(id),
                4 => Tick([1, 3, 5, 6][draw(4)]),
                5 => Timeout(request),
                _ => Reply(request, [Full, Empty, Degraded, ShortLease][draw(4)]),
            });
        }
        schedules.push(log);
    }
}

const RECOVERY: &[Step] = &[
    Start('b'),
    Start('a'),
    Reply(2, Full),
    Reply(1, Full),
    Start('a'),
    Start('b'),
    Timeout(3),
    Timeout(4),
    Start('b'),
    Reply(5, Full),
    Reply(3, Empty),
    Start('a'),
    Reply(6, Full),
    Reply(4, Degraded),
];

fn check(prefix: &[Step]) {
    let result = std::panic::catch_unwind(|| {
        assert_eq!(
            incremental(prefix),
            model::recompute(prefix),
            "incremental vs full replay"
        );
    });
    if let Err(failure) = result {
        eprintln!(
            "shortest failing prefix: {} steps, seed={SEED:#x}\n\
            FED_REFRESH_TRACE='{}' RUST_PASEO_ISOLATE_HEAVY_WORKTREES=0 CARGO_INCREMENTAL=1 \
            /home/ubuntu/ws/project/rust-paseo/scripts/cargo-queued test --offline --locked \
            -p paseo-protocol --example federation_refresh -- --exact differential::replay_trace",
            prefix.len(),
            serde_json::to_string(prefix).unwrap()
        );
        std::panic::resume_unwind(failure);
    }
}

#[test]
fn shortest_prefix_first() {
    let mut schedules = vec![
        RECOVERY.to_vec(),
        // Lease age 2/3, observation age 5/6, then an empty but fresh source.
        vec![
            Start('a'),
            Start('b'),
            Reply(1, ShortLease),
            Reply(2, Full),
            Tick(2),
            Tick(1),
            Tick(2),
            Tick(1),
            Start('b'),
            Reply(3, Empty),
            Remove('a'),
        ],
        // New incarnation, conflicting duplicate and late delivery after success.
        vec![
            Start('a'),
            Reply(1, Full),
            Start('a'),
            Remove('a'),
            Start('a'),
            Reply(2, Full),
            Reply(3, Degraded),
            Reply(3, Full),
            Start('a'),
            Reply(4, Full),
            Timeout(2),
        ],
        // Evict a pending node, then re-admit it before the old packet arrives.
        vec![
            Start('b'),
            Start('a'),
            Start('c'),
            Reply(3, Full),
            Reply(2, Full),
            Start('d'),
            Start('b'),
            Reply(1, Full),
            Timeout(1),
            Reply(5, Full),
            Reply(4, Full),
        ],
        // Same ID, earlier request delayed across a newer success at a later time.
        vec![
            Start('a'),
            Start('a'),
            Reply(2, Full),
            Tick(1),
            Reply(1, Empty),
            Reply(2, Degraded),
            Timeout(1),
            Start('a'),
            Reply(3, Empty),
        ],
    ];
    exhaustive(&mut Vec::new(), 0, &mut schedules);
    seeded(&mut schedules);
    let mut prefixes: Vec<_> = schedules
        .iter()
        .flat_map(|log| (0..=log.len()).map(|len| (len, &log[..len])))
        .collect();
    prefixes.sort_unstable();
    prefixes.dedup();
    let mut short = [0; 6];
    for &(len, prefix) in &prefixes {
        check(prefix);
        if len < short.len() {
            short[len] += 1;
        }
    }
    eprintln!(
        "seed={SEED:#x}, schedules={}, unique prefixes={}, first layers={short:?}",
        schedules.len(),
        prefixes.len()
    );
    // Guard against silently dropping an action, long scenario or seed sweep.
    assert_eq!(short, [1, 4, 31, 202, 1_345, 12_289]);
    assert_eq!(schedules.len(), 12_295);
    assert_eq!(prefixes.len(), 16_655);
}

#[test]
fn replay_trace() {
    let trace = std::env::var("FED_REFRESH_TRACE").map_or_else(
        |_| RECOVERY.to_vec(),
        |json| serde_json::from_str(&json).expect("invalid FED_REFRESH_TRACE"),
    );
    for len in 0..=trace.len() {
        check(&trace[..len]);
    }
}
