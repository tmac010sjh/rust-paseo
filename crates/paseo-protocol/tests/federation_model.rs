//! Bounded differential search for the public, transport-free federation API.

#[path = "federation_model/model.rs"]
mod model;
#[path = "federation_model/scenario.rs"]
mod scenario;

use std::collections::{HashSet, VecDeque};

use model::{Model, Query, queries};
use paseo_protocol::federation::{
    FederationError, FederationNodeSnapshot, aggregate_read_only, select_route,
};
use scenario::{Link, MAX_AGE, ORDERS, State, Step};
use serde::{Deserialize, Serialize};

const DEPTH: usize = 4;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Trace {
    order: String,
    steps: Vec<Step>,
}

impl Trace {
    fn check(&self, state: &State, queries: &[Query]) {
        let result = std::panic::catch_unwind(|| {
            let snapshots = state.snapshots();
            let expected = Model::predict(&snapshots, state.now, MAX_AGE);
            for query in queries {
                assert_eq!(
                    select_route(&snapshots, &query.intent, state.now),
                    Ok(expected.route(query)),
                    "route at {}ms, {:?}",
                    state.now,
                    query.intent,
                );
            }
            assert_eq!(
                aggregate_read_only(&snapshots, state.now, MAX_AGE),
                Ok(expected.view),
                "read view at {}ms, max_age={MAX_AGE}",
                state.now,
            );
            if self.steps.is_empty() && snapshots.len() == 2 {
                check_wrong_owners(snapshots, state.now);
            }
        });
        if let Err(failure) = result {
            eprintln!(
                "Replay: FEDERATION_TRACE='{}' CARGO_INCREMENTAL=1 /home/ubuntu/ws/project/rust-paseo/scripts/cargo-queued test --offline --locked -p paseo-protocol --test federation_model -- --exact replay_trace",
                serde_json::to_string(self).unwrap(),
            );
            std::panic::resume_unwind(failure);
        }
    }
}

// Both hosts have an agent named `shared`. Presence on another host must not
// authorize a record in this snapshot, even when the referenced ID exists there.
fn check_wrong_owners(mut snapshots: Vec<FederationNodeSnapshot>, now: u64) {
    let owner = snapshots[0].node.node_id.clone();
    let foreign = snapshots[1].node.node_id.clone();
    snapshots[0].agents[0].node_id = foreign.clone();
    assert_eq!(
        aggregate_read_only(&snapshots, now, MAX_AGE),
        Err(FederationError::RecordNodeMismatch {
            record_id: "shared".into(),
            expected_node_id: owner.clone(),
        }),
        "foreign agent",
    );
    snapshots[0].agents[0].node_id = owner.clone();
    snapshots[0].timeline[1].node_id = foreign;
    assert_eq!(
        aggregate_read_only(&snapshots, now, MAX_AGE),
        Err(FederationError::RecordNodeMismatch {
            record_id: "a".into(),
            expected_node_id: owner,
        }),
        "foreign event",
    );
}

#[test]
fn shortest_federation_counterexample() {
    let queries = queries();
    let mut queue = VecDeque::new();
    for order in ORDERS {
        queue.push_back((
            State::initial(order),
            Trace {
                order: order.into(),
                steps: vec![],
            },
        ));
    }
    let mut expanded = HashSet::new();
    let mut counts = [0; DEPTH + 1];
    while let Some((state, trace)) = queue.pop_front() {
        let depth = trace.steps.len();
        // Check even edges returning to a previous state (e.g. down -> up).
        // The APIs are pure. Only the first, shortest prefix to each distinct
        // input state, including its node order, needs to generate successors.
        trace.check(&state, &queries);
        counts[depth] += 1;
        if depth == DEPTH || !expanded.insert(state.clone()) {
            continue;
        }
        for step in state.next_steps() {
            let mut next = state.clone();
            next.apply(step);
            let mut path = trace.clone();
            path.steps.push(step);
            queue.push_back((next, path));
        }
    }
    eprintln!(
        "checked state visits by depth: {counts:?}, queries/visit: {}",
        queries.len()
    );
    assert_eq!(queries.len(), 25);
    // Pin every layer so a missing permutation or transition can't silently shrink the search.
    assert_eq!(counts, [16, 189, 1_978, 9_173, 31_192]);
}

#[test]
fn replay_trace() {
    // The default replay goes offline, ages out, reconnects stale, then refreshes.
    let example = Trace {
        order: "cba".into(),
        steps: vec![
            Step::Link('a', Link::Down),
            Step::At(12),
            Step::Link('a', Link::Up),
            Step::Observe('a'),
        ],
    };
    let json = std::env::var("FEDERATION_TRACE")
        .unwrap_or_else(|_| serde_json::to_string(&example).unwrap());
    let Trace { order, steps } = serde_json::from_str(&json).expect("invalid FEDERATION_TRACE");
    let queries = queries();
    let mut state = State::initial(&order);
    let mut prefix = Trace {
        order,
        steps: vec![],
    };
    prefix.check(&state, &queries);
    for step in steps {
        state.apply(step);
        prefix.steps.push(step);
        prefix.check(&state, &queries);
    }
}
