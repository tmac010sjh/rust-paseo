use super::*;

#[test]
fn invalid_replies_leave_the_last_good_rows_and_request_intact() {
    let mut cache = Cache::default();
    cache.advance(10);
    let old = sample("a", 10, 1);
    let initial = cache.begin(&old.node).unwrap();
    assert_eq!(cache.reply(&initial, &old), Ok(true));
    cache.advance(2);
    let next = sample("a", 12, 2);
    let ticket = cache.begin(&next.node).unwrap();
    let before = cache.view();
    let mut reject = |snapshot: &FederationNodeSnapshot, expected| {
        assert_eq!(cache.reply(&ticket, snapshot), Err(expected));
        assert_eq!(cache.view(), before);
        assert!(cache.pending(&ticket).is_some());
    };
    reject(&sample("b", 12, 2), RefreshError::WrongNode);
    reject(&sample("a", 9, 2), RefreshError::OlderObservation);
    reject(
        &sample("a", 13, 2),
        RefreshError::Invalid(FederationError::ObservationInFuture("a".into())),
    );
    let mut bad = next.clone();
    bad.agents[0].node_id = "b".into();
    reject(
        &bad,
        RefreshError::Invalid(FederationError::RecordNodeMismatch {
            record_id: "shared".into(),
            expected_node_id: "a".into(),
        }),
    );
    let mut bad = next.clone();
    bad.timeline[0].node_id = "b".into();
    reject(
        &bad,
        RefreshError::Invalid(FederationError::RecordNodeMismatch {
            record_id: "z".into(),
            expected_node_id: "a".into(),
        }),
    );
    let mut bad = next.clone();
    bad.timeline
        .resize(MAX_EVENTS + 1, next.timeline[0].clone());
    reject(&bad, RefreshError::TooManyRows);
    let mut bad = next.clone();
    bad.agents.resize(MAX_AGENTS + 1, next.agents[0].clone());
    reject(&bad, RefreshError::TooManyRows);
    assert_eq!(cache.reply(&ticket, &next), Ok(true));
    assert_eq!(cache.reply(&ticket, &old), Ok(false));
    assert!(!cache.timeout(&ticket));
    assert_eq!(
        cache.view(),
        aggregate_read_only(&[next], 12, MAX_AGE_MS).unwrap()
    );
}

#[test]
fn eviction_follows_issue_order_even_when_all_slots_are_full() {
    let mut cache = Cache::default();
    cache.advance(10);
    let mut requests = Vec::new();
    for id in ["c", "a", "b"] {
        let mut data = sample(id, 10, 1);
        data.agents.resize(MAX_AGENTS, data.agents[0].clone());
        data.timeline.resize(MAX_EVENTS, data.timeline[0].clone());
        let ticket = cache.begin(&data.node).unwrap();
        requests.push((ticket, data));
    }
    for (ticket, data) in requests.iter().rev() {
        assert_eq!(cache.reply(ticket, data), Ok(true));
    }
    let full = cache.view();
    assert_eq!(full.agents.len(), MAX_NODES * MAX_AGENTS);
    assert_eq!(full.timeline.len(), MAX_NODES * MAX_EVENTS);
    assert!(matches!(
        cache.begin(&sample("", 10, 4).node),
        Err(RefreshError::Invalid(_))
    ));
    assert_eq!(cache.view(), full);
    let pending = cache.begin(&requests[0].1.node).unwrap(); // c is now newest
    cache.begin(&sample("d", 10, 5).node).unwrap();
    assert_eq!(cache.slots.keys().collect::<Vec<_>>(), ["b", "c", "d"]);
    assert_eq!(cache.view().timeline.len(), 2 * MAX_EVENTS);
    // Evict an in-flight request, then re-add the same ID at the same time.
    for id in ["a", "e", "c"] {
        cache.begin(&sample(id, 10, 6).node).unwrap();
    }
    assert_eq!(cache.slots.keys().collect::<Vec<_>>(), ["a", "c", "e"]);
    assert_eq!(cache.reply(&pending, &requests[0].1), Ok(false));
    assert!(!cache.timeout(&pending));
    assert!(cache.view().agents.is_empty());
    assert!(cache.view().partial);
}

#[test]
fn generation_cannot_wrap_or_evict_on_exhaustion() {
    let mut cache = Cache {
        last_generation: u64::MAX - 3,
        ..Cache::default()
    };
    for id in ["a", "b", "c"] {
        cache.begin(&sample(id, 0, 1).node).unwrap();
    }
    let before = cache.view();
    assert_eq!(
        cache.begin(&sample("d", 0, 1).node),
        Err(RefreshError::GenerationExhausted)
    );
    assert_eq!(cache.view(), before);
}
