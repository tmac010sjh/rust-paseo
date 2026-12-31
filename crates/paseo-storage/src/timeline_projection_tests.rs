use super::*;

fn row(seq: u64, turn: &str, item: Value) -> TimelineRow {
    serde_json::from_value(json!({"seq":seq,"turnId":turn,"timestamp":"t","item":item})).unwrap()
}
fn tool(id: &str) -> Value {
    json!({"type":"tool_call","callId":id,"name":"shell","detail":{"type":"unknown","input":null,"output":null},"status":"running","error":null})
}
fn retire(seq: u64, from: u64) -> TimelineRetirement {
    TimelineRetirement {
        seq,
        applied_after_seq: seq - 1,
        retire_from_seq: from,
        intent_id: "r".into(),
    }
}

#[test]
fn invalid_retirements_leave_live_tools_and_coverage_unchanged() {
    let mut view = Projection::new("pi".into());
    view.append(&row(1, "live", json!({"type":"user_message","text":"u"})))
        .unwrap();
    view.append(&row(2, "live", tool("original"))).unwrap();
    view.append(&row(3, "old", tool("other"))).unwrap();
    let before = view.rows().unwrap();
    for event in [
        retire(3, 1),
        retire(4, 0),
        retire(4, 4),
        TimelineRetirement {
            applied_after_seq: 1,
            ..retire(4, 1)
        },
        TimelineRetirement {
            intent_id: String::new(),
            ..retire(4, 1)
        },
    ] {
        assert!(matches!(
            view.retire(&event),
            Err(StorageError::Invalid(
                "invalid retirement event coordinates"
            ))
        ));
        assert_eq!(view.rows().unwrap(), before);
        assert_eq!(view.tombstone_bytes(), 0);
    }
    assert_eq!(view.retire(&retire(4, 2)).unwrap(), [2, 3]);
    assert_eq!(view.tombstone_bytes(), 3 * 32 + "originalotherold".len());
    assert!(!view.is_retired(&row(5, "live", tool("new"))));
    assert!(view.is_retired(&row(5, "old", tool("new"))));
    assert!(view.is_retired(&row(5, "new", tool("other"))));
    view.append(&row(5, "new", tool("other"))).unwrap();
    assert!(!view.is_retired(&row(6, "new", tool("other"))));
    view.discard_oldest(1);
    assert!(matches!(
        view.retire(&retire(6, 1)),
        Err(StorageError::Invalid(
            "invalid retirement event coordinates"
        ))
    ));
    assert_eq!(view.head(), 5);
}

#[test]
fn pagination_merge_prediction_agrees_with_turns_and_identity_namespaces() {
    let plugin = json!({"type":"plugin","pluginId":"p","id":"id","kind":"k","version":1,"data":0});
    let reasoning = json!({"type":"reasoning","text":"a"});
    let assistant = json!({"type":"assistant_message","text":"a","messageId":"id"});
    let mut view = Projection::new("pi".into());
    for item in [plugin, tool("p/id"), reasoning, assistant] {
        let seq = view.head() + 1;
        let first = row(seq, "t", item.clone());
        assert!(!view.would_merge(&first).unwrap());
        view.append(&first).unwrap();
        let mut next = row(seq + 1, "t", item.clone());
        next.entry.extra.insert("turnMetrics".into(), json!([]));
        assert!(view.would_merge(&next).unwrap());
        assert_eq!(
            view.would_merge(&row(seq + 1, "other", item.clone()))
                .unwrap(),
            item["type"] == "plugin"
        );
        let before = view.size();
        view.append(&next).unwrap();
        assert_eq!(view.size(), before);
    }
    assert_eq!(view.size(), 4);
    view.spill_prefix(1).unwrap();
    view.spill_prefix(1).unwrap();
    view.discard_oldest(2);
    assert!(view.needs_replay("after", Some(3), 1));
    assert!(!view.needs_replay("after", Some(4), 1));
    assert!(view.needs_replay("before", Some(5), 1));
    assert!(!view.needs_replay("before", Some(6), 1));
    assert!(view.needs_replay("tail", None, 0));
    assert!(!view.needs_replay("tail", None, 2));
}

#[test]
fn tool_status_updates_preserve_details_and_clear_only_obsolete_errors() {
    let previous =
        json!({"detail":{"type":"read","filePath":"file"},"metadata":{"a":1,"b":2},"error":"old"});
    for status in ["canceled", "completed", "failed", "running"] {
        let incoming = json!({"status":status,"detail":{"type":"unknown"},"metadata":{"b":3}});
        let result = merge_tool(&previous, &incoming);
        assert_eq!(result["detail"], previous["detail"]);
        assert_eq!(result["metadata"], json!({"a":1,"b":3}));
        match status {
            "failed" => assert!(result.get("error").is_none()),
            "running" => assert_eq!(result["error"], "old"),
            _ => assert_eq!(result.get("error"), Some(&Value::Null)),
        }
    }
    assert_eq!(
        merge_tool(
            &json!({}),
            &json!({"status":"failed","error":"current","metadata":{"x":1}})
        ),
        json!({"status":"failed","error":"current","metadata":{"x":1}})
    );
}

#[test]
fn interleaved_tool_coverage_and_whole_turns_require_different_replay_boundaries() {
    let mut view = Projection::new("claude".into());
    assert_eq!(view.provider(), "claude");
    let message = json!({"type":"user_message","text":"u"});
    for (i, item) in [
        tool("job"),
        message.clone(),
        tool("job"),
        message.clone(),
        message,
    ]
    .into_iter()
    .enumerate()
    {
        view.append(&row(i as u64 + 1, "turn", item)).unwrap();
    }
    // The first tool spans 1 and 3. Folding only row 1 would silently discard 3.
    let offline = view.rows().unwrap();
    let full = view
        .select_raw("tail", None, 0, false, 5, MAX_BYTES)
        .unwrap()
        .entries;
    assert_eq!(full.len(), 4);
    view.discard_oldest(0);
    view.discard_oldest(1);
    assert_eq!(view.folded_rows(), 0);
    assert_eq!(view.rows().unwrap(), offline);
    let prefix = view
        .select("after", Some(0), 8, false, 3, MAX_BYTES)
        .unwrap();
    assert_eq!(prefix.entries, full[..2]);
    assert_eq!(
        (prefix.start, prefix.end, prefix.has_newer),
        (Some(1), Some(3), false)
    );

    view.discard_oldest(2);
    assert_eq!((view.folded_rows(), view.folded_through()), (2, 3));
    let page = view.select("tail", None, 2, false, 5, MAX_BYTES).unwrap();
    assert_eq!(page.entries, full[2..]);
    assert!(page.has_older && !page.has_newer);
    assert!(matches!(
        view.select("tail", None, 1, true, 5, MAX_BYTES),
        Err(StorageError::Invalid(
            "whole turn may cross timeline fold boundary"
        ))
    ));
    assert_eq!(view.rows().unwrap(), offline[2..]);
}

#[test]
fn large_turn_metadata_folds_live_rows_and_rejects_an_oversized_retirement_atomically() {
    let mut view = Projection::new("pi".into());
    let message = json!({"type":"user_message","text":"u"});
    let turn = "t".repeat(MAX_BYTES / 16);
    for seq in 1..=16 {
        view.append(&row(seq, &turn, message.clone())).unwrap();
    }
    // Turn IDs stay resident even if the message body can be spilled.
    assert!(view.bytes() <= MAX_BYTES);
    assert_eq!(view.folded_through(), 4);
    assert_eq!(view.size(), 12);
    assert!(view.needs_replay("after", Some(3), 1));
    assert_eq!(view.head(), 16);

    // Two generations can each fit independently but their tombstones cannot.
    let mut view = Projection::new("pi".into());
    for seq in (1..=8).chain(10..=17) {
        view.append(&row(seq, &format!("{turn}-{seq}"), message.clone()))
            .unwrap();
        if seq == 8 {
            assert_eq!(
                view.retire(&retire(9, 1)).unwrap(),
                (1..=8).collect::<Vec<_>>()
            );
        }
    }
    let before = view.rows().unwrap();
    let bytes = view.tombstone_bytes();
    assert!(matches!(
        view.retire(&retire(18, 10)),
        Err(StorageError::Invalid(
            "Timeline projection exceeds working-set budget"
        ))
    ));
    assert_eq!(
        (view.head(), view.retirement_count(), view.tombstone_bytes()),
        (17, 1, bytes)
    );
    assert_eq!(view.rows().unwrap(), before);
    assert_eq!(
        view.retire(&retire(18, 11)).unwrap(),
        (11..=17).collect::<Vec<_>>()
    );
    assert_eq!(view.rows().unwrap(), before[..1]);
    assert_eq!((view.head(), view.retirement_count()), (18, 2));
}

#[test]
fn switching_provider_prevents_retiring_the_previous_segment() {
    let mut view = Projection::new("claude".into());
    let switch = json!({"type":"provider_switch","fromProvider":"claude","toProvider":"codex",
        "fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":null,
        "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}});
    for (seq, item) in [(1, tool("job")), (2, switch), (3, tool("job"))] {
        view.append(&row(seq, "shared", item)).unwrap();
    }
    let before = view.rows().unwrap();
    assert_eq!(before.len(), 3);
    assert_eq!(view.active_segment_start_seq(), 2);
    for from in [1, 2] {
        assert!(matches!(
            view.retire(&retire(4, from)),
            Err(StorageError::Invalid(
                "invalid retirement event coordinates"
            ))
        ));
        assert_eq!(view.rows().unwrap(), before);
    }
    assert_eq!(view.retire(&retire(4, 3)).unwrap(), [3]);
    assert_eq!(view.rows().unwrap(), before[..2]);
    assert!(view.is_retired(&row(5, "shared", tool("another"))));
}

#[test]
fn equal_string_keys_cannot_merge_different_item_kinds_or_bridge_retired_reasoning() {
    let plugin = json!({"type":"plugin","pluginId":"p","id":"id","kind":"k","version":1,"data":0});
    let mut view = Projection::new("pi".into());
    for (seq, item) in [(1, tool("p/id")), (2, plugin), (3, tool("p/id"))] {
        let source = row(seq, "same", item);
        assert!(!view.would_merge(&source).unwrap());
        view.append(&source).unwrap();
    }
    assert_eq!(view.size(), 3);
    let reason = |seq| row(seq, "same", json!({"type":"reasoning","text":"a"}));
    view.append(&reason(4)).unwrap();
    view.append(&row(5, "other", tool("removed"))).unwrap();
    assert_eq!(view.retire(&retire(6, 5)).unwrap(), [5]);
    assert!(!view.would_merge(&reason(7)).unwrap());
    view.append(&reason(7)).unwrap();
    assert_eq!(view.size(), 5);
    assert!(view.would_merge(&reason(8)).unwrap());
    view.append(&reason(8)).unwrap();
    assert_eq!(view.size(), 5);
    assert_eq!(view.rows().unwrap().last().unwrap()["item"]["text"], "aa");
    let before = view.rows().unwrap();
    for seq in [8, 10] {
        assert!(matches!(
            view.append(&reason(seq)),
            Err(StorageError::Invalid("non-contiguous timeline event union"))
        ));
    }
    assert_eq!(view.rows().unwrap(), before);
}

#[test]
fn last_safe_event_rejects_further_appends_and_retirements_without_advancing() {
    // Model the end of a folded prefix without allocating trillions of entries.
    let mut view = Projection {
        head: MAX_SAFE_SEQUENCE - 1,
        source_frontier: MAX_SAFE_SEQUENCE - 1,
        folded_through: MAX_SAFE_SEQUENCE - 1,
        ..Projection::new("pi".into())
    };
    view.append(&row(MAX_SAFE_SEQUENCE, "turn", tool("last")))
        .unwrap();
    let before = view.rows().unwrap();
    assert!(matches!(
        view.append(&row(MAX_SAFE_SEQUENCE + 1, "turn", tool("new"))),
        Err(StorageError::Invalid("non-contiguous timeline event union"))
    ));
    assert!(matches!(
        view.retire(&retire(MAX_SAFE_SEQUENCE + 1, MAX_SAFE_SEQUENCE)),
        Err(StorageError::Invalid(
            "invalid retirement event coordinates"
        ))
    ));
    assert_eq!(view.head(), MAX_SAFE_SEQUENCE);
    assert_eq!(view.retirement_count(), 0);
    assert_eq!(view.rows().unwrap(), before);
}

#[test]
fn retirement_count_budget_preserves_all_eligible_rows_and_allows_a_smaller_retry() {
    let mut view = Projection::new("pi".into());
    // Each retired tool contributes its own call ID and turn ID.
    let count = (MAX_ROWS / 2 + 1) as u64;
    for seq in 1..=count {
        view.append(&row(
            seq,
            &format!("turn-{seq}"),
            tool(&format!("call-{seq}")),
        ))
        .unwrap();
    }
    assert_eq!(view.size(), count as usize);
    assert!(matches!(
        view.retire(&retire(count + 1, 1)),
        Err(StorageError::Invalid(
            "Timeline projection exceeds working-set budget"
        ))
    ));
    assert_eq!(
        (view.head(), view.size(), view.tombstone_bytes()),
        (count, count as usize, 0)
    );
    let removed = view.retire(&retire(count + 1, 2)).unwrap();
    assert_eq!(removed, (2..=count).collect::<Vec<_>>());
    assert_eq!(view.size(), 1);
    assert_eq!(view.rows().unwrap()[0]["item"]["callId"], "call-1");
    assert_eq!(view.head(), count + 1);
}

#[test]
fn live_assistant_trim_keeps_identity_anchors_and_cross_user_merges() {
    let assistant =
        |i: u64| json!({"type":"assistant_message","messageId":format!("m{i}"),"text":"a"});
    for anchor in [
        tool("tool"),
        json!({"type":"plugin","pluginId":"p","id":"id","kind":"k","version":1,"data":0}),
    ] {
        let mut view = Projection::new("pi".into());
        view.append(&row(1, "t", anchor.clone())).unwrap();
        for seq in 2..=20 {
            view.append(&row(seq, "t", assistant(seq))).unwrap();
            view.trim_live_assistant_tail(4);
        }
        view.append(&row(21, "t", anchor)).unwrap();
        assert_eq!(view.folded_rows(), 0);
        assert_eq!(view.rows().unwrap()[0]["seqEnd"], 21);
    }
    let mut view = Projection::new("pi".into());
    for seq in 1..=20 {
        view.append(&row(seq, "t", assistant(seq))).unwrap();
        view.trim_live_assistant_tail(4);
    }
    assert_eq!(view.folded_through(), 16);
    for seq in 21..=26 {
        view.append(&row(seq, "t", json!({"type":"user_message","text":"next"})))
            .unwrap();
        view.trim_live_assistant_tail(4);
    }
    view.append(&row(27, "t", assistant(20))).unwrap();
    let page = view.select("tail", None, 1, false, 27, MAX_BYTES).unwrap();
    assert_eq!(page.start, Some(20));
    assert_eq!(page.entries[0]["item"]["text"], "aa");
}

#[test]
fn fold_reuses_coverage_without_crossing_live_or_retired_rows_or_gaps() {
    let mut ranges: Vec<_> = (1..=12)
        .filter(|&seq| seq != 10)
        .map(|seq| Coverage {
            start: seq,
            end: seq,
            anchor: (seq == 7).then_some(seq),
        })
        .collect();
    let buffer = ranges.as_ptr();
    merge_covered(&mut ranges, &[retire(4, 1)]);
    assert_eq!(ranges.as_ptr(), buffer);
    assert_eq!(
        ranges
            .iter()
            .map(|r| (r.start, r.end, r.anchor))
            .collect::<Vec<_>>(),
        [
            (1, 3, None),
            (4, 4, None),
            (5, 6, None),
            (7, 7, Some(7)),
            (8, 9, None),
            (11, 12, None)
        ]
    );
}

#[test]
fn boxed_optional_fields_preserve_missing_null_and_pinned_prompt_metadata() {
    let mut view = Projection::new("pi".into());
    let user = |seq| row(seq, "t", json!({"type":"user_message","text":"hello"}));
    view.append(&user(1)).unwrap();
    let mut next = user(2);
    for (key, value) in [
        ("providerMessageId", json!("p2")),
        ("providerPromptText", json!("original")),
        ("rejected", Value::Null),
        ("turnMetrics", json!([])),
    ] {
        next.entry.extra.insert(key.into(), value);
    }
    view.append(&next).unwrap();
    let pinned = view.clone();
    view.append(&user(3)).unwrap();
    let rows = pinned.rows().unwrap();
    assert_eq!(rows.len(), 2);
    for key in [
        "providerMessageId",
        "providerPromptText",
        "rejected",
        "turnMetrics",
    ] {
        assert!(rows[0].get(key).is_none());
        assert_eq!(rows[1].get(key), next.entry.extra.get(key));
    }
    assert_eq!(
        pinned.prompt_members().last().unwrap().provider_message_id,
        Some(&json!("p2"))
    );
}

#[test]
fn adjacent_labels_share_storage_without_masking_explicit_fields_or_source_gaps() {
    let mut view = Projection::new("pi".into());
    let mut first = row(1, "turn", tool("a"));
    first.entry.extra.insert("provider".into(), json!("pi"));
    view.append(&first).unwrap();
    view.append(&row(2, "turn", tool("b"))).unwrap();
    let a = &view.rows[0];
    let b = &view.rows[1];
    assert!(a.provider_explicit && !b.provider_explicit);
    assert!(Arc::ptr_eq(&a.provider, &b.provider));
    assert!(Arc::ptr_eq(
        a.turn_id.as_ref().unwrap(),
        b.turn_id.as_ref().unwrap()
    ));
    assert!(matches!(a.source_seq_ranges, SourceRanges::Single(_)));
    assert_eq!(
        view.retiring_tools(1),
        vec![("a".into(), Some("pi".into())), ("b".into(), None)]
    );
    let pinned = view.clone();
    view.append(&row(3, "turn", tool("a"))).unwrap();
    view.append(&row(4, "turn", tool("a"))).unwrap();
    let mut changed = row(5, "next", tool("c"));
    changed
        .entry
        .extra
        .insert("provider".into(), json!("other"));
    view.append(&changed).unwrap();
    assert_eq!(view.rows[2].provider.as_ref(), "other");
    assert_eq!(view.rows[2].turn_id.as_deref(), Some("next"));
    let before = json!([{"startSeq":1,"endSeq":1}]);
    let after = json!([{"startSeq":1,"endSeq":1},{"startSeq":3,"endSeq":4}]);
    for (entry, expected) in [(&pinned.rows[0], before), (&view.rows[0], after)] {
        let bytes = serde_json::to_vec(entry).unwrap();
        let restored: Entry = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(serde_json::to_vec(&restored).unwrap(), bytes);
        assert_eq!(
            serde_json::to_value(&restored).unwrap()["sourceSeqRanges"],
            expected
        );
    }
}
