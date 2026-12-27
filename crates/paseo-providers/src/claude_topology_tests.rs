use super::*;
use serde_json::json;

fn row(kind: &str, id: &str, parent: &str) -> Value {
    json!({"type":kind,"uuid":id,"parentUuid":parent})
}
fn boundary_with(metadata: Value) -> Value {
    json!({"type":"system","uuid":"cut","subtype":"compact_boundary","compactMetadata":metadata})
}
fn selected(entries: &[Value], pin: bool) -> Vec<usize> {
    replay(
        entries,
        &index(entries).unwrap(),
        &HashSet::new(),
        pin,
        &mut Work::default(),
    )
    .unwrap()
    .rows
}

#[test]
fn empty_cyclic_and_ambiguous_histories_do_not_lose_raw_rows() {
    for mut entries in [
        vec![],
        vec![boundary_with(json!({"preservedMessages":false}))],
        vec![
            boundary_with(json!({})),
            row("system", "x", "y"),
            row("system", "y", "x"),
            row("system", "z", "x"),
            row("progress", "p", "x"),
        ],
    ] {
        let before = entries.clone();
        prune(&mut entries).unwrap();
        assert_eq!(entries, before);
    }
    let mut duplicate = vec![row("user", "cut", ""), boundary_with(json!({}))];
    let before = duplicate.clone();
    assert!(matches!(
        prune(&mut duplicate),
        Err(TranscriptError::Unsupported)
    ));
    assert_eq!(duplicate, before);
    let mut work = Work(4 * 1024 * 1024 - 1);
    work.charge(1).unwrap();
    assert!(matches!(work.charge(1), Err(TranscriptError::Budget)));
    // Eligible nodes in a cycle have no terminal. The remaining progress
    // leaves select the last non-meta message on the fallback walk.
    let rows = vec![
        row("user", "u", "s"),
        row("system", "s", "u"),
        row("progress", "p", "u"),
        json!({"uuid":"m","type":"user","isMeta":true,"parentUuid":"m"}),
        row("progress", "p2", "m"),
    ];
    assert_eq!(selected(&rows, false), [1, 0]);
}

#[test]
fn preserved_segment_and_message_list_relink_without_mutating_parent_ids() {
    for anchor in ["a", "absent"] {
        for metadata in [
            json!({"preservedSegment":{"headUuid":"h","tailUuid":"t","anchorUuid":anchor}}),
            json!({"preservedMessages":{"uuids":["h","t"],"anchorUuid":anchor}}),
        ] {
            let mut entries = vec![
                row("user", "h", ""),
                row("assistant", "t", "h"),
                boundary_with(metadata),
                row("user", "a", ""),
            ];
            assert_eq!(
                selected(&entries, true),
                if anchor == "a" {
                    vec![3, 0, 1]
                } else {
                    vec![3]
                }
            );
            entries.push(row("assistant", "z", anchor));
            let before = entries.clone();
            for pin in [true, false] {
                assert_eq!(
                    selected(&entries, pin),
                    if anchor == "a" {
                        vec![3, 0, 1, 4]
                    } else {
                        vec![0, 1, 4]
                    }
                );
            }
            assert_eq!(entries, before);
        }
    }
    let mut rows = vec![
        row("user", "u", ""),
        boundary_with(
            json!({"preservedSegment":{"headUuid":"missing","tailUuid":"absent","anchorUuid":"missing"}}),
        ),
        row("assistant", "stale", "u"),
        row("progress", "p", "u"),
    ];
    prune(&mut rows).unwrap();
    assert_eq!(rows, [row("user", "u", ""), row("progress", "p", "u")]);
}

#[test]
fn fragment_ownership_is_scoped_and_each_tool_result_can_attach_only_once() {
    let assistant = |id: &str, parent: &str, native: &str, calls: &[&str]| {
        let content: Vec<_> = calls
            .iter()
            .map(|call| json!({"type":"tool_use","id":call}))
            .collect();
        json!({"uuid":id,"type":"assistant","parentUuid":parent,"message":{"id":native,"content":content}})
    };
    let result = |id: &str, parent: &str, call: &str| json!({"uuid":id,"parentUuid":parent,"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":call}]}});
    let mut foreign = result("f", "missing", "own");
    foreign["agentId"] = json!("other");
    let entries = vec![
        assistant("a", "", "one", &["ambiguous", "own", "same"]),
        assistant("b", "a", "one", &["same"]),
        assistant("c", "", "two", &["ambiguous"]),
        result("d", "b", "same"),
        result("amb", "missing", "ambiguous"),
        foreign,
        result("indirect", "missing", "own"),
        result("duplicate", "missing", "own"),
        result("live", "b", "direct"),
    ];
    assert_eq!(selected(&entries, true), [0, 1, 3, 6, 8]);
}
