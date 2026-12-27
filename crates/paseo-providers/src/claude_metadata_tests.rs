use super::*;

#[test]
fn foreign_boundaries_and_incomplete_replacement_records_cannot_change_fork_state() {
    let mut m = Metadata::default();
    for entry in [
        json!({"type":"system","subtype":"compact_boundary","uuid":"a","sessionId":"other"}),
        json!({"type":"system","subtype":"compact_boundary","uuid":"b","sessionId":"here","isSidechain":true}),
        json!({"type":"content-replacement","sessionId":"here","replacements":"incomplete"}),
    ] {
        m.observe(&entry, "here", TranscriptLimits::default())
            .unwrap();
    }
    assert!(!m.boundary_uncovered);
    assert!(m.replacements.is_empty());
    let mut flow = DataFlow::default();
    let add = |flow: &mut DataFlow, carried: bool, no_message: bool| {
        flow.observe(&json!({"v":1,"records":[{"event_id":"event","carried":carried,"no_message":no_message}]}))
    };
    add(&mut flow, true, false);
    add(&mut flow, true, true);
    add(&mut flow, true, true);
    assert_eq!(
        flow.records,
        [json!({"event_id":"event","carried":true,"no_message":true})]
    );
    add(&mut flow, false, false);
    add(&mut flow, false, false);
    assert_eq!(flow.records, [json!({"event_id":"event"})]);
    assert!(!flow.incomplete);
}

#[test]
fn nullable_reference_fields_are_required_even_when_unknown() {
    let value = json!({"event_id":"one","source":{"type":"user","id":null},"touched":{"kind":"memory","action":"read","id":null}});
    assert_eq!(record(&value), Some(value.clone()));
    for key in ["source", "touched"] {
        let mut missing = value.clone();
        missing[key].as_object_mut().unwrap().remove("id");
        assert!(record(&missing).is_none());
    }
    let mut wrong = value;
    wrong["touched"]["kind"] = json!("unknown");
    assert!(record(&wrong).is_none());
    let mut connector = json!({"type":"claude_ai_connector","id":"local_011","directory_id":null});
    assert_eq!(server(&connector), Some(connector.clone()));
    connector.as_object_mut().unwrap().remove("directory_id");
    assert!(server(&connector).is_none());
    for (id, via) in [(json!("bad"), "fork"), (Value::Null, "bad")] {
        assert!(lineage(&json!({"type":"unknown","id":id,"via":via})).is_none());
    }
}
