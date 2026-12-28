use super::*;

fn history(target: Option<&str>) -> Rewind {
    let mut codec = CodexCodec::new();
    codec.state = CodexState::Ready;
    codec.thread = Some("source".into());
    codec.begin_native(9, target.map(str::to_owned));
    codec.rewind.unwrap()
}

#[test]
fn fork_requires_consistent_identity_config_and_paths() {
    let spec = SessionSpec::new(ProviderKind::Codex, "offline", "/offline");
    let valid = json!({"thread":{"id":"new","sessionId":"s","forkedFromId":null},
        "model":"m","modelProvider":"p","approvalPolicy":"a","approvalsReviewer":"user","sandbox":{},
        "serviceTier":null,"reasoningEffort":"high","cwd":"/offline","runtimeWorkspaceRoots":["/offline"],"instructionSources":[]});
    assert_eq!(valid_fork(&valid, &spec).unwrap(), "new");
    let reject = |v: &Value| {
        assert!(
            matches!(valid_fork(v,&spec),Err(ProviderError::Protocol(msg)) if msg=="Invalid Codex fork response")
        )
    };
    for key in [
        "model",
        "modelProvider",
        "serviceTier",
        "approvalPolicy",
        "approvalsReviewer",
        "sandbox",
        "cwd",
    ] {
        let mut bad = valid.clone();
        bad.as_object_mut().unwrap().remove(key);
        reject(&bad);
    }
    for (path, replacement) in [
        ("/thread/id", json!("")),
        ("/thread/id", json!("x".repeat(1025))),
        ("/thread/sessionId", Value::Null),
        ("/thread/forkedFromId", json!(1)),
        ("/serviceTier", json!(false)),
        ("/reasoningEffort", json!(true)),
        ("/runtimeWorkspaceRoots", json!([0])),
        ("/instructionSources", json!({})),
        ("/cwd", json!("/other")),
    ] {
        let mut bad = valid.clone();
        *bad.pointer_mut(path).unwrap() = replacement;
        reject(&bad);
    }
    let mut ok = valid;
    ok["serviceTier"] = json!("standard");
    ok["reasoningEffort"] = Value::Null;
    ok["thread"]["forkedFromId"] = json!("source");
    assert_eq!(valid_fork(&ok, &spec).unwrap(), "new");
}

#[test]
fn replay_preserves_nonadjacent_repetitions_and_replaces_turn_id() {
    let mut state = history(None);
    for (id, turn) in [
        ("a", None),
        ("a", Some("one")),
        ("b", None),
        ("a", Some("two")),
        ("a", None),
    ] {
        state
            .collect(&json!({"type":"UserMessage","id":id}), turn)
            .unwrap();
    }
    assert_eq!(state.replay_ids, ["a", "b", "a"]);
    assert_eq!(
        state.prompts,
        [("a".into(), Some("two".into())), ("b".into(), None)]
    );
    assert_eq!((state.rows, state.bytes, state.replay_bytes), (5, 5, 3));
    let msg = json!({"type":"userMessage","id":"a"});
    let overflow = "x".repeat(1025);
    assert!(state.collect(&msg, Some(&overflow)).is_err());
    assert!(
        state
            .collect(&json!({"type":"userMessage","id":overflow}), None)
            .is_err()
    );
    state.rows = MAX_ROWS;
    assert!(state.collect(&msg, None).is_err());
    for replay in [false, true] {
        let mut state = history(if replay { None } else { Some("target") });
        for n in 0..MAX_PROMPTS {
            state
                .collect(&json!({"type":"userMessage","id":n.to_string()}), None)
                .unwrap();
        }
        let err = state.collect(&msg, None).unwrap_err();
        assert!(err.to_string().contains(if replay {
            "recovery replay exceeds budget"
        } else {
            "prompt index exceeds budget"
        }));
        assert_eq!(state.prompts.len(), MAX_PROMPTS);
        let mut state = history(if replay { None } else { Some("target") });
        for n in 0..MAX_INDEX_BYTES / 1024 {
            state
                .collect(
                    &json!({"type":"userMessage","id":format!("{n:01024}")}),
                    None,
                )
                .unwrap();
        }
        assert_eq!(state.bytes, MAX_INDEX_BYTES);
        if !replay {
            assert!(
                state
                    .collect(
                        &json!({"type":"userMessage","id":"0".repeat(1024)}),
                        Some("t")
                    )
                    .is_err()
            );
            assert_eq!(state.prompts[0].1, None);
        }
        assert!(state.collect(&msg, None).is_err());
    }
}

#[test]
fn malformed_native_pages_never_rebind_the_source_thread() {
    let mut c = CodexCodec::new();
    c.state = CodexState::Ready;
    c.thread = Some("source".into());
    for target in ["", &"x".repeat(1025)] {
        assert_eq!(c.begin_rewind(9, target.into()), [unavailable(9, true)]);
    }
    for legacy in [true, false] {
        let cases = if legacy {
            vec![
                Value::Null,
                json!({"thread":{"turns":[null]}}),
                json!({"thread":{"turns":[{"id":"x".repeat(1025)}]}}),
                json!({"thread":{"turns":vec![Value::Null;MAX_ROWS+1]}}),
            ]
        } else {
            vec![
                json!({"data":[null]}),
                json!({"data":[{}]}),
                json!({"data":[{"turnId":"x".repeat(1025),"item":{}}]}),
                json!({"data":[{"turnId":"t","item":{},"startedAtMs":false}]}),
                json!({"data":[{"turnId":"t","item":{},"startedAtMs":0,"completedAtMs":"1"}]}),
                json!({"data":[],"nextCursor":"a".repeat(4097)}),
            ]
        };
        for bad in cases {
            let mut r = history(Some("p"));
            r.stage = if legacy { Stage::Legacy } else { Stage::Items };
            c.rewind = Some(r);
            assert_eq!(c.rewind_response(&bad).unwrap(), [unavailable(9, true)]);
            assert_eq!(c.thread_id(), Some("source"));
            assert!(c.rewind.is_none());
        }
    }
    let mut state = history(None);
    state.stage = Stage::Items;
    c.rewind = Some(state);
    for i in 1..=MAX_PAGES {
        let cursor = i.to_string();
        let a = c
            .rewind_response(&json!({"data":[],"nextCursor":cursor}))
            .unwrap();
        if i == MAX_PAGES {
            assert_eq!(a, [unavailable(9, false)]);
        } else {
            assert!(
                matches!(&a[..], [Action::WriteJson(v)] if v["params"]["cursor"].as_str() == Some(cursor.as_str()))
            );
        }
    }
    assert_eq!(c.thread_id(), Some("source"));
}
