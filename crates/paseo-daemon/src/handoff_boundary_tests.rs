use super::*;

#[test]
fn tool_summaries_distinguish_namespaces_and_do_not_expose_workspace_parents() {
    let tool = |name: &str, input: Value| {
        tool_display(
            &json!({"type":"tool_call","name":name,"detail":{"type":"unknown","input":input}}),
        )
    };
    for name in [
        "mcp__paseo__create_workspace",
        "paseo_local.create_workspace",
    ] {
        for path in ["/parent/private/demo/", r"C:\parent\demo"] {
            assert_eq!(
                tool(name, json!({"path":path})),
                ("Create workspace".into(), Some("demo".into()))
            );
        }
    }
    for name in [
        "other__paseo__create_workspace",
        "foreign.create_workspace",
        "other:tool",
        "x/y",
    ] {
        assert_eq!(
            tool(name, json!({"title":"hidden"})),
            (name.to_owned(), None)
        );
    }
    assert_eq!(humanize("  "), "");
    assert_eq!(humanize("two--WORDS"), "Two words");
    assert_eq!(
        tool("paseo.send_terminal_keys", json!({"keys":["Tab"]}))
            .1
            .as_deref(),
        Some("Tab")
    );
    assert_eq!(
        tool("paseo.send_terminal_keys", json!({"keys":[" ","ignored"]})).1,
        None
    );
    let padded = format!("prefix{}suffix", " ".repeat(500));
    assert_eq!(
        tool("paseo.create_agent", json!({"title":padded}))
            .1
            .as_deref(),
        Some("prefix…")
    );
}

#[test]
fn handoff_omits_empty_bodies_and_keeps_the_maximal_complete_suffix_in_order() {
    let rows = vec![
        json!({"item":{"type":"tool_call","agentMessage":{"event":"message","sender":{"id":"peer"},"text":"  "}}}),
        json!({"item":{"type":"tool_call","name":"heartbeat","detail":{"type":"plain_text","text":"\n"}}}),
        json!({"item":{"type":"tool_call","name":"agent_message","detail":{"type":"unknown"}}}),
    ];
    assert_eq!(
        entries(&rows),
        ["[Message received] peer", "[Heartbeat]", "[Agent message]"]
    );
    let mut input = HandoffInput {
        rows: vec![
            json!({"item":{"type":"user_message","text":"old".repeat(100)}}),
            json!({"item":{"type":"assistant_message","text":"ready 🌏"}}),
            json!({"item":{"type":"user_message","text":"latest"}}),
        ],
        has_older: false,
        from_provider: "pi".into(),
        to_provider: "codex".into(),
        agent_title: None,
        cwd: None,
        budget_chars: None,
    };
    let expected = wrap(
        &input,
        &format!("{OMITTED}[Assistant] ready 🌏\n[User] latest"),
    );
    let budget = len(&expected);
    input.budget_chars = Some(budget);
    let result = build(&input);
    assert_eq!(result["attachment"]["text"], expected);
    assert_eq!(
        result["summary"],
        json!({"includedItems":2,"truncated":true,"charCount":budget,"budgetChars":budget,"omittedReasons":["char_budget"]})
    );
    assert_eq!(
        render(&result, "new prompt"),
        format!("{expected}\n\nnew prompt")
    );
    input.budget_chars = Some(budget - 1);
    let shorter = build(&input);
    assert_eq!(shorter["summary"]["includedItems"], 1);
    assert_eq!(
        shorter["attachment"]["text"],
        wrap(&input, &format!("{OMITTED}[User] latest"))
    );
}
