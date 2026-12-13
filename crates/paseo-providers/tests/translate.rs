use paseo_providers::{PiEventTranslator, ProviderEvent, RuntimeInfo, TurnStatus};
use serde_json::json;

#[test]
fn streamed_content_is_not_repeated_by_full_message() {
    let mut translator = PiEventTranslator::default();
    let frames = [
        json!({"type":"message_start","message":{"role":"assistant"}}),
        json!({"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","contentIndex":0,"delta":"想"}}),
        json!({"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":1,"delta":"你好"}}),
        json!({"type":"message_end","message":{"role":"assistant","content":[{"type":"thinking","thinking":"想一想"},{"type":"text","text":"你好世界"}]}}),
    ];
    let events: Vec<_> = frames
        .iter()
        .flat_map(|frame| translator.translate(frame))
        .collect();
    assert_eq!(
        events,
        vec![
            ProviderEvent::Thinking {
                content_index: 0,
                text: "想".into()
            },
            ProviderEvent::Text {
                content_index: 1,
                text: "你好".into()
            },
            ProviderEvent::Thinking {
                content_index: 0,
                text: "一想".into()
            },
            ProviderEvent::Text {
                content_index: 1,
                text: "世界".into()
            },
        ]
    );
}

#[test]
fn retries_and_internal_turn_boundaries_do_not_complete_the_prompt() {
    let mut t = PiEventTranslator::default();
    for frame in [
        json!({"type":"turn_end"}),
        json!({"type":"agent_end","willRetry":true,"messages":[{"role":"assistant","errorMessage":"temporary"}]}),
        json!({"type":"auto_retry_start","attempt":1}),
        json!({"type":"agent_end","willRetry":false,"messages":[{"role":"assistant","content":[]}]}),
    ] {
        assert!(t.translate(&frame).is_empty());
    }
    assert_eq!(
        t.translate(&json!({"type":"agent_settled"})),
        vec![ProviderEvent::TurnEnd {
            status: TurnStatus::Completed
        }]
    );
    assert!(t.translate(&json!({"type":"agent_settled"})).is_empty());
    assert!(t.fail("late exit").is_empty());
    assert!(t.cancel().is_empty());
}

#[test]
fn failed_terminal_and_canceled_terminal_are_distinct() {
    let mut t = PiEventTranslator::default();
    assert_eq!(t.translate(&json!({"type":"agent_end","messages":[{"role":"assistant","errorMessage":"quota exceeded"}]})), vec![
        ProviderEvent::Error { message: "quota exceeded".into() },
        ProviderEvent::TurnEnd { status: TurnStatus::Failed },
    ]);
    let mut t = PiEventTranslator::default();
    assert_eq!(
        t.translate(
            &json!({"type":"agent_end","messages":[{"role":"assistant","stopReason":"aborted"}]})
        ),
        vec![ProviderEvent::TurnEnd {
            status: TurnStatus::Canceled
        }]
    );
}

#[test]
fn tool_ids_deduplicate_message_and_execution_records() {
    let mut t = PiEventTranslator::default();
    let call = json!({"type":"tool_execution_start","toolCallId":"c1","toolName":"bash","args":{"command":"true"}});
    assert_eq!(t.translate(&call).len(), 1);
    assert!(t.translate(&call).is_empty());
    assert!(t.translate(&json!({"type":"message_end","message":{"role":"assistant","content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"true"}}]}})).is_empty());
    let end = json!({"type":"tool_execution_end","toolCallId":"c1","toolName":"bash","result":{"content":[{"type":"text","text":"oops"}]},"isError":true});
    assert!(matches!(
        t.translate(&end).as_slice(),
        [ProviderEvent::ToolResult { is_error: true, .. }]
    ));
    assert!(t.translate(&end).is_empty());
}

#[test]
fn non_assistant_and_unknown_events_are_ignored() {
    let mut t = PiEventTranslator::default();
    assert!(
        t.translate(&json!({"type":"future_event","anything":true}))
            .is_empty()
    );
    assert!(t.translate(&json!({"type":"message_update","message":{"role":"user"},"assistantMessageEvent":{"type":"text_delta","delta":"ignored"}})).is_empty());
}

#[test]
fn inspect_uses_qualified_upstream_model_and_actual_thinking() {
    assert_eq!(
        RuntimeInfo::from_state(
            &json!({"model":{"provider":"xc","id":"gpt-6.1-sol"},"thinkingLevel":"max","sessionId":"s"})
        ),
        RuntimeInfo {
            provider: "pi".into(),
            session_id: Some("s".into()),
            model: Some("xc/gpt-6.1-sol".into()),
            thinking_option_id: Some("max".into()),
        }
    );
    assert_eq!(RuntimeInfo::from_state(&json!({"model":null})).model, None);
}
