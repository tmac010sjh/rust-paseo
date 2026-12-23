use paseo_providers::{
    PiEventTranslator, PiStopReason, PiStreamEnd, PiToolPhase, ProviderEvent, RuntimeInfo,
    TurnStatus,
};
use serde_json::{Value, json};

#[test]
fn truncated_tool_call_streams_fail_with_recovery_diagnostics_without_replay() {
    let cases = [
        (
            "arguments",
            json!({
                "type":"message_update",
                "assistantMessageEvent":{
                    "type":"toolcall_start",
                    "id":"call-partial",
                    "name":"write",
                    "arguments":"{\"path\":"
                }
            }),
            "eof",
        ),
        (
            "tool_call_completion",
            json!({
                "type":"message_end",
                "message":{
                    "role":"assistant",
                    "content":[{"type":"toolCall","id":"call-completion","name":"write","arguments":{"path":"out.txt","content":"ok"}}],
                    "stopReason":"error"
                }
            }),
            "terminal_event",
        ),
        (
            "execution_result",
            json!({
                "type":"tool_execution_start",
                "toolCallId":"call-execution",
                "toolName":"write",
                "args":{"path":"out.txt","content":"ok"}
            }),
            "eof",
        ),
    ];

    for (expected_phase, partial, stream_end) in cases {
        let mut translator = PiEventTranslator::default();
        let mut observed = translator.translate(&partial);
        if expected_phase == "arguments" {
            assert!(
                !observed
                    .iter()
                    .any(|event| matches!(event, ProviderEvent::ToolCall { .. })),
                "incomplete arguments must never be published as an executable call"
            );
        }
        if expected_phase == "execution_result" {
            observed.extend(translator.translate(&json!({
                "type":"message_end",
                "message":{"role":"assistant","stopReason":"error","content":[]}
            })));
        }
        let failure = if stream_end == "eof" {
            translator.fail_with_stream_end(PiStreamEnd::Eof, "transport closed PRIVATE")
        } else {
            translator.translate(&json!({"type":"agent_settled"}))
        };
        let recovery = failure
            .iter()
            .find_map(|event| match event {
                ProviderEvent::IncompleteToolCall { recovery } => Some(recovery),
                _ => None,
            })
            .expect("truncated stream must produce a typed failure");
        assert_eq!(json!(recovery.phase), expected_phase);
        assert_eq!(json!(recovery.stream_end), stream_end);
        assert!(!json!(recovery).to_string().contains("PRIVATE"));
        if expected_phase != "arguments" {
            assert_eq!(recovery.stop_reason, PiStopReason::Error);
        }
        let expected_error_result = usize::from(expected_phase == "execution_result");
        assert_eq!(
            failure
                .iter()
                .filter(|event| matches!(event, ProviderEvent::ToolResult { is_error: true, .. }))
                .count(),
            expected_error_result,
            "only a call that reached execution may receive an error result"
        );
        assert_eq!(
            failure
                .iter()
                .filter(|event| matches!(
                    event,
                    ProviderEvent::TurnEnd {
                        status: TurnStatus::Failed
                    }
                ))
                .count(),
            1
        );
        assert!(
            translator
                .translate(&json!({
                    "type":"tool_execution_start",
                    "toolCallId":"call-execution",
                    "toolName":"write",
                    "args":{"path":"out.txt","content":"ok"}
                }))
                .is_empty(),
            "terminal failures must not replay a write"
        );
        assert!(observed.iter().all(|event| !matches!(
            event,
            ProviderEvent::TurnEnd {
                status: TurnStatus::Completed
            }
        )));
    }
}

#[test]
fn fragmented_tool_arguments_are_accumulated_without_early_execution() {
    let mut translator = PiEventTranslator::default();
    let start = json!({
        "type":"message_update",
        "assistantMessageEvent":{
            "type":"toolcall_start",
            "id":"fragmented-write",
            "name":"write",
            "arguments":Value::String("{\"path\":".into())
        }
    });
    assert!(
        translator
            .translate(&start)
            .iter()
            .all(|event| !matches!(event, ProviderEvent::ToolCall { .. }))
    );

    let delta = json!({
        "type":"message_update",
        "assistantMessageEvent":{
            "type":"toolcall_delta",
            "id":"fragmented-write",
            "delta":Value::String("\"out.txt\"}".into())
        }
    });
    let events = translator.translate(&delta);
    let call = events.iter().find_map(|event| match event {
        ProviderEvent::ToolCall {
            call_id,
            name,
            arguments,
        } => Some((call_id, name, arguments)),
        _ => None,
    });
    let (call_id, name, arguments) = call.expect("complete argument fragments emit one call");
    assert_eq!(call_id, "fragmented-write");
    assert_eq!(name, "write");
    assert_eq!(arguments, &json!({"path":"out.txt"}));

    let failure = translator.fail_with_stream_end(PiStreamEnd::Eof, "Responses stream ended");
    assert!(
        matches!(failure[0], ProviderEvent::IncompleteToolCall { recovery } if recovery.phase == PiToolPhase::ToolCallCompletion)
    );
}

#[test]
fn responses_adapter_error_keeps_phase_and_full_stop_reason_without_raw_identity() {
    let mut translator = PiEventTranslator::default();
    let events = translator.fail_with_stream_end(
        PiStreamEnd::Eof,
        "OpenAI Responses stream completed with an unfinished tool call: write (call_PRIVATE|fc_PRIVATE) (stopReason=erro)",
    );
    assert!(
        matches!(events[0], ProviderEvent::IncompleteToolCall { recovery }
        if recovery.phase == PiToolPhase::ToolCallCompletion && recovery.stop_reason == PiStopReason::Error && recovery.stream_end == PiStreamEnd::Eof)
    );
    assert!(!json!(events).to_string().contains("PRIVATE"));
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProviderEvent::ToolResult { .. }))
            .count(),
        0,
        "an upstream-rejected incomplete call must not emit an orphan tool result"
    );
    assert_eq!(translator.status(), Some(TurnStatus::Failed));
}

#[test]
fn v021_index_only_updates_are_not_malformed_or_independent_calls() {
    let mut t = PiEventTranslator::default();
    for kind in ["toolcall_start", "toolcall_delta", "toolcall_end"] {
        assert!(t.translate(&json!({"type":"message_update","assistantMessageEvent":{"type":kind,"contentIndex":0,"delta":"{}"}})).is_empty());
    }
    let mut events = vec![];
    for frame in [
        json!({"type":"message_end","message":{"role":"assistant","content":[{"type":"toolCall","id":"ok","name":"write","arguments":{}}],"stopReason":"toolUse"}}),
        json!({"type":"tool_execution_start","toolCallId":"ok","toolName":"write","args":{}}),
        json!({"type":"tool_execution_end","toolCallId":"ok","toolName":"write","result":{},"isError":false}),
        json!({"type":"agent_end","willRetry":false,"messages":[]}),
        json!({"type":"agent_settled"}),
    ] {
        events.extend(t.translate(&frame));
    }
    assert!(matches!(
        events.as_slice(),
        [
            ProviderEvent::ToolCall { .. },
            ProviderEvent::ToolResult {
                is_error: false,
                ..
            },
            ProviderEvent::TurnEnd {
                status: TurnStatus::Completed
            }
        ]
    ));
}

#[test]
fn v021_result_messages_only_close_pending_calls_once() {
    for standalone in [true, false] {
        let mut t = PiEventTranslator::default();
        let result = json!({"role":"toolResult","toolCallId":"ok","toolName":"write","content":[{"type":"text","text":"failed"}],"isError":true});
        let history =
            json!({"role":"toolResult","toolCallId":"old","toolName":"write","content":[]});
        let mut events = t.translate(
            &json!({"type":"tool_execution_start","toolCallId":"ok","toolName":"write","args":{}}),
        );
        if standalone {
            events.extend(t.translate(&json!({"type":"message_end","message":result})));
        }
        events.extend(
            t.translate(&json!({"type":"agent_end","messages":[history,result],"willRetry":false})),
        );
        events.extend(t.translate(
            &json!({"type":"tool_execution_end","toolCallId":"ok","toolName":"write","result":{}}),
        ));
        events.extend(t.translate(&json!({"type":"agent_settled"})));
        assert!(
            matches!(events.as_slice(), [ProviderEvent::ToolCall { .. }, ProviderEvent::ToolResult { call_id, result, is_error:true, .. }, ProviderEvent::TurnEnd { status: TurnStatus::Completed }] if call_id == "ok" && result["content"][0]["text"] == "failed")
        );
    }
}

#[test]
fn truncated_message_arguments_do_not_publish_a_call_or_a_result() {
    let mut t = PiEventTranslator::default();
    let message = json!({"role":"assistant","content":[{"type":"toolCall","id":"cut","name":"write","arguments":"{\"path\":"}]});
    assert!(
        t.translate(&json!({"type":"message_end","message":message}))
            .is_empty()
    );
    assert!(
        matches!(t.translate(&json!({"type":"agent_settled"})).as_slice(), [ProviderEvent::IncompleteToolCall { recovery }, ProviderEvent::TurnEnd { status: TurnStatus::Failed }] if recovery.phase == PiToolPhase::Arguments)
    );
}

#[test]
fn completed_tool_results_are_not_reclassified_or_replayed_after_stream_failure() {
    let mut translator = PiEventTranslator::default();
    let frames = [
        json!({"type":"tool_execution_start","toolCallId":"write-ok","toolName":"write","args":{"path":"out.txt","content":"ok"}}),
        json!({"type":"tool_execution_end","toolCallId":"write-ok","toolName":"write","result":{"content":"written"},"isError":false}),
    ];
    let events = frames
        .iter()
        .flat_map(|frame| translator.translate(frame))
        .collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event,
                ProviderEvent::ToolResult {
                    is_error: false,
                    ..
                }
            ))
            .count(),
        1
    );

    let failure = translator.fail_with_stream_end(PiStreamEnd::Eof, "provider disconnected");
    assert!(failure.iter().any(|event| matches!(event, ProviderEvent::Error { message } if message.contains("provider disconnected"))));
    assert!(
        !failure
            .iter()
            .any(|event| matches!(event, ProviderEvent::ToolResult { .. }))
    );
    assert!(
        translator.translate(&frames[0]).is_empty(),
        "a confirmed write must not be replayed"
    );
}

#[test]
fn completed_write_call_id_is_deduplicated_across_provider_retry() {
    let mut translator = PiEventTranslator::default();
    let start = json!({
        "type":"tool_execution_start",
        "toolCallId":"write-retry-id",
        "toolName":"write",
        "args":{"path":"out.txt","content":"once"}
    });
    let end = json!({
        "type":"tool_execution_end",
        "toolCallId":"write-retry-id",
        "toolName":"write",
        "result":{"content":"written"},
        "isError":false
    });
    assert_eq!(
        translator
            .translate(&start)
            .iter()
            .filter(|event| matches!(event, ProviderEvent::ToolCall { .. }))
            .count(),
        1
    );
    assert_eq!(
        translator
            .translate(&end)
            .iter()
            .filter(|event| matches!(
                event,
                ProviderEvent::ToolResult {
                    is_error: false,
                    ..
                }
            ))
            .count(),
        1
    );

    assert!(
        translator
            .translate(&json!({"type":"auto_retry_start"}))
            .is_empty()
    );
    let replay = [translator.translate(&start), translator.translate(&end)].concat();
    assert!(
        !replay.iter().any(|event| matches!(
            event,
            ProviderEvent::ToolCall { .. } | ProviderEvent::ToolResult { .. }
        )),
        "a confirmed write must not be emitted again across an upstream retry"
    );
}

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
