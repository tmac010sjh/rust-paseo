use super::*;
use crate::PiToolPhase;
use serde_json::json;

#[test]
fn fragments_never_manufacture_calls_or_repeat_execution_results() {
    let mut t = PiEventTranslator::default();
    let delta = |event: Value| json!({"type":"message_update","assistantMessageEvent":event});
    let message =
        |parts: Value| json!({"type":"message_end","message":{"role":"assistant","content":parts}});
    let tool =
        |args: Value| delta(json!({"type":"toolcall_delta","id":"c","name":"read","delta":args}));
    let result = json!({"type":"message_end","message":{"role":"toolResult","toolCallId":"c","toolName":"read","content":["ok"]}});
    for frame in [
        json!({"type":"message_start","message":{"role":"user"}}),
        delta(json!({"type":"text_delta","delta":""})),
        delta(json!({"type":"toolcall_end","id":"c"})),
        message(json!([{"type":"toolCall"},{"type":"unknown"}])),
        json!({"type":"message_end","message":{"role":"assistant"}}),
        json!({"type":"message_end","message":{"role":"toolResult"}}),
        json!({"type":"tool_execution_start"}),
        json!({"type":"tool_execution_update"}),
        json!({"type":"tool_execution_update","toolCallId":"c"}),
        json!({"type":"tool_execution_end"}),
        json!({"type":"tool_execution_end","toolCallId":"c","toolName":"read"}),
        json!({"type":"auto_retry_end","success":true}),
        tool(json!("not-json}")),
        tool(json!("x".repeat(1024 * 1024))),
        result.clone(),
        message(json!([{"type":"toolCall","id":"pending","name":"read"}])),
    ] {
        assert!(t.translate(&frame).is_empty());
    }
    let call = message(json!([{"type":"toolCall","id":"c","name":"read","arguments":"{}"}]));
    assert_eq!(
        t.translate(&call),
        [ProviderEvent::ToolCall {
            call_id: "c".into(),
            name: "read".into(),
            arguments: json!("{}")
        }]
    );
    assert!(t.translate(&tool(json!({}))).is_empty());
    assert_eq!(
        t.translate(&result),
        [ProviderEvent::ToolResult {
            call_id: "c".into(),
            name: "read".into(),
            result: json!({"content":["ok"]}),
            is_error: false
        }]
    );
    for frame in [call, result, tool(json!({}))] {
        assert!(t.translate(&frame).is_empty());
    }
    assert!(matches!(
        t.fail("cut (stopReason=erro)").as_slice(),
        [
            ProviderEvent::IncompleteToolCall {
                recovery: PiToolRecovery {
                    phase: PiToolPhase::Arguments,
                    stop_reason: PiStopReason::Error,
                    ..
                }
            },
            ProviderEvent::TurnEnd {
                status: TurnStatus::Failed
            }
        ]
    ));
}

#[test]
fn only_the_exact_unfinished_tool_diagnostic_authorizes_recovery() {
    let prefix = "OpenAI Responses stream completed with an unfinished tool call: ";
    for tail in ["a (id", " (id)", "a ()", "a (id) suffix"] {
        let mut t = PiEventTranslator::default();
        let text = format!("{prefix}{tail}");
        assert_eq!(
            t.fail(&text),
            [
                ProviderEvent::Error { message: text },
                ProviderEvent::TurnEnd {
                    status: TurnStatus::Failed
                }
            ]
        );
    }
    let mut t = PiEventTranslator::default();
    let error = format!("{prefix}a (id)");
    assert!(matches!(
        t.fail(error).first(),
        Some(ProviderEvent::IncompleteToolCall {
            recovery: PiToolRecovery {
                phase: PiToolPhase::ToolCallCompletion,
                ..
            }
        })
    ));
    for (provider, model) in [("", "id"), ("fixture", "")] {
        assert_eq!(
            format_pi_error(&json!({"provider":provider,"model":model})),
            "Pi turn failed"
        );
    }
    let text = "x".repeat(499);
    let actual = format_pi_error(&json!({"content":[{"type":"text","text":format!("{text}🌏")}]}));
    assert_eq!(
        actual,
        format!(r#"Pi turn failed (partial="{text}\ud83c")"#)
    );
}

#[test]
fn runtime_error_precedence_and_length_cutoff_emit_a_single_terminal() {
    let end = ProviderEvent::TurnEnd {
        status: TurnStatus::Failed,
    };
    for (frame, message) in [
        (
            json!({"type":"error", "message":"first", "error":"later"}),
            "first",
        ),
        (
            json!({"type":"error", "message":1, "error":"fallback"}),
            "fallback",
        ),
        (json!({"type":"error"}), "Pi runtime error"),
    ] {
        let mut t = PiEventTranslator::default();
        assert_eq!(
            t.translate(&frame),
            [
                ProviderEvent::Error {
                    message: message.into()
                },
                end.clone()
            ]
        );
        assert!(t.translate(&frame).is_empty());
        assert!(t.cancel().is_empty());
        assert_eq!(t.status(), Some(TurnStatus::Failed));
    }
    let mut t = PiEventTranslator::default();
    let message = json!({"role":"assistant", "stopReason":"length", "content":[{"type":"toolCall","id":"cut","name":"read"}]});
    assert!(
        t.translate(&json!({"type":"message_end", "message":message}))
            .is_empty()
    );
    assert_eq!(
        t.translate(&json!({"type":"agent_end", "messages":[message]})),
        [
            ProviderEvent::IncompleteToolCall {
                recovery: PiToolRecovery {
                    phase: PiToolPhase::Arguments,
                    stream_end: PiStreamEnd::TerminalEvent,
                    stop_reason: PiStopReason::Length
                }
            },
            end
        ]
    );
    assert!(t.translate(&json!({"type":"agent_settled"})).is_empty());
}
