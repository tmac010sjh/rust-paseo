//! Regression replay for Pi upstream retry and terminal error lifecycle bugs.
use super::*;
use serde_json::json;

#[test]
fn exhausted_rate_limit_survives_agent_end_without_message_error() {
    let mut translator = PiEventTranslator::default();
    let error = "xc API error (429): {\"code\":\"gift_api_limited\",\"message\":\"The account's request frequency limit has been reached.\",\"type\":\"rate_limit_error\"}";

    assert!(
        translator
            .translate(&json!({"type":"auto_retry_end", "success":false, "finalError":error}))
            .is_empty()
    );
    assert!(
        translator
            .translate(&json!({"type":"agent_end", "willRetry":false, "messages":[{
                "role":"assistant", "stopReason":"error", "content":[]
            }]}))
            .is_empty()
    );
    assert_eq!(
        translator.translate(&json!({"type":"agent_settled"})),
        vec![
            ProviderEvent::Error {
                message: error.into()
            },
            ProviderEvent::TurnEnd {
                status: TurnStatus::Failed
            },
        ]
    );
    assert_eq!(translator.status(), Some(TurnStatus::Failed));
}

#[test]
fn retry_start_discards_previous_attempt_error_before_success() {
    let mut translator = PiEventTranslator::default();
    assert!(
        translator
            .translate(
                &json!({"type":"auto_retry_end", "success":false, "finalError":"transient 429"})
            )
            .is_empty()
    );
    assert!(
        translator
            .translate(&json!({"type":"agent_end", "willRetry":true, "messages":[]}))
            .is_empty()
    );
    assert!(
        translator
            .translate(&json!({"type":"auto_retry_start", "attempt":2}))
            .is_empty()
    );
    assert!(
        translator
            .translate(&json!({"type":"agent_end", "willRetry":false, "messages":[{
                "role":"assistant", "stopReason":"stop", "content":[]
            }]}))
            .is_empty()
    );
    assert_eq!(
        translator.translate(&json!({"type":"agent_settled"})),
        vec![ProviderEvent::TurnEnd {
            status: TurnStatus::Completed
        }]
    );
}

#[test]
fn upstream_http_failures_preserve_retry_and_terminal_boundaries() {
    for status in [429, 502, 503] {
        let mut translator = PiEventTranslator::default();
        let error = format!("provider returned HTTP {status}: upstream detail");

        // Intermediate attempts remain invisible to callers and must not settle
        // the user turn, even when several retries are announced.
        for attempt in 1..=3 {
            assert!(
                translator
                    .translate(
                        &json!({"type":"auto_retry_end", "success":false, "finalError":error})
                    )
                    .is_empty()
            );
            assert!(
                translator
                    .translate(&json!({"type":"agent_end", "willRetry":true, "messages":[]}))
                    .is_empty()
            );
            assert!(
                translator
                    .translate(&json!({"type":"auto_retry_start", "attempt":attempt + 1}))
                    .is_empty()
            );
            assert_eq!(translator.status(), None);
        }

        // The final attempt is not retryable. Its exact upstream error survives
        // empty agent_end and is emitted once at settlement, not replaced by a
        // generic gateway/turn error.
        assert!(
            translator
                .translate(&json!({"type":"auto_retry_end", "success":false, "finalError":error}))
                .is_empty()
        );
        assert!(
            translator
                .translate(&json!({"type":"agent_end", "willRetry":false, "messages":[]}))
                .is_empty()
        );
        assert_eq!(
            translator.translate(&json!({"type":"agent_settled"})),
            vec![
                ProviderEvent::Error {
                    message: error.clone()
                },
                ProviderEvent::TurnEnd {
                    status: TurnStatus::Failed
                },
            ]
        );
        assert!(
            translator
                .translate(&json!({"type":"agent_settled"}))
                .is_empty()
        );
    }
}

#[test]
fn oracle_db_retries_then_gateway_denial_fail_only_at_settlement() {
    let mut translator = PiEventTranslator::default();
    for attempt in 1..=8 {
        let message = json!({"role":"assistant", "content":[], "stopReason":"error",
            "provider":"xc", "model":"gpt-6.1-sol",
            "errorMessage":"xc API error (503): {\"message\":\"Service temporarily unavailable\",\"type\":\"api_error\"}"});
        for frame in [
            json!({"type":"message_start", "message":{"role":"assistant"}}),
            json!({"type":"message_end", "message":message}),
            json!({"type":"agent_end", "willRetry":true, "messages":[message]}),
            json!({"type":"auto_retry_start", "attempt":attempt}),
        ] {
            assert!(translator.translate(&frame).is_empty());
            assert_eq!(translator.status(), None);
        }
    }
    let error = "xc API error (403): {\"code\":\"non_agent_workload_not_allowed\",\"type\":\"permission_error\"}";
    let message = json!({"role":"assistant", "content":[], "stopReason":"error",
        "provider":"xc", "model":"gpt-6.1-sol", "errorMessage":error});
    assert!(
        translator
            .translate(&json!({"type":"message_end", "message":message}))
            .is_empty()
    );
    assert!(
        translator
            .translate(&json!({"type":"agent_end", "willRetry":false, "messages":[message]}))
            .is_empty()
    );
    let settled = json!({"type":"agent_settled"});
    assert_eq!(
        translator.translate(&settled),
        vec![
            ProviderEvent::Error {
                message: format!("{error} (stopReason=error, model=xc/gpt-6.1-sol)")
            },
            ProviderEvent::TurnEnd {
                status: TurnStatus::Failed
            },
        ]
    );
    assert_eq!(translator.status(), Some(TurnStatus::Failed));
    assert!(translator.translate(&settled).is_empty());
    assert!(translator.fail("late process exit").is_empty());
}
