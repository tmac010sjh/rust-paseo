//! Diagnostic replay for bug-20261216-f033f1; production translation logic is unchanged.
use super::*;
use serde_json::json;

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
