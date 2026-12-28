use super::*;
use serde_json::json;

fn diagnostic(raw: &str) -> FailureDiagnostic {
    FailureDiagnostic::from_terminal("agent", "pi", Some("turn"), &json!({"error":raw}))
}

#[test]
fn upstream_aliases_keep_their_failure_category_and_discard_partial_turns() {
    use FailureCode::*;
    for (headlines, code, summary) in [
        (
            &[
                "rate limit",
                "rate_limit",
                "Too many requests",
                "ed API error (429): slow",
            ][..],
            ProviderRateLimited,
            "Provider rate limited (HTTP 429): ",
        ),
        (
            &["permission_error", "non_agent_workload_not_allowed"][..],
            ProviderPermissionDenied,
            "Provider denied the request (HTTP 403): ",
        ),
        (
            &["insufficient_quota"][..],
            ProviderQuotaExhausted,
            "Provider quota or balance exhausted: ",
        ),
        (
            &["timeout"][..],
            ProviderTimeout,
            "Provider request timed out: ",
        ),
        (
            &["aborted"][..],
            ProviderRequestAborted,
            "Provider aborted the request: ",
        ),
    ] {
        for headline in headlines {
            let d = diagnostic(&format!(
                "{headline} (stopReason=error) partial 429 exited with code 3"
            ));
            assert_eq!(d.code, code);
            assert_eq!(d.message, format!("{summary}{headline}"));
            assert_eq!(d.exit_code, None);
            assert!(d.recovery.is_none());
            assert_eq!(
                d.summary(),
                format!(
                    "[{}] {summary}{headline}",
                    serde_json::to_value(code).unwrap().as_str().unwrap()
                )
            );
        }
    }
}

#[test]
fn process_and_commit_errors_use_fixed_text_without_ambiguous_exit_codes() {
    use FailureCode::*;
    for (headlines, code, message) in [
        (
            &["process exited (signal)", "app-server exited (none)"][..],
            ProviderExited,
            "Provider process exited before completing the turn",
        ),
        (
            &["startup"][..],
            ProviderStartupFailed,
            "Provider could not start or initialize the session",
        ),
        (
            &["event could not be committed"][..],
            ProviderEventCommitFailed,
            "Provider event could not be committed",
        ),
        (
            &["permission queue overflow"][..],
            ProviderPermissionOverflow,
            "Provider pending permission queue exceeded its limit",
        ),
        (
            &["stopped before completing"][..],
            ProviderStreamClosed,
            "Provider stream closed before completing the turn",
        ),
        (
            &["invalid pi stream", "invalid pi prompt identity"][..],
            ProviderProtocolError,
            "Provider emitted an invalid or unsupported protocol frame",
        ),
        (
            &["I/O", "stdin:", "stdout:"][..],
            ProviderIoError,
            "Provider process I/O failed",
        ),
    ] {
        for headline in headlines {
            let d = diagnostic(&format!("{headline} local detail 17"));
            assert_eq!(d.code, code);
            assert_eq!(d.exit_code, None);
            assert_eq!(d.message, message);
            assert!(d.summary().ends_with(message));
            assert!(!serde_json::to_string(&d).unwrap().contains("local detail"));
        }
    }
    assert_eq!(exit_code("pi exited "), None);
    assert_eq!(
        diagnostic("\t\n").message,
        "Provider reported a failed turn"
    );
}

#[test]
fn mixed_query_and_header_details_survive_only_in_redacted_form() {
    for (raw, public) in [
        (
            "https://example.invalid/run?flag&mode=fast&access_token=sample&x=1",
            "https://example.invalid/run?flag&mode=fast&access_token=[redacted]&x=1",
        ),
        (
            "https://example.invalid/file unchanged?flag",
            "https://example.invalid/file unchanged?flag",
        ),
        (
            "Authorization=sample; Proxy-Authorization:sample,",
            "[redacted-header]; [redacted-header],",
        ),
        (
            "Basic sample Bearer sample",
            "Basic [redacted] Bearer [redacted]",
        ),
        (
            "api-key: sample next Set-Cookie:",
            "[redacted-header] next [redacted-header]",
        ),
        ("request Authorization: Basic", "request [redacted-header]"),
        ("end Bearer", "end Bearer"),
        (
            "-hint=ok _local=ok token=sample)",
            "-hint=ok _local=ok token=[redacted])",
        ),
    ] {
        let d = diagnostic(raw);
        assert_eq!(d.code, FailureCode::ProviderTurnFailed);
        assert_eq!(
            d.summary(),
            format!("[PROVIDER_TURN_FAILED] Provider turn failed: {public}")
        );
        assert!(!serde_json::to_string(&d).unwrap().contains("sample"));
    }
}
