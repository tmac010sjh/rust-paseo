//! Safe failure summaries for PRD §5.5. Never persist raw provider text: it may
//! contain headers, URLs, environment values or partial assistant/tool output.
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const METADATA_KEY: &str = "paseo.lastFailure";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum FailureCode {
    IncompleteToolCall,
    ProviderExited,
    ProviderProtocolError,
    ProviderRateLimited,
    ProviderPermissionDenied,
    ProviderQuotaExhausted,
    ProviderTimeout,
    ProviderRequestAborted,
    ProviderStartupFailed,
    ProviderIoError,
    ProviderStreamClosed,
    ProviderEventCommitFailed,
    ProviderPermissionOverflow,
    ProviderTurnFailed,
    WorkerLivenessTimeout,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct WorkerIdle {
    worker_id: String,
    round_id: String,
    last_activity_at_unix_ms: u64,
    waiting_phase: String,
    reason: String,
}

impl WorkerIdle {
    pub(crate) fn new(worker: &str, round: &str, last_activity_at_unix_ms: u64) -> Self {
        Self {
            worker_id: worker.into(),
            round_id: round.into(),
            last_activity_at_unix_ms,
            waiting_phase: "provider_event_stream".into(),
            reason: "provider_idle_timeout".into(),
        }
    }

    fn from_terminal(id: &str, turn_id: Option<&str>, event: &Value) -> Option<Self> {
        if event["code"] != "WORKER_LIVENESS_TIMEOUT" {
            return None;
        }
        // Only a matching daemon-generated timeout may supply context. Never
        // carry the provider's diagnostic string or error text into storage.
        let parsed: Self = serde_json::from_str(event["diagnostic"].as_str()?).ok()?;
        let expected = Self::new(id, turn_id?, parsed.last_activity_at_unix_ms);
        (parsed == expected).then_some(expected)
    }

    pub(crate) fn summary(&self) -> String {
        format!(
            "WORKER_LIVENESS_TIMEOUT: provider idle timeout (workerId={}, roundId={}, lastActivityAtUnixMs={}, waitingPhase={}, reason={})",
            self.worker_id,
            self.round_id,
            self.last_activity_at_unix_ms,
            self.waiting_phase,
            self.reason
        )
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FailureDiagnostic {
    pub agent_id: String,
    pub provider: String,
    pub turn_id: Option<String>,
    pub timestamp: String,
    pub code: FailureCode,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery: Option<paseo_providers::PiToolRecovery>,
    #[serde(flatten)]
    worker_idle: Option<Box<WorkerIdle>>,
}

impl FailureDiagnostic {
    pub(crate) fn from_terminal(
        id: &str,
        provider: &str,
        turn_id: Option<&str>,
        event: &Value,
    ) -> Self {
        // The Pi formatter appends context/partial output. Classify the headline
        // only so a quoted 429 in partial output cannot mask the real failure.
        let raw = event["error"].as_str().unwrap_or("");
        let headline = raw.split(" (stopReason=").next().unwrap_or(raw);
        let lower = headline.to_ascii_lowercase();
        let exit_code = exit_code(&lower);
        let startup = startup_summary(raw);
        let worker_idle = WorkerIdle::from_terminal(id, turn_id, event).map(Box::new);
        // A provider-supplied prose error is never a recovery instruction.
        let recovery = if provider == "pi"
            && event["provider"] == "pi"
            && event["code"] == paseo_providers::PiToolRecovery::CODE
            && event["error"] == paseo_providers::PiToolRecovery::MESSAGE
        {
            event["diagnostic"]
                .as_str()
                .filter(|s| s.trim_start().starts_with('{'))
                .and_then(|s| serde_json::from_str(s).ok())
        } else {
            None
        };
        let code = if recovery.is_some() {
            FailureCode::IncompleteToolCall
        } else if worker_idle.is_some() {
            FailureCode::WorkerLivenessTimeout
        } else if startup.is_some() || lower.starts_with("provider startup failed [") {
            FailureCode::ProviderStartupFailed
        } else if lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|s| s == "429")
            || lower.contains("rate limit")
            || lower.contains("rate_limit")
            || lower.contains("too many requests")
        {
            FailureCode::ProviderRateLimited
        } else if lower.contains("insufficient balance") || lower.contains("insufficient_quota") {
            FailureCode::ProviderQuotaExhausted
        } else if lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|s| s == "403")
            || lower.contains("permission_error")
            || lower.contains("non_agent_workload_not_allowed")
        {
            FailureCode::ProviderPermissionDenied
        } else if exit_code.is_some()
            || lower.contains("exited before")
            || lower.contains("process exited")
            || lower.contains("app-server exited")
        {
            FailureCode::ProviderExited
        } else if lower.contains("timed out")
            || lower.contains("timeout")
            || lower.contains("deadline exceeded")
        {
            FailureCode::ProviderTimeout
        } else if lower.contains("aborted") {
            FailureCode::ProviderRequestAborted
        } else if lower.contains("startup") {
            FailureCode::ProviderStartupFailed
        } else if lower.contains("event could not be committed") {
            FailureCode::ProviderEventCommitFailed
        } else if lower.contains("permission queue overflow") {
            FailureCode::ProviderPermissionOverflow
        } else if lower.contains("stdout closed") || lower.contains("stopped before completing") {
            FailureCode::ProviderStreamClosed
        } else if lower.contains("protocol")
            || lower.contains("frame")
            || lower.contains("invalid pi stream")
            || lower.contains("invalid pi prompt identity")
        {
            FailureCode::ProviderProtocolError
        } else if lower.contains("i/o") || lower.contains("stdin:") || lower.contains("stdout:") {
            FailureCode::ProviderIoError
        } else {
            FailureCode::ProviderTurnFailed
        };
        let sanitized = sanitize_error_detail(headline);
        let message: String = match code {
            FailureCode::IncompleteToolCall => paseo_providers::PiToolRecovery::MESSAGE.into(),
            // Preserve recognized upstream attribution using constants, never
            // raw credentials, cookies, or partial assistant output.
            FailureCode::ProviderRateLimited
                if lower.starts_with("ed api error (429):")
                    && lower.contains("gift_api_limited") =>
            {
                "ed API error (429): gift_api_limited".into()
            }
            FailureCode::ProviderPermissionDenied
                if lower.starts_with("xc api error (403):")
                    && lower.contains("non_agent_workload_not_allowed") =>
            {
                "xc API error (403): non_agent_workload_not_allowed".into()
            }
            FailureCode::ProviderQuotaExhausted
                if lower.starts_with("om api error (403): insufficient balance") =>
            {
                "om API error (403): insufficient balance".into()
            }
            FailureCode::ProviderRateLimited => match &sanitized {
                Some(detail) => format!("Provider rate limited (HTTP 429): {detail}"),
                None => {
                    "Provider rejected the request because of an upstream rate limit (HTTP 429)"
                        .into()
                }
            },
            FailureCode::ProviderPermissionDenied => match &sanitized {
                Some(detail) => format!("Provider denied the request (HTTP 403): {detail}"),
                None => "Provider denied the request (HTTP 403)".into(),
            },
            FailureCode::ProviderQuotaExhausted => match &sanitized {
                Some(detail) => format!("Provider quota or balance exhausted: {detail}"),
                None => {
                    "Provider rejected the request because of insufficient quota or balance".into()
                }
            },
            FailureCode::ProviderExited => {
                "Provider process exited before completing the turn".into()
            }
            FailureCode::ProviderProtocolError => {
                "Provider emitted an invalid or unsupported protocol frame".into()
            }
            FailureCode::WorkerLivenessTimeout => {
                "Worker timed out waiting for provider activity".into()
            }
            FailureCode::ProviderTimeout => match &sanitized {
                Some(detail) => format!("Provider request timed out: {detail}"),
                None => "Provider request timed out".into(),
            },
            FailureCode::ProviderRequestAborted => match &sanitized {
                Some(detail) => format!("Provider aborted the request: {detail}"),
                None => "Provider aborted the request".into(),
            },
            FailureCode::ProviderStartupFailed => {
                "Provider could not start or initialize the session".into()
            }
            FailureCode::ProviderIoError => "Provider process I/O failed".into(),
            FailureCode::ProviderStreamClosed => {
                "Provider stream closed before completing the turn".into()
            }
            FailureCode::ProviderEventCommitFailed => {
                "Provider event could not be committed".into()
            }
            FailureCode::ProviderPermissionOverflow => {
                "Provider pending permission queue exceeded its limit".into()
            }
            FailureCode::ProviderTurnFailed => match &sanitized {
                Some(detail) => format!("Provider turn failed: {detail}"),
                None => "Provider reported a failed turn".into(),
            },
        };
        let exit_code = exit_code.filter(|_| code == FailureCode::ProviderExited);
        Self {
            agent_id: id.into(),
            provider: provider.into(),
            turn_id: turn_id.map(str::to_owned),
            timestamp: crate::dispatch::now(),
            code,
            message: worker_idle
                .as_ref()
                .map(|idle| idle.summary())
                .or(startup)
                .unwrap_or_else(|| match exit_code {
                    Some(code) => format!("{message} (exit code {code})"),
                    None => message,
                }),
            exit_code,
            recovery,
            worker_idle,
        }
    }

    pub(crate) fn summary(&self) -> String {
        if let Some(idle) = &self.worker_idle {
            return idle.summary();
        }
        if self.code == FailureCode::ProviderStartupFailed
            && let Some(message) = startup_summary(&self.message)
        {
            return message;
        }
        let code = serde_json::to_value(self.code).expect("static failure code");
        format!("[{}] {}", code.as_str().expect("string code"), self.message)
    }
}

const MAX_SANITIZED_ERROR_CHARS: usize = 280;

/// Keep actionable upstream error messages visible while redacting credentials,
/// auth headers, cookies, tokens, and API keys.
fn sanitize_error_detail(raw: &str) -> Option<String> {
    let collapsed = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>();
    let tokens: Vec<&str> = collapsed.split_whitespace().collect();
    if tokens.is_empty() {
        return None;
    }
    let mut out: Vec<String> = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens[i];
        let trimmed = tok.trim_matches(|c: char| matches!(c, ',' | ';' | '"' | '\'' | '(' | ')'));
        let lower = trimmed.to_ascii_lowercase();

        // Redact header-style credentials including the header name so raw
        // `Authorization:` / `Cookie:` / `X-Api-Key:` labels never persist.
        if matches!(
            lower.as_str(),
            "authorization:"
                | "proxy-authorization:"
                | "cookie:"
                | "set-cookie:"
                | "x-api-key:"
                | "api-key:"
        ) {
            out.push("[redacted-header]".into());
            i += 1;
            if i < tokens.len() {
                let next_lower = tokens[i]
                    .trim_matches(|c: char| matches!(c, ',' | ';' | '"' | '\''))
                    .to_ascii_lowercase();
                if matches!(next_lower.as_str(), "bearer" | "basic") && i + 1 < tokens.len() {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }

        // Redact standalone `Bearer <token>` / `Basic <token>` pairs.
        if matches!(lower.as_str(), "bearer" | "basic") && i + 1 < tokens.len() {
            out.push(format!("{trimmed} [redacted]"));
            i += 2;
            continue;
        }

        // Redact `key=value` or `key:value` where key looks sensitive.
        if let Some(redacted) = redact_kv_token(tok) {
            out.push(redacted);
            i += 1;
            continue;
        }

        // Redact sensitive URL query params (`?token=...&key=...`).
        if let Some(redacted) = redact_url_query(tok) {
            out.push(redacted);
            i += 1;
            continue;
        }

        // Redact common API key prefixes.
        if is_api_key_like(trimmed) {
            out.push("[redacted]".into());
            i += 1;
            continue;
        }

        out.push(tok.to_owned());
        i += 1;
    }

    let joined = out.join(" ");
    let trimmed = joined.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() <= MAX_SANITIZED_ERROR_CHARS {
        Some(trimmed.to_owned())
    } else {
        let prefix: String = trimmed.chars().take(MAX_SANITIZED_ERROR_CHARS).collect();
        Some(format!("{prefix}..."))
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key
        .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
        .to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "token"
            | "api_key"
            | "apikey"
            | "api-key"
            | "x-api-key"
            | "access_token"
            | "refresh_token"
            | "secret"
            | "client_secret"
            | "password"
            | "passwd"
            | "cookie"
            | "set-cookie"
            | "credential"
            | "credentials"
            | "authorization"
            | "proxy-authorization"
            | "bearer"
    )
}

fn redact_kv_token(tok: &str) -> Option<String> {
    let sep = if let Some(idx) = tok.find('=') {
        Some((idx, '='))
    } else if let Some(idx) = tok.find(':') {
        // Avoid treating `http://...` or `https://...` as a key:value secret.
        if tok[idx..].starts_with("://") {
            None
        } else {
            Some((idx, ':'))
        }
    } else {
        None
    }?;
    let key = &tok[..sep.0];
    if !is_sensitive_key(key) {
        return None;
    }
    let suffix_punct = tok
        .chars()
        .rev()
        .take_while(|c| matches!(c, ';' | ',' | ')' | ']'))
        .collect::<String>();
    let suffix: String = suffix_punct.chars().rev().collect();
    if key.eq_ignore_ascii_case("authorization") || key.eq_ignore_ascii_case("proxy-authorization")
    {
        Some(format!("[redacted-header]{suffix}"))
    } else {
        Some(format!("{key}{}[redacted]{suffix}", sep.1))
    }
}

fn redact_url_query(tok: &str) -> Option<String> {
    let (base, query) = tok.split_once('?')?;
    let mut changed = false;
    let parts: Vec<String> = query
        .split('&')
        .map(|pair| {
            if let Some((k, _)) = pair.split_once('=')
                && is_sensitive_key(k)
            {
                changed = true;
                format!("{k}=[redacted]")
            } else {
                pair.to_owned()
            }
        })
        .collect();
    changed.then(|| format!("{base}?{}", parts.join("&")))
}

fn is_api_key_like(tok: &str) -> bool {
    let prefixes = [
        "sk-", "pk-", "rk-", "ghp_", "gho_", "ghu_", "xoxb-", "xoxp-", "AIza",
    ];
    prefixes
        .iter()
        .any(|p| tok.starts_with(p) && tok.len() >= p.len() + 8)
}

// Accept exactly the daemon-generated shape, then reconstruct it from a fixed
// category and parsed UUID. A prefix match alone could persist injected secrets.
fn startup_summary(raw: &str) -> Option<String> {
    let hint = crate::provider_runs::startup::FD_LIMIT_HINT;
    let (raw, suffix) = match raw.strip_suffix(hint) {
        Some(message) => (message, hint),
        None => (raw, ""),
    };
    let body = raw
        .strip_prefix("Provider startup failed [")?
        .strip_suffix(']')?;
    let (category, id) = body.split_once("; correlation_id=")?;
    if (category == "resource_exhausted") != (suffix == hint) {
        return None;
    }
    if !matches!(
        category,
        "resource_exhausted"
            | "spawn_failed"
            | "exited"
            | "killed"
            | "terminated"
            | "timeout"
            | "protocol"
            | "rate_limit"
            | "network"
            | "io"
            | "stopped"
            | "preparation"
    ) {
        return None;
    }
    let id = uuid::Uuid::parse_str(id).ok()?;
    Some(format!(
        "Provider startup failed [{category}; correlation_id={id}]{suffix}"
    ))
}

// Parse only the runtime's known exit-code formats, never arbitrary numbers
// from a provider payload. No original text is returned or stored.
fn exit_code(message: &str) -> Option<i32> {
    // The compact form shares its prefix with ProviderError::EarlyExit.
    // A non-numeric token ("before") must fall through to the full format.
    if let Some(rest) = message.strip_prefix("pi exited ")
        && let Some(token) = rest.split_whitespace().next()
        && let Ok(code) = token.parse::<u8>()
    {
        return Some(i32::from(code));
    }
    for prefix in [
        "exited with code ",
        "exited before completing its response (code ",
        "process exited (",
        "app-server exited (",
    ] {
        if let Some((_, suffix)) = message.split_once(prefix) {
            let suffix = suffix.strip_prefix("some(").unwrap_or(suffix);
            let digits = suffix
                .trim_start_matches('-')
                .bytes()
                .take_while(u8::is_ascii_digit)
                .count();
            let end = digits + usize::from(suffix.starts_with('-'));
            if digits > 0 {
                return suffix.get(..end)?.parse().ok();
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pi_exit_formats_preserve_the_observed_code_without_copying_details() {
        for (raw, code) in [
            (
                paseo_providers::ProviderError::EarlyExit(Some(23)).to_string(),
                Some(23),
            ),
            (
                paseo_providers::ProviderError::EarlyExit(None).to_string(),
                None,
            ),
            ("Pi exited 137 while running read".to_owned(), Some(137)),
        ] {
            let failure = FailureDiagnostic::from_terminal(
                "agent",
                "pi",
                Some("turn"),
                &json!({"error":format!("{raw} secret")}),
            );
            assert_eq!(failure.code, FailureCode::ProviderExited);
            assert_eq!(failure.exit_code, code, "{raw}");
            assert!(!json!(failure).to_string().contains("secret"));
        }
    }

    #[test]
    fn tool_recovery_requires_a_closed_pi_diagnostic() {
        use paseo_providers::PiToolRecovery;
        let diagnostic = json!({"phase":"arguments","streamEnd":"eof","stopReason":"error"});
        let event = json!({"provider":"pi","code":PiToolRecovery::CODE,"error":PiToolRecovery::MESSAGE,"diagnostic":diagnostic.to_string()});
        let classify = |provider: &str, event: &Value| {
            FailureDiagnostic::from_terminal("agent", provider, Some("turn"), event)
        };
        assert!(classify("pi", &event).recovery.is_some());
        assert!(classify("codex", &event).recovery.is_none());
        for (key, value) in [
            ("provider", json!("codex")), ("code", Value::Null), ("error", json!("fake")),
            ("diagnostic", json!(json!({"phase":"arguments","streamEnd":"eof"}).to_string())),
            ("diagnostic", json!(json!(["arguments","eof","error"]).to_string())),
            ("diagnostic", json!(json!({"phase":"arguments","streamEnd":"eof","stopReason":"error","raw":"PRIVATE"}).to_string())),
        ] {
            let mut altered = event.clone();
            altered[key] = value;
            let failure = classify("pi", &altered);
            assert!(failure.recovery.is_none());
            assert!(!json!(failure).to_string().contains("PRIVATE"));
        }
    }

    #[test]
    fn worker_idle_context_is_bound_to_the_turn_and_never_copies_provider_text() {
        let idle = WorkerIdle::new("agent", "round", 123);
        let classify = |payload: Value| {
            FailureDiagnostic::from_terminal(
                "agent",
                "pi",
                Some("round"),
                &json!({"code":"WORKER_LIVENESS_TIMEOUT", "error":"timeout secret exited with code 23", "diagnostic":payload.to_string()}),
            )
        };
        let valid = classify(json!(idle));
        assert_eq!(valid.code, FailureCode::WorkerLivenessTimeout);
        assert_eq!(valid.summary(), idle.summary());
        assert_eq!(json!(valid)["lastActivityAtUnixMs"], 123);
        assert!(valid.exit_code.is_none());
        for key in ["workerId", "roundId", "waitingPhase", "reason", "extra"] {
            let mut forged = json!(idle);
            forged[key] = json!("secret");
            let failure = classify(forged);
            assert_ne!(failure.code, FailureCode::WorkerLivenessTimeout);
            assert!(!json!(failure).to_string().contains("secret"));
        }
    }

    #[test]
    fn startup_correlation_survives_without_accepting_untrusted_suffixes() {
        let safe = "Provider startup failed [timeout; correlation_id=00000000-0000-4000-8000-000000000001]";
        let failure =
            FailureDiagnostic::from_terminal("agent", "pi", Some("turn"), &json!({"error":safe}));
        assert_eq!(failure.code, FailureCode::ProviderStartupFailed);
        assert_eq!(failure.summary(), safe);
        for category in ["killed", "terminated", "rate_limit", "network"] {
            let signal = safe.replace("timeout", category);
            assert_eq!(startup_summary(&signal).as_deref(), Some(signal.as_str()));
        }
        let hint = crate::provider_runs::startup::FD_LIMIT_HINT;
        let exhausted = safe.replace("timeout", "resource_exhausted");
        let message = format!("{exhausted}{hint}");
        let failure = FailureDiagnostic::from_terminal(
            "agent",
            "pi",
            Some("turn"),
            &json!({"error":message}),
        );
        assert_eq!(failure.code, FailureCode::ProviderStartupFailed);
        assert_eq!(failure.summary(), message);
        for unsafe_text in [
            exhausted,
            format!("{safe}{hint}"),
            format!("{message} secret"),
            format!("{safe} secret"),
            safe.replace("timeout;", "secret;"),
            safe.replace("000000000001]", "000000000001; secret]"),
        ] {
            assert!(startup_summary(&unsafe_text).is_none());
            let failure = FailureDiagnostic::from_terminal(
                "agent",
                "pi",
                None,
                &json!({"error":unsafe_text}),
            );
            assert!(!serde_json::to_string(&failure).unwrap().contains("secret"));
        }
    }

    #[test]
    fn failure_classification_preserves_safe_error_details_and_redacts_secrets() {
        for (raw, expected) in [
            (
                "xc API error (403): permission_error secret",
                FailureCode::ProviderPermissionDenied,
            ),
            (
                "om API error (403): insufficient balance secret",
                FailureCode::ProviderQuotaExhausted,
            ),
            (
                "ed API error (429): gift_api_limited secret (stopReason=error, model=secret)",
                FailureCode::ProviderRateLimited,
            ),
            (
                "xc API error (403): non_agent_workload_not_allowed secret",
                FailureCode::ProviderPermissionDenied,
            ),
            (
                "HTTP 429 Authorization: Bearer secret-bearer-val",
                FailureCode::ProviderRateLimited,
            ),
            (
                "invalid Pi JSONL frame: password=secret",
                FailureCode::ProviderProtocolError,
            ),
            (
                "Pi request timed out token=secret",
                FailureCode::ProviderTimeout,
            ),
            (
                "provider turn idle deadline exceeded",
                FailureCode::ProviderTimeout,
            ),
            (
                "Request aborted cookie=secret",
                FailureCode::ProviderRequestAborted,
            ),
            (
                "upstream 502 bad gateway sk-1234567890abcdef (stopReason=error, partial=\"429 rate limit secret\")",
                FailureCode::ProviderTurnFailed,
            ),
            (
                "Claude process exited (Some(23))",
                FailureCode::ProviderExited,
            ),
        ] {
            let diagnostic = FailureDiagnostic::from_terminal(
                "agent",
                "pi",
                Some("turn"),
                &json!({"error":raw}),
            );
            assert_eq!(diagnostic.code, expected);
            let serialized = serde_json::to_string(&diagnostic).unwrap();
            assert!(!serialized.contains("secret-bearer-val"), "{serialized}");
            assert!(!serialized.contains("sk-1234567890abcdef"), "{serialized}");
            assert!(!serialized.contains("Authorization:"), "{serialized}");
            assert!(
                !serialized.contains("429 rate limit secret"),
                "{serialized}"
            );
        }

        let turn_failed = FailureDiagnostic::from_terminal(
            "agent",
            "codex",
            Some("turn"),
            &json!({"error": "upstream 502 bad gateway: response_incomplete"}),
        );
        assert_eq!(turn_failed.code, FailureCode::ProviderTurnFailed);
        assert!(
            turn_failed
                .message
                .contains("upstream 502 bad gateway: response_incomplete")
        );
        assert!(
            !turn_failed
                .message
                .contains("untrusted error text was omitted")
        );

        let idle_timeout = FailureDiagnostic::from_terminal(
            "agent",
            "codex",
            Some("turn"),
            &json!({"error": "provider turn idle deadline exceeded"}),
        );
        assert_eq!(idle_timeout.code, FailureCode::ProviderTimeout);
        assert!(
            idle_timeout
                .message
                .contains("provider turn idle deadline exceeded")
        );
    }
}

#[cfg(test)]
#[path = "failure_detail_tests.rs"]
mod failure_detail_tests;
