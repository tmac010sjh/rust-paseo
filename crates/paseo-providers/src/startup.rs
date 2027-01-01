//! Bounded startup evidence. Raw provider text never crosses the logging boundary.
use serde::Serialize;
use std::{
    collections::VecDeque,
    os::unix::process::ExitStatusExt,
    process::ExitStatus,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    task::JoinHandle,
};

pub const STDERR_CAPTURE_BYTES: usize = 8192;
pub const STDERR_LOG_BYTES: usize = 2048;
/// Guardian stderr control record: its payload is an errno, never raw error text.
pub const SUPERVISED_EXEC_ERROR_PREFIX: &str = "paseo-supervisor-exec-error:";

pub(crate) enum HandshakeVerdict {
    Publish,
    Exited,
    Cancelled,
    TimedOut,
}

/// A buffered success frame is not proof of a live persistent peer. Only the
/// actor may consume its child's status. Keep it for diagnostics and cleanup.
pub(crate) fn handshake_verdict(
    child: &mut tokio::process::Child,
    status: &mut Option<ExitStatus>,
    deadline: tokio::time::Instant,
    cancelled: impl FnOnce() -> bool,
) -> std::io::Result<HandshakeVerdict> {
    #[cfg(all(test, target_os = "linux"))]
    crate::session::verdict::after_parse();
    if status.is_none() {
        *status = child.try_wait()?;
    }
    Ok(if status.is_some() {
        HandshakeVerdict::Exited
    } else if cancelled() {
        HandshakeVerdict::Cancelled
    } else if tokio::time::Instant::now() >= deadline {
        HandshakeVerdict::TimedOut
    } else {
        HandshakeVerdict::Publish
    })
}

/// Report shell-compatible signal exit values for both guardians and direct children.
pub(crate) fn exit_status_code(status: ExitStatus) -> Option<i32> {
    status
        .code()
        .or_else(|| status.signal().map(|signal| 128 + signal))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupStage {
    StartupQueue,
    Spawn,
    Handshake,
    FirstTurn,
    Preparation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupCategory {
    SpawnFailed,
    ResourceExhausted,
    Exited,
    Killed,
    Terminated,
    Timeout,
    Protocol,
    RateLimit,
    Network,
    Io,
    Stopped,
    Preparation,
}
impl StartupCategory {
    /// Classify only a negative protocol reply, never stderr or a decoder error.
    /// Keep scanning bounded and check both word boundaries (including a byte
    /// just outside the window), so a larger status number is not a 429.
    pub fn rejection(message: &str) -> Self {
        let prefix = message[..message.floor_char_boundary(2048)].to_ascii_lowercase();
        let word = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
        let has = |marker: &str| {
            prefix.match_indices(marker).any(|(index, _)| {
                (index == 0 || !word(&prefix.as_bytes()[index - 1]))
                    && !message
                        .as_bytes()
                        .get(index + marker.len())
                        .is_some_and(word)
            })
        };
        if [
            "http 429",
            "rpc error 429",
            "status 429",
            "status: 429",
            "status code 429",
            "too many requests",
            "rate_limit",
            "rate_limit_exceeded",
            "rate limit",
            "rate limited",
        ]
        .into_iter()
        .any(has)
        {
            Self::RateLimit
        } else if [
            "econnrefused",
            "econnreset",
            "enotfound",
            "enetunreach",
            "ehostunreach",
            "connection refused",
            "connection reset",
            "network unreachable",
            "network error",
            "dns resolution",
            "dns lookup",
            "failed to fetch",
            "fetch failed",
        ]
        .into_iter()
        .any(has)
        {
            Self::Network
        } else {
            Self::Protocol
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::SpawnFailed => "spawn_failed",
            Self::ResourceExhausted => "resource_exhausted",
            Self::Exited => "exited",
            Self::Killed => "killed",
            Self::Terminated => "terminated",
            Self::Timeout => "timeout",
            Self::Protocol => "protocol",
            Self::RateLimit => "rate_limit",
            Self::Network => "network",
            Self::Io => "io",
            Self::Stopped => "stopped",
            Self::Preparation => "preparation",
        }
    }
}

/// Only sanitized evidence is stored here. No executable, argv, env or prompt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, thiserror::Error)]
#[error("provider startup {category:?} at {stage:?}: {cause}")]
pub struct StartupFailure {
    pub category: StartupCategory,
    pub stage: StartupStage,
    pub cause: String,
    pub exit_code: Option<i32>,
    pub stderr: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_context: Option<String>,
    /// Monotonic time spent waiting for the failing startup phase.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
}
impl StartupFailure {
    pub fn new(category: StartupCategory, stage: StartupStage, cause: &str) -> Self {
        Self {
            category,
            stage,
            cause: sanitize(cause, 512),
            exit_code: None,
            stderr: String::new(),
            resource_context: None,
            elapsed_ms: None,
        }
    }
    pub fn with_elapsed(mut self, elapsed: std::time::Duration) -> Self {
        self.elapsed_ms = Some(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
        self
    }
    pub fn with_evidence(mut self, code: Option<i32>, stderr: String) -> Self {
        self.exit_code = code.or(self.exit_code);
        // Cleanup may itself yield a nonzero guardian exit (e.g. 143). Preserve
        // the originating category instead of reclassifying a protocol failure.
        self.stderr = stderr;
        self
    }

    pub(crate) fn is_fd_exhaustion(error: &std::io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(libc::EMFILE) | Some(libc::ENFILE)
        )
    }

    pub fn spawn(error: &std::io::Error) -> Self {
        // ErrorKind/errno are useful even when an I/O error embeds a private path.
        let mut cause = format!("{:?} (os error {:?})", error.kind(), error.raw_os_error());
        let category = if Self::is_fd_exhaustion(error) {
            // getrlimit needs no new FD and still works at EMFILE. Never include
            // executable paths, arguments, environment or arbitrary OS text.
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: limit points to a valid writable rlimit structure.
            if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0 {
                use std::fmt::Write;
                let _ = write!(
                    cause,
                    "; fd_exhaustion nofile_soft={} nofile_hard={}",
                    limit.rlim_cur, limit.rlim_max
                );
            }
            StartupCategory::ResourceExhausted
        } else {
            StartupCategory::SpawnFailed
        };
        Self {
            category,
            stage: StartupStage::Spawn,
            cause,
            exit_code: None,
            stderr: String::new(),
            resource_context: None,
            elapsed_ms: None,
        }
    }
    pub fn pi(error: &crate::ProviderError, stage: StartupStage) -> Self {
        use crate::ProviderError as E;
        let category = match error {
            E::Startup(failure) => return *failure.clone(),
            E::Timeout => StartupCategory::Timeout,
            E::EarlyExit(code) => return Self::exited(*code, stage),
            E::Io(_) => StartupCategory::Io,
            E::TaskStopped => StartupCategory::Stopped,
            E::Config(_) => StartupCategory::Preparation,
            E::Rpc(message)
                if matches!(stage, StartupStage::Handshake | StartupStage::FirstTurn) =>
            {
                StartupCategory::rejection(message)
            }
            _ => StartupCategory::Protocol,
        };
        Self::new(category, stage, &error.to_string())
    }

    /// Only for a leader observed to exit before teardown starts. Signals
    /// collected during teardown are evidence, not the original failure.
    pub(crate) fn exited(code: Option<i32>, stage: StartupStage) -> Self {
        let (category, cause) = match code {
            Some(137) => (
                StartupCategory::Killed,
                "provider process killed by SIGKILL; possible resource pressure",
            ),
            Some(143) => (
                StartupCategory::Terminated,
                "provider process terminated by SIGTERM",
            ),
            _ => (
                StartupCategory::Exited,
                "provider process exited before completing response",
            ),
        };
        let mut failure = Self::new(category, stage, cause);
        failure.exit_code = code;
        failure
    }
    pub fn codec(error: &crate::CodecError, stage: StartupStage) -> Self {
        use crate::CodecError as E;
        let category = match error {
            E::Io(error) if stage == StartupStage::Spawn => return Self::spawn(error),
            E::Timeout(_) => StartupCategory::Timeout,
            E::Io(_) => StartupCategory::Io,
            E::Closed => StartupCategory::Exited,
            E::TurnRejected(category) => *category,
            _ => StartupCategory::Protocol,
        };
        Self::new(category, stage, &error.to_string())
    }
}

/// Default deny: keep only diagnostic vocabulary, never arbitrary identifiers,
/// paths, URLs, numbers, JSON values or long credential-like tokens. A credential
/// label discards the remainder of its line (including separated Bearer values).
/// This deliberately sacrifices detail rather than guessing every secret format.
pub fn sanitize(input: &str, limit: usize) -> String {
    const WORDS: &[&str] = &[
        "error",
        "failed",
        "failure",
        "cannot",
        "could",
        "not",
        "found",
        "no",
        "such",
        "file",
        "or",
        "directory",
        "permission",
        "denied",
        "invalid",
        "json",
        "frame",
        "protocol",
        "provider",
        "process",
        "exited",
        "killed",
        "terminated",
        "by",
        "possible",
        "before",
        "completing",
        "response",
        "code",
        "stdout",
        "stdin",
        "stderr",
        "closed",
        "unexpectedly",
        "session",
        "identity",
        "persistence",
        "handshake",
        "request",
        "timed",
        "out",
        "deadline",
        "exceeded",
        "module",
        "load",
        "loading",
        "extension",
        "import",
        "syntax",
        "unexpected",
        "token",
        "connection",
        "refused",
        "reset",
        "broken",
        "pipe",
        "executable",
        "format",
        "exec",
        "argument",
        "arguments",
        "option",
        "unknown",
        "unrecognized",
        "timeout",
        "startup",
        "queue",
        "admission",
        "capacity",
        "wait",
        "sigkill",
        "sigterm",
        "resource",
        "pressure",
        "signal",
        "termination",
        "configuration",
        "initialization",
        "first",
        "turn",
        "accepted",
        "task",
        "stopped",
        "pi",
        "claude",
        "codex",
        "antigravity",
        "opencode",
        "rpc",
        "command",
        "rejected",
        "native",
        "state",
        "missing",
        "unsupported",
        "resource",
        "temporarily",
        "unavailable",
        "limit",
        "too",
        "large",
        "memory",
        "allocated",
        "space",
        "device",
        "operation",
        "interrupted",
        "os",
        "io",
    ];
    let mut output = String::new();
    let mut hidden = false;
    for line in input.lines() {
        for token in line.split_whitespace() {
            let word = token
                .trim_matches(|c: char| !c.is_ascii_alphabetic())
                .to_ascii_lowercase();
            // Labels and flags may include punctuation/JSON quoting. Values on
            // this line must never be reconsidered as diagnostic vocabulary.
            let lower = token.to_ascii_lowercase();
            if [
                "authorization",
                "bearer",
                "password",
                "passwd",
                "cookie",
                "secret",
                "api_key",
                "api-key",
                "apikey",
                "access_key",
                "token",
                "private",
                "credential",
            ]
            .iter()
            .any(|label| lower.contains(label))
            {
                if !hidden {
                    push_word(&mut output, "[redacted]", limit);
                }
                hidden = true;
                break;
            }
            let known = token.len() <= 24
                && token.chars().all(|c| {
                    c.is_ascii_alphabetic()
                        || matches!(c, ':' | ',' | '.' | ';' | '(' | ')' | '\'' | '"')
                })
                && WORDS.contains(&word.as_str());
            if known {
                push_word(&mut output, &word, limit);
                hidden = false;
            } else if !hidden {
                push_word(&mut output, "[redacted]", limit);
                hidden = true;
            }
            if output.len() >= limit {
                return output;
            }
        }
    }
    output
}
fn push_word(output: &mut String, word: &str, limit: usize) {
    let separator = usize::from(!output.is_empty());
    if output.len() + separator + word.len() <= limit {
        if separator != 0 {
            output.push(' ');
        }
        output.push_str(word);
    }
}

#[derive(Clone, Default)]
pub(crate) struct StderrCapture(Arc<Mutex<StderrTail>>);
#[derive(Default)]
struct StderrTail {
    bytes: VecDeque<u8>,
    partial_line: bool,
}
impl StderrCapture {
    pub fn drain(reader: impl AsyncRead + Unpin + Send + 'static) -> (Self, JoinHandle<()>) {
        let capture = Self::default();
        let sink = capture.clone();
        let task = tokio::spawn(async move {
            let mut reader = reader;
            let mut buffer = [0; 4096];
            while let Ok(n) = reader.read(&mut buffer).await {
                if n == 0 {
                    break;
                }
                sink.append(&buffer[..n]);
            }
        });
        (capture, task)
    }
    pub(crate) fn append(&self, bytes: &[u8]) {
        let mut tail = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for byte in bytes {
            if tail.bytes.len() == STDERR_CAPTURE_BYTES {
                tail.partial_line = tail.bytes.pop_front() != Some(b'\n');
            }
            tail.bytes.push_back(*byte);
        }
    }
    pub fn supervised_spawn_failure(&self) -> Option<StartupFailure> {
        let tail = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let bytes: Vec<_> = tail.bytes.iter().copied().collect();
        String::from_utf8_lossy(&bytes).lines().find_map(|line| {
            let errno: i32 = line
                .strip_prefix(SUPERVISED_EXEC_ERROR_PREFIX)?
                .parse()
                .ok()?;
            (1..=4095)
                .contains(&errno)
                .then(|| StartupFailure::spawn(&std::io::Error::from_raw_os_error(errno)))
        })
    }

    pub fn snapshot(&self) -> String {
        let tail = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let bytes: Vec<_> = tail.bytes.iter().copied().collect();
        // A truncated first line may have lost its credential label. Discard it
        // entirely rather than interpreting an orphaned value as diagnostics.
        let start = if tail.partial_line {
            bytes
                .iter()
                .position(|b| *b == b'\n')
                .map_or(bytes.len(), |i| i + 1)
        } else {
            0
        };
        sanitize(&String::from_utf8_lossy(&bytes[start..]), STDERR_LOG_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_explicit_upstream_replies_classify_startup_refusals() {
        use StartupCategory::{Network, Protocol, RateLimit};
        for (message, expected) in [
            ("HTTP 429: token=CANARY", RateLimit),
            ("Codex turn/start RPC error 429: CANARY", RateLimit),
            ("rate_limit_exceeded", RateLimit),
            ("Too Many Requests", RateLimit),
            ("connect ECONNREFUSED token=CANARY", Network),
            ("DNS lookup failed", Network),
            ("request 429", Protocol),
            ("HTTP 4290", Protocol),
            ("nonHTTP 429", Protocol),
            ("not_econnrefused", Protocol),
            ("connection", Protocol),
        ] {
            let failure = StartupFailure::pi(
                &crate::ProviderError::Rpc(message.into()),
                StartupStage::Handshake,
            );
            assert_eq!(failure.category, expected, "{message}");
            assert!(!failure.cause.contains("CANARY"));
        }
        let failure = StartupFailure::codec(
            &crate::CodecError::Protocol("invalid frame: HTTP 429".into()),
            StartupStage::Handshake,
        )
        .with_evidence(Some(143), "connection refused".into());
        assert_eq!(failure.category, Protocol);
        let split = format!("{} HTTP 4290", " ".repeat(2039));
        assert_eq!(StartupCategory::rejection(&split), Protocol);
    }

    #[test]
    fn signalled_children_use_shell_compatible_exit_codes() {
        let killed = ExitStatus::from_raw(libc::SIGKILL);
        let terminated = ExitStatus::from_raw(libc::SIGTERM);
        assert_eq!(exit_status_code(killed), Some(137));
        assert_eq!(exit_status_code(terminated), Some(143));
    }

    #[test]
    fn file_descriptor_exhaustion_is_classified_consistently() {
        for errno in [libc::EMFILE, libc::ENFILE] {
            let error = std::io::Error::from_raw_os_error(errno);
            assert!(StartupFailure::is_fd_exhaustion(&error));
            let failure = StartupFailure::spawn(&error);
            assert_eq!(failure.category, StartupCategory::ResourceExhausted);
            assert_eq!(failure.stage, StartupStage::Spawn);
            assert!(failure.cause.contains(&format!("Some({errno})")));

            let capture = StderrCapture::default();
            capture.append(format!("paseo-supervisor-exec-error:{errno}\n").as_bytes());
            let supervised = capture.supervised_spawn_failure().unwrap();
            assert_eq!(supervised.category, failure.category);
            assert_eq!(supervised.stage, failure.stage);
            assert_eq!(supervised.cause, failure.cause);

            let converted = crate::ProviderError::from(error);
            let crate::ProviderError::Startup(converted) = converted else {
                panic!("descriptor exhaustion lost typed startup failure");
            };
            assert_eq!(converted.category, StartupCategory::ResourceExhausted);
            assert_eq!(converted.stage, StartupStage::Preparation);
        }
        for errno in [libc::ENOENT, libc::ENOMEM] {
            let failure = StartupFailure::spawn(&std::io::Error::from_raw_os_error(errno));
            assert_eq!(failure.category, StartupCategory::SpawnFailed);
        }
    }

    #[test]
    fn teardown_exit_code_does_not_replace_the_original_failure_category() {
        for category in [
            StartupCategory::Protocol,
            StartupCategory::Io,
            StartupCategory::Timeout,
        ] {
            let failure = StartupFailure::new(category, StartupStage::Handshake, "invalid json")
                .with_evidence(Some(143), "error".into());
            assert_eq!(failure.category, category);
            assert_eq!(failure.exit_code, Some(143));
            assert_eq!(failure.stderr, "error");
        }
    }

    #[test]
    fn missing_identity_keeps_a_useful_safe_cause() {
        let failure = StartupFailure::pi(
            &crate::ProviderError::Config("Pi has no session identity".into()),
            StartupStage::Preparation,
        );
        assert_eq!(failure.category, StartupCategory::Preparation);
        assert_eq!(failure.stage, StartupStage::Preparation);
        assert!(failure.cause.contains("no session identity"));
    }

    #[test]
    fn credential_labels_hide_values_even_when_they_are_diagnostic_words() {
        for input in [
            "error token: permission denied",
            "error {\"token\": \"permission denied\"}",
            "error {\"apiKey\": \"permission denied\"}",
            "error AWS_ACCESS_KEY_ID: permission denied",
            "error Authorization: Bearer permission denied",
        ] {
            assert_eq!(sanitize(input, STDERR_LOG_BYTES), "error [redacted]");
        }
    }

    #[test]
    fn guardian_exec_evidence_accepts_only_a_bounded_os_number() {
        let capture = StderrCapture::default();
        capture.append(b"paseo-supervisor-exec-error:/CANARY_PRIVATE/path\npaseo-supervisor-exec-error:-1\npaseo-supervisor-exec-error:99999\n");
        assert!(capture.supervised_spawn_failure().is_none());
        capture.append(b"paseo-supervisor-exec-error:2\n");
        let failure = capture.supervised_spawn_failure().unwrap();
        assert_eq!(failure.category, StartupCategory::SpawnFailed);
        assert_eq!(failure.stage, StartupStage::Spawn);
        assert!(failure.cause.contains("NotFound"));
        assert!(failure.cause.contains("Some(2)"));
        assert!(!failure.cause.contains("CANARY"));
    }

    #[test]
    fn truncated_credential_line_is_discarded_even_when_value_looks_like_diagnostic_words() {
        let capture = StderrCapture::default();
        capture.append(b"password=");
        capture.append(&b"error ".repeat(STDERR_CAPTURE_BYTES));
        assert!(capture.snapshot().is_empty());
        capture.append(b"\nmodule not found\n");
        assert_eq!(capture.snapshot(), "module not found");
    }

    #[test]
    fn stderr_is_bounded_and_unknown_text_credentials_and_controls_are_hidden() {
        let capture = StderrCapture::default();
        capture.append(&vec![b'x'; STDERR_CAPTURE_BYTES * 4]);
        capture.append(b"\nerror: module not found /private/path\nAuthorization: Bearer CANARY_SECRET\n{\"password\": \"CANARY_PASSWORD\"}\nhttps://u:CANARY_URL@example.com\n\x1b[31mCANARY_ESCAPE\n");
        assert_eq!(capture.0.lock().unwrap().bytes.len(), STDERR_CAPTURE_BYTES);
        let text = capture.snapshot();
        assert!(text.contains("error module not found"), "{text}");
        assert!(text.len() <= STDERR_LOG_BYTES);
        assert!(!text.contains("CANARY"));
        assert!(!text.contains("/private"));
        assert!(!text.contains('\x1b'));
        assert!(sanitize(&"error ".repeat(4000), STDERR_LOG_BYTES).len() <= STDERR_LOG_BYTES);
    }
}
