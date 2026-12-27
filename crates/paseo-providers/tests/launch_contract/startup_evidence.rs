//! Preserve the first observed failure when a session is stopped or reaped.
use paseo_providers::{
    CodecError, ProviderError,
    startup::{StartupCategory as Category, StartupFailure, StartupStage as Stage, sanitize},
};
use std::{io::Write, os::unix::net::UnixStream, time::Duration};

#[test]
fn a_missing_launch_and_a_broken_pipe_keep_different_causes_through_teardown() {
    let home = tempfile::tempdir().unwrap();
    let error = std::process::Command::new(home.path().join("missing-peer"))
        .env_clear()
        .current_dir(home.path())
        .spawn()
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    let spawn = StartupFailure::codec(&CodecError::Io(error), Stage::Spawn);
    assert_eq!(spawn.category, Category::SpawnFailed);
    assert_eq!(spawn.stage, Stage::Spawn);
    assert!(!spawn.cause.contains("missing-peer"));

    let (mut writer, reader) = UnixStream::pair().unwrap();
    drop(reader);
    let error = writer.write_all(b"{}\n").unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    let native = StartupFailure::codec(&CodecError::Io(error), Stage::Handshake);
    let pi = StartupFailure::pi(
        &writer.write_all(b"{}\n").unwrap_err().into(),
        Stage::FirstTurn,
    );
    for (failure, stage) in [(native, Stage::Handshake), (pi, Stage::FirstTurn)] {
        let original = failure
            .with_elapsed(Duration::from_millis(17))
            .with_evidence(Some(143), "terminated".into());
        let nested = ProviderError::Startup(Box::new(original.clone()));
        let reported = StartupFailure::pi(&nested, Stage::Preparation);
        assert_eq!(reported, original);
        assert_eq!(reported.stage, stage);
        assert_eq!(reported.category, Category::Io);
        assert_eq!(reported.exit_code, Some(143));
        assert_eq!(reported.elapsed_ms, Some(17));
    }
}

#[test]
fn rejection_classification_checks_both_boundaries_even_at_the_capture_limit() {
    let at_limit = format!("{}HTTP 429", " ".repeat(2040));
    for (message, category) in [
        (at_limit.clone(), Category::RateLimit),
        (format!("{at_limit}0"), Category::Protocol),
        (format!(" {at_limit}"), Category::Protocol),
        (
            format!("{}界 HTTP 429", " ".repeat(2047)),
            Category::Protocol,
        ),
        (
            "xHTTP 429 rate_limit_suffix DNS lookup".into(),
            Category::Network,
        ),
        ("network error, RATE LIMITED".into(), Category::RateLimit),
    ] {
        let reply = ProviderError::Rpc(message);
        let pi = StartupFailure::pi(&reply, Stage::Handshake);
        assert_eq!(pi.category, category);
        assert_eq!(
            StartupFailure::pi(&reply, Stage::Preparation).category,
            Category::Protocol
        );
        let native = StartupFailure::codec(&CodecError::TurnRejected(category), Stage::FirstTurn);
        assert_eq!(native.category, category);
        assert_eq!(native.stage, Stage::FirstTurn);
    }
    assert_eq!(
        StartupFailure::codec(&CodecError::Closed, Stage::Handshake).category,
        Category::Exited
    );
    assert_eq!(sanitize("error failed", 5), "error");
    assert_eq!(sanitize("error failed", 11), "error");
    assert_eq!(sanitize("error failed", 12), "error failed");
}

#[test]
fn diagnostic_labels_agree_with_the_serialized_failure() {
    use Category::*;
    for (kind, label) in [
        (SpawnFailed, "spawn_failed"),
        (ResourceExhausted, "resource_exhausted"),
        (Exited, "exited"),
        (Killed, "killed"),
        (Terminated, "terminated"),
        (Timeout, "timeout"),
        (Protocol, "protocol"),
        (RateLimit, "rate_limit"),
        (Network, "network"),
        (Io, "io"),
        (Stopped, "stopped"),
        (Preparation, "preparation"),
    ] {
        let failure = StartupFailure::new(kind, Stage::FirstTurn, "error /offline/peer");
        let data = serde_json::to_value(&failure).unwrap();
        assert_eq!(data["category"], label);
        assert_eq!(failure.category.as_str(), label);
        assert_eq!(data["cause"], "error [redacted]");
    }
}
