use super::*;
use std::time::Duration;
use std::{fs, os::unix::fs::PermissionsExt};

#[test]
fn reject_invalid_limits_and_noncanonical_model_tables() {
    let new = || SessionSpec::new(ProviderKind::Antigravity, "offline", "/offline");
    for kind in 0..4 {
        let mut s = new();
        let mut l = ProviderLimits::default();
        match kind {
            0 => s.provider = ProviderKind::Claude,
            1 => s.args.push("bad".into()),
            2 => l.max_frame_bytes = 0,
            _ => l.request_timeout = Duration::ZERO,
        }
        assert!(
            matches!(AntigravityCatalog::new(s,l),Err(ProviderError::Config(msg)) if msg=="invalid Antigravity discovery configuration")
        );
    }
    for id in [String::new(), "_bad".into(), "a".repeat(1025)] {
        let bytes = serde_json::to_vec(&[id]).unwrap();
        assert_eq!(
            parse_models(&bytes).unwrap_err(),
            invalid("invalid or duplicate model ID")
        );
    }
    assert_eq!(
        parse_models("abc\n".repeat(4097).as_bytes()).unwrap_err(),
        invalid("too many models")
    );
    let models = parse_models(b"Models:\nID Name\n--- ===\na-b Alpha\n").unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "a-b");
    assert_eq!(models[0].metadata["name"], "Alpha");
}

#[tokio::test]
async fn help_streams_have_individual_and_joint_limits_and_failures_are_cached() {
    for (program, reason) in [
        (
            "echo --print",
            "executable does not advertise print stream formats",
        ),
        (
            "echo --input-format",
            "executable does not advertise print stream formats",
        ),
        (
            "echo --input-format --output-format",
            "executable does not advertise print stream formats",
        ),
        ("printf '%065d' 0 >&2", "help exceeds limit"),
        (
            "printf '%033d' 0; printf '%032d' 0 >&2",
            "combined help exceeds limit",
        ),
        ("printf '\\377' >&2", "help is not UTF-8"),
    ] {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path();
        let binary = dir.join("offline");
        fs::write(
            &binary,
            format!("#!/bin/sh\necho $$ >> pids\n[ \"$1\" = --help ] || exit 32\n{program}\n"),
        )
        .unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let mut spec = SessionSpec::new(ProviderKind::Antigravity, &binary, dir);
        spec.env.insert("HOME".into(), dir.to_str().unwrap().into());
        let catalog = AntigravityCatalog::new(
            spec,
            ProviderLimits {
                max_frame_bytes: 64,
                ..Default::default()
            },
        )
        .unwrap();
        let (a, b) = tokio::join!(catalog.available(), catalog.available());
        for result in [a, b, catalog.available().await] {
            assert_eq!(result, Err(invalid(reason)));
        }
        let pid = fs::read_to_string(dir.join("pids"))
            .unwrap()
            .trim()
            .parse::<u32>()
            .unwrap();
        #[cfg(target_os = "linux")]
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }
}
