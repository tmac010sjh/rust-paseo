//! Launch validation must finish before a child can touch the caller's state.
use paseo_providers::{
    PiLaunch, ProviderError, SessionConfig,
    contract::{ProviderError as NativeError, ProviderKind, ResumeHandle, SessionSpec},
};
use std::{fs, os::unix::fs::MetadataExt, time::Duration};

#[test]
fn invalid_or_already_compatible_model_settings_are_never_replaced() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let path = dir.join(".pi/agent/models.json");
    let mut config = SessionConfig::new(dir, dir, "");
    config.model = Some("card/deepseek-v4.1-flash".into());
    let launch = |cfg: &SessionConfig| PiLaunch::build(dir.join("offline"), cfg);
    let reject = |cfg: &SessionConfig, reason: &str| {
        assert!(matches!(launch(cfg),Err(ProviderError::Config(s)) if s==reason))
    };
    for (cwd, home) in [
        (std::path::Path::new("relative"), dir),
        (dir, std::path::Path::new("relative")),
    ] {
        reject(
            &SessionConfig::new(cwd, home, ""),
            "cwd and home must be absolute paths",
        );
    }
    config.thinking = Some("unexpected".into());
    reject(&config, "unsupported thinking level");
    assert!(!dir.join(".pi").exists());
    config.thinking = None;
    fs::create_dir_all(&path).unwrap();
    reject(&config, "cannot read Pi model configuration");
    fs::remove_dir(&path).unwrap();
    for invalid in [
        "{",
        "[]",
        r#"{"providers":null}"#,
        r#"{"providers":{"card":[]}}"#,
        r#"{"providers":{"card":{"modelOverrides":false}}}"#,
        r#"{"providers":{"card":{"modelOverrides":{"deepseek-v4.1-flash":{"compat":[]}}}}}"#,
    ] {
        fs::write(&path, invalid).unwrap();
        let inode = path.metadata().unwrap().ino();
        reject(&config, "invalid Pi model configuration");
        assert_eq!(path.metadata().unwrap().ino(), inode);
        assert_eq!(fs::read_to_string(&path).unwrap(), invalid);
    }
    fs::write(&path, b"{}").unwrap();
    launch(&config).unwrap();
    let inode = path.metadata().unwrap().ino();
    let bytes = fs::read(&path).unwrap();
    launch(&config).unwrap();
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(path.metadata().unwrap().ino(), inode);
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
}

#[test]
fn native_resume_must_belong_to_the_same_launch_and_exclude_fresh_identity() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut spec = SessionSpec::new(ProviderKind::Claude, dir.join("offline"), dir);
    let handle = ResumeHandle {
        provider: spec.provider,
        cwd: dir.into(),
        native_id: "native".into(),
    };
    let changes: [fn(&mut SessionSpec); 4] = [
        |s| s.queue_capacity = 0,
        |s| s.max_frame_bytes = 0,
        |s| s.request_timeout = Duration::ZERO,
        |s| s.turn_idle_timeout = Duration::ZERO,
    ];
    let reject = |s: &SessionSpec, reason: &str| {
        assert!(matches!(s.validate(),Err(NativeError::Protocol(msg)) if msg==reason))
    };
    for change in changes {
        let mut invalid = spec.clone();
        change(&mut invalid);
        reject(
            &invalid,
            "queue/frame limits and request/turn idle timeouts must be positive",
        );
    }
    for h in [
        ResumeHandle {
            provider: ProviderKind::Codex,
            ..handle.clone()
        },
        ResumeHandle {
            native_id: String::new(),
            ..handle.clone()
        },
        ResumeHandle {
            native_id: "a".repeat(1025),
            ..handle.clone()
        },
        ResumeHandle {
            cwd: dir.join("other"),
            ..handle.clone()
        },
    ] {
        spec.resume = Some(h);
        reject(&spec, "resume provider/native ID/cwd mismatch");
    }
    spec.resume = Some(handle);
    spec.validate().unwrap();
    let reason = "fresh session requires an exclusive canonical Claude UUID";
    spec.fresh_session_id = Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".into());
    reject(&spec, reason);
    spec.resume = None;
    spec.validate().unwrap();
    spec.provider = ProviderKind::Codex;
    reject(&spec, reason);
    spec.provider = ProviderKind::Claude;
    spec.fresh_session_id = spec.fresh_session_id.map(|s| s.to_uppercase());
    reject(&spec, reason);
    assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
}

#[cfg(target_os = "linux")]
#[path = "launch_contract/catalog_stop.rs"]
mod catalog_stop;

#[path = "launch_contract/startup_evidence.rs"]
mod startup_evidence;

#[cfg(target_os = "linux")]
#[path = "launch_contract/agy_discovery.rs"]
mod agy_discovery;
