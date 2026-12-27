use super::*;
use paseo_providers::{
    ProcessSupervisor,
    startup::{StartupCategory, StartupStage},
};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

#[tokio::test]
async fn supervised_pi_distinguishes_exec_failure_from_eof_during_handshake() {
    for case in ["missing", "exit", "closed-stdout"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut config = SessionConfig::new(root, root, "not sent");
        config.env.insert("EXIT_CASE".into(), case.into());
        config.supervisor = Some(ProcessSupervisor {
            executable: "/usr/bin/python3".into(),
            args: vec![
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/codex_launcher.py"
                )
                .into(),
                "one argument".into(),
            ],
        });
        let executable = if case == "missing" {
            root.join("absent offline peer")
        } else {
            PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/pi_handshake_exit.py"
            ))
        };
        let provider = PiProvider::new(
            executable.clone(),
            config.clone(),
            ProviderLimits {
                request_timeout: Duration::from_secs(10),
                shutdown_grace: Duration::from_secs(2),
                ..Default::default()
            },
        )
        .unwrap();
        let result = timeout(Duration::from_secs(20), provider.open_session(config))
            .await
            .unwrap();
        let Err(ProviderError::Startup(failure)) = result else {
            panic!("{case}: expected structured launch evidence")
        };
        assert!(failure.elapsed_ms.is_some());
        assert!(failure.stderr.is_empty());
        let evidence = serde_json::to_string(&failure).unwrap();
        assert!(!evidence.contains(root.to_str().unwrap()));
        assert!(!evidence.contains("not sent"));
        let wire = root.join("received");
        if case == "missing" {
            assert_eq!(failure.stage, StartupStage::Spawn);
            assert_eq!(failure.category, StartupCategory::SpawnFailed);
            assert_eq!(
                failure.cause,
                format!("NotFound (os error Some({}))", libc::ENOENT)
            );
            assert_eq!(failure.exit_code, None);
            assert!(!wire.exists());
        } else {
            assert_eq!(failure.stage, StartupStage::Handshake);
            assert_eq!(failure.category, StartupCategory::Exited);
            assert_eq!(
                failure.exit_code,
                Some(if case == "exit" { 31 } else { 23 })
            );
            assert_eq!(fs::read_to_string(wire).unwrap(), "get_state open-state\n");
        }
        let receipt: Value =
            serde_json::from_slice(&fs::read(root.join("launch.json")).unwrap()).unwrap();
        let args = &receipt["args"];
        let extension = Path::new(args[7].as_str().unwrap());
        assert_eq!(
            *args,
            json!([
                "one argument",
                "--",
                executable,
                "--mode",
                "rpc",
                "--no-session",
                "--extension",
                extension
            ])
        );
        assert_eq!(extension.extension().unwrap(), "mjs");
        assert!(!extension.try_exists().unwrap());
        #[cfg(target_os = "linux")]
        {
            let pid = receipt["pid"].as_u64().unwrap();
            assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        }
    }
}
