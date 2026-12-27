//! The peer remains alive after closing only the command pipe. A write failure
//! must not turn into an apparent early process exit during teardown.
use paseo_providers::{
    AgentProvider, PiProvider, ProviderError, SessionConfig, TurnStatus,
    startup::{StartupCategory, StartupStage},
};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};

#[tokio::test]
async fn prompt_and_control_writes_preserve_the_original_io_failure() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let binary = dir.join("closed-pipe");
    fs::write(&binary,r#"#!/bin/sh
read -r request || exit 2
exec 0<&-
printf '\n\r\n%s\n' '{"type":"response","id":"open-state","success":true,"data":{"sessionId":"offline"}}'
exec /bin/sleep 30
"#).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = SessionConfig::new(dir, dir, "never replay");
    config.session_file = Some(dir.join("offline.jsonl"));
    let provider = PiProvider::new(binary, config.clone(), Default::default()).unwrap();
    let cycle = async {
        for method in ["send", "inspect", "interrupt", "rewind"] {
            let mut session = provider.open_session(config.clone()).await.unwrap();
            let pid = session.pid();
            let control = session.control();
            let handle = session.describe_persistence().unwrap();
            let resume = SessionConfig::from_resume(&handle, dir).unwrap();
            assert_eq!(resume.session_file, config.session_file);
            assert!(resume.thinking.is_none() && resume.model.is_none());
            assert!(session.resume_config().unwrap().prompt.is_empty());
            assert_eq!(
                session.startup_failure(&ProviderError::Timeout).category,
                StartupCategory::Timeout
            );
            let result = match method {
                "send" => session.send("go").await.map(drop),
                "inspect" => session.inspect().await.map(drop),
                "interrupt" => session.interrupt().await,
                _ => control.rewind_conversation("target").await.map(drop),
            };
            assert!(
                matches!(result, Err(ProviderError::Io(_))),
                "{method}: {result:?}"
            );
            let exit = session.close().await.unwrap();
            assert_eq!(exit.status, TurnStatus::Failed);
            assert_eq!(session.close().await.unwrap().status, exit.status);
            let failure = session.startup_failure(&ProviderError::Timeout);
            assert_eq!(failure.category, StartupCategory::Io);
            assert_eq!(failure.stage, StartupStage::FirstTurn);
            assert_eq!(failure.exit_code, exit.exit_code);
            assert!(matches!(
                control.send("again").await,
                Err(ProviderError::TaskStopped)
            ));
            assert_eq!(
                control.steer("again").await,
                Err(ProviderError::TaskStopped)
            );
            assert_eq!(
                control.rewind_conversation("again").await,
                Err(ProviderError::TaskStopped)
            );
            assert!(!dir.join("offline.jsonl").exists());
            #[cfg(target_os = "linux")]
            assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
        }
    };
    tokio::time::timeout(Duration::from_secs(20), cycle)
        .await
        .expect("pipe failure did not settle");
}
