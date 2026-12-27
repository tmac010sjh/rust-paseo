use paseo_providers::{
    AgentProvider, PiMode, PiProvider, ProviderError, ProviderEvent, ProviderLimits, SessionConfig,
    TurnStatus,
};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn serialized_history_and_rejected_abort_preserve_the_active_turn() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let binary = dir.join("offline");
    fs::write(&binary, include_bytes!("fixtures/pi_control.py")).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let config = SessionConfig::new(dir, dir, "");
    let provider = PiProvider::new(
        binary,
        config.clone(),
        ProviderLimits {
            event_capacity: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut wrong = config.clone();
    wrong.mode = PiMode::Json;
    assert!(
        matches!(provider.open_session(wrong).await,Err(ProviderError::Config(s)) if s=="persistent sessions require RPC mode")
    );
    let cycle = async {
        let mut session = provider.open_session(config).await.unwrap();
        let pid = session.pid();
        let control = session.control();
        assert_eq!(session.runtime_info().model, None);
        assert!(
            matches!(session.resume_config(),Err(ProviderError::Config(s)) if s=="session has no persistence file")
        );
        assert!(
            matches!(session.describe_persistence(),Err(ProviderError::Config(s)) if s=="session has no persistence file")
        );
        assert_eq!(
            control.read_prompt_history().await,
            Err(ProviderError::Config(
                "Pi has no persistent identity".into()
            ))
        );
        let other = control.clone();
        let inspect = tokio::spawn(async move { other.inspect().await });
        while !dir.join("pending").exists() {
            sleep(Duration::from_millis(5)).await;
        }
        let busy = || ProviderError::Rpc("Pi session is busy".into());
        assert_eq!(control.read_prompt_history().await, Err(busy()));
        assert_eq!(control.rewind_conversation("p").await, Err(busy()));
        assert!(
            matches!(control.inspect().await,Err(ProviderError::Rpc(s)) if s=="Pi control queue is full")
        );
        fs::write(dir.join("resume"), []).unwrap();
        inspect.await.unwrap().unwrap();
        assert_eq!(session.runtime_info().model, None);
        let mut turn = session.send("first").await.unwrap();
        turn.wait_started().await.unwrap();
        assert!(turn.prompt_identity().borrow().is_none());
        assert_eq!(
            session.runtime_info().thinking_option_id.as_deref(),
            Some("low")
        );
        assert_eq!(control.read_prompt_history().await, Err(busy()));
        assert_eq!(control.rewind_conversation("p").await, Err(busy()));
        assert!(
            matches!(session.send("other").await,Err(ProviderError::Rpc(s)) if s=="Pi session already has an active turn")
        );
        assert_eq!(
            session.interrupt().await,
            Err(ProviderError::Rpc("still running".into()))
        );
        session.steer("continue").await.unwrap();
        assert_eq!(
            turn.recv().await,
            Some(ProviderEvent::TurnEnd {
                status: TurnStatus::Completed
            })
        );
        assert_eq!(turn.recv().await, None);
        assert_eq!(
            fs::read_to_string(dir.join("commands")).unwrap(),
            "get_state\nget_state\nprompt\nclear_queue\nabort\nsteer\n"
        );
        assert_eq!(session.close().await.unwrap().status, TurnStatus::Canceled);
        assert_eq!(
            control.read_prompt_history().await,
            Err(ProviderError::TaskStopped)
        );
        #[cfg(target_os = "linux")]
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    };
    timeout(Duration::from_secs(20), cycle)
        .await
        .expect("Pi control cycle did not terminate");
}

#[test]
fn reject_zero_limits_before_launch() {
    let home = tempfile::tempdir().unwrap();
    let config = SessionConfig::new(home.path(), home.path(), "");
    let invalid: [fn(&mut ProviderLimits); 5] = [
        |l| l.max_frame_bytes = 0,
        |l| l.event_capacity = 0,
        |l| l.request_timeout = Duration::ZERO,
        |l| l.turn_idle_timeout = Duration::ZERO,
        |l| l.shutdown_grace = Duration::ZERO,
    ];
    for change in invalid {
        let mut limits = ProviderLimits::default();
        change(&mut limits);
        assert!(
            matches!(PiProvider::new("offline",config.clone(),limits),Err(ProviderError::Config(s)) if s=="limits and timeouts must be positive")
        );
    }
}

#[path = "pi_control/correlation.rs"]
mod correlation;

#[path = "pi_control/identity.rs"]
mod identity;

#[path = "pi_control/drain.rs"]
mod drain;

#[path = "pi_control/handshake.rs"]
mod handshake;
