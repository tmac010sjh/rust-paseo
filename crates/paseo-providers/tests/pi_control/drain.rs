use super::*;
use paseo_providers::startup::StartupCategory;
use std::path::PathBuf;

#[tokio::test(flavor = "current_thread")]
async fn in_flight_rewind_failure_drains_queued_commands_without_sending_them() {
    for close in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let config = SessionConfig::new(root, root, "");
        let provider = PiProvider::new(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/pi_rewind_drain.py"
            ),
            config.clone(),
            ProviderLimits {
                event_capacity: 4,
                ..Default::default()
            },
        )
        .unwrap();
        timeout(Duration::from_secs(20), async {
            let mut session = provider.open_session(config).await.unwrap();
            let control = session.control();
            let expected = if close { ProviderError::TaskStopped } else {
                ProviderError::Protocol("Pi rewind was not confirmed; outcome unknown".into())
            };
            let (in_flight, extension) = tokio::join!(control.rewind_conversation("sent"), async {
                let pending = root.join("pending");
                let extension = loop {
                    if let Ok(path) = fs::read_to_string(&pending) && !path.is_empty() {
                        break PathBuf::from(path);
                    }
                    sleep(Duration::from_millis(5)).await;
                };
                assert!(extension.is_file());
                // On this single-thread runtime, each send enters the four-slot
                // queue before the last future can release or stop the actor.
                let (send, history, rewind, inspect, ()) = tokio::join!(biased;
                    control.send("unsent"),
                    control.read_prompt_history(),
                    control.rewind_conversation("unsent"),
                    control.inspect(),
                    async {
                        if close { control.close(); } else { fs::write(root.join("release"), []).unwrap(); }
                    }
                );
                assert_eq!(send.err(), Some(expected.clone()));
                assert_eq!(history.unwrap_err(), expected);
                assert_eq!(rewind.unwrap_err(), expected);
                assert_eq!(inspect.unwrap_err(), expected);
                extension
            });
            assert_eq!(in_flight.unwrap_err(), expected);
            let exit = session.close().await.unwrap();
            assert_eq!(exit.status, TurnStatus::Failed);
            let diagnostic = session.startup_failure(&ProviderError::Timeout);
            assert_eq!(diagnostic.category, if close { StartupCategory::Timeout } else { StartupCategory::Protocol });
            assert_eq!(diagnostic.exit_code, exit.exit_code);
            assert_eq!(control.rewind_conversation("retry").await, Err(ProviderError::TaskStopped));
            assert_eq!(fs::read_to_string(root.join("received")).unwrap(), "get_state open-state\nprompt rpc-1\n");
            assert!(!extension.exists());
            #[cfg(target_os = "linux")]
            assert!(!std::path::Path::new(&format!("/proc/{}", session.pid())).exists());
        }).await.unwrap();
    }
}
