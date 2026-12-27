use super::support::{Peer, next, ready};
use paseo_providers::contract::*;
use serde_json::json;
use std::{fs, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn malformed_native_fields_fail_once_without_control_rpc_or_replay() {
    for (field, reason) in [
        ("text_delta", "invalid text_delta"),
        ("thinking_delta", "invalid thinking_delta extension"),
        ("tool_info", "missing tool name"),
        ("conversation_id", "conversation_id must be a string"),
        ("num_turns", "invalid cumulative num_turns"),
        ("denied_actions", "invalid denied_actions"),
    ] {
        timeout(Duration::from_secs(15), async {
            let peer = Peer::new(ProviderKind::Antigravity, "invalid_field");
            let mut session = peer.spawn().await;
            let handle = ready(&mut session).await;
            assert_eq!(handle.native_id, "agy-native");
            session.send(Command::Interrupt).await.unwrap();
            assert_eq!(
                session.read_prompt_history().await,
                Err(PromptHistoryFailure::Unsupported)
            );
            assert_eq!(
                session.rewind_conversation("old").await,
                Err(RewindFailure::NotApplied)
            );
            assert!(!peer.file("inputs.jsonl").exists());
            session
                .send(Command::Send {
                    turn_id: "turn".into(),
                    text: field.into(),
                })
                .await
                .unwrap();
            let error = format!("protocol: Antigravity: {reason}");
            assert_eq!(
                next(&mut session).await,
                Event::SessionFailed {
                    message: error.clone()
                }
            );
            let finished = next(&mut session).await;
            let exit = session.close().await.unwrap();
            assert!(exit.processes_reaped);
            assert_eq!(exit.error, Some(error));
            assert_eq!(exit.pending_count, 0);
            assert_eq!(
                finished,
                Event::TurnFinished {
                    turn_id: "turn".into(),
                    outcome: TurnOutcome::Failed {
                        message: format!("Antigravity process exited ({:?})", exit.code)
                    }
                }
            );
            assert!(session.events.recv().await.is_none());
            assert_eq!(session.latest_persistence(), Some(handle));
            assert!(matches!(
                session
                    .send(Command::Send {
                        turn_id: "retry".into(),
                        text: "retry".into()
                    })
                    .await,
                Err(ProviderError::Closed)
            ));
            let input = fs::read_to_string(peer.file("inputs.jsonl")).unwrap();
            assert_eq!(input.lines().count(), 1);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&input).unwrap(),
                json!({"event":"user","message":{"content":field}})
            );
            #[cfg(target_os = "linux")]
            {
                let pid = fs::read_to_string(peer.file("pid"))
                    .unwrap()
                    .parse::<u32>()
                    .unwrap();
                assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
            }
        })
        .await
        .unwrap();
    }
}
