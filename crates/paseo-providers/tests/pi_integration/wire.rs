use super::*;

#[tokio::test]
async fn one_shot_wire_drains_split_tool_updates_and_preserves_a_single_terminal() {
    for case in ["split", "bad_handshake"] {
        let mut peer = Harness::new(case);
        peer.limits.event_capacity = 1;
        let mut session = peer
            .provider()
            .start_session(peer.config.clone())
            .await
            .unwrap();
        let pid = session.pid();
        let wire = timeout(Duration::from_secs(10), async {
            let mut events = vec![];
            while let Some(event) = session.recv_protocol_event().await.unwrap() {
                events.push(serde_json::to_value(event).unwrap());
            }
            events
        })
        .await
        .unwrap();
        let (kind, status) = if case == "split" {
            let tools = wire
                .iter()
                .filter(|e| e["item"]["type"] == "tool_call")
                .collect::<Vec<_>>();
            assert_eq!(tools.len(), 3);
            assert!(tools.iter().all(|e| e["item"]["callId"] == "call-1"));
            assert_eq!(tools[1]["item"]["detail"]["output"], "fi");
            assert_eq!(tools[2]["item"]["status"], "completed");
            let text = wire
                .iter()
                .filter_map(|e| e["item"]["text"].as_str())
                .collect::<String>();
            assert!(text.contains(&peer.config.prompt));
            assert!(text.ends_with("Done."));
            ("turn_completed", TurnStatus::Completed)
        } else {
            assert_eq!(wire.len(), 1);
            assert!(
                wire[0]["error"]
                    .as_str()
                    .unwrap()
                    .contains("state unavailable")
            );
            ("turn_failed", TurnStatus::Failed)
        };
        let (terminal, body) = wire.split_last().unwrap();
        assert!(body.iter().all(|e| e["type"] == "timeline"));
        assert_eq!(terminal["type"], kind);
        assert_eq!(terminal["provider"], "pi");
        assert!(session.recv_protocol_event().await.unwrap().is_none());
        let exit = session.wait().await.unwrap();
        assert_eq!(exit.status, status);
        assert_eq!(session.close().await.unwrap(), exit);
        assert_eq!(peer.records("spawns.jsonl").len(), 1);
        assert_stopped(pid).await;
        #[cfg(target_os = "linux")]
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    }
}
