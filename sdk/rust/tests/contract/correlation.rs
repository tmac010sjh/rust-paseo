use super::{handshake, receive, send};
use paseo_client::{Client, Config, Error};
use serde_json::json;
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};

#[tokio::test]
async fn wrong_reply_kind_fails_only_the_addressed_waiter() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config::new(listener.local_addr().unwrap());
        let (client, mut ws) =
            tokio::join!(Client::connect(config), handshake(&listener, "host", false));
        let client = client.unwrap();
        let mut events = client.subscribe();
        let peer = async {
            let calls = [receive(&mut ws).await, receive(&mut ws).await];
            let id_for = |kind: &str| {
                let request = calls
                    .iter()
                    .map(|v| &v["message"])
                    .find(|v| v["type"] == kind)
                    .unwrap();
                request["requestId"].as_str().unwrap()
            };
            let project = id_for("project.list.request");
            let workspace = id_for("fetch_workspace_request");
            assert_ne!(project, workspace);
            // A valid project reply addressed to the workspace call. A second
            // reply for that ID must not consume another waiter or leak as an event.
            let wrong = json!({"type":"project.list.response",
                "payload":{"requestId":workspace,"projects":[]}});
            let duplicate = json!({"type":"rpc_error",
                "payload":{"requestId":workspace,"error":"duplicate"}});
            send(&mut ws, wrong).await;
            send(&mut ws, duplicate).await;
            let payload = json!({"requestId":project,"projects":[]});
            send(
                &mut ws,
                json!({"type":"project.list.response","payload":payload}),
            )
            .await;
            payload
        };
        let limit = Duration::from_secs(5);
        let (project, workspace, expected) = tokio::join!(
            client.rpc(json!({"type":"project.list.request"}), limit),
            client.rpc(
                json!({"type":"fetch_workspace_request","workspaceId":"w"}),
                limit
            ),
            peer,
        );
        assert_eq!(workspace, Err(Error::Protocol));
        assert_eq!(project, Ok(expected));
        client.close().await;
        assert!(
            events.recv().await.is_none(),
            "RPC reply leaked as an event"
        );
    })
    .await
    .expect("in-flight RPC sequence stalled");
}

#[tokio::test]
async fn every_three_call_reply_order_completes_only_the_named_waiter() {
    use futures_util::poll;
    use paseo_client::Event;

    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = Config::new(listener.local_addr().unwrap());
        config.max_in_flight = 3;
        let (client, mut ws) =
            tokio::join!(Client::connect(config), handshake(&listener, "host", false));
        let client = client.unwrap();
        let mut events = client.subscribe();
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut pending = Vec::new();
            let mut ids = Vec::new();
            for _ in 0..3 {
                let mut call = Box::pin(client.rpc(
                    json!({"type":"project.list.request"}),
                    Duration::from_secs(5),
                ));
                assert!(poll!(&mut call).is_pending());
                let wire = receive(&mut ws).await;
                let id = wire["message"]["requestId"].as_str().unwrap().to_owned();
                assert!(!ids.contains(&id));
                ids.push(id);
                pending.push(Some(call));
            }
            for index in order {
                let payload = json!({"requestId":ids[index],"projects":[]});
                let response = json!({"type":"project.list.response","payload":payload});
                send(&mut ws, response.clone()).await;
                send(&mut ws, response).await;
                // Ordered event acts as a read barrier, including the duplicate.
                let marker = json!({"type":"status","payload":{"status":"ready","step":index}});
                send(&mut ws, marker.clone()).await;
                assert!(matches!(events.recv().await,Some(Event::Message(v)) if *v==marker));
                let mut completed = pending[index].take().unwrap();
                assert_eq!(
                    poll!(&mut completed),
                    std::task::Poll::Ready(Ok(payload)),
                    "order={order:?} index={index}"
                );
                for call in pending.iter_mut().flatten() {
                    assert!(
                        poll!(call.as_mut()).is_pending(),
                        "order={order:?} index={index}"
                    );
                }
            }
            assert!(pending.iter().all(Option::is_none));
        }
        client.close().await;
        assert!(events.recv().await.is_none());
    })
    .await
    .expect("reply order did not drain");
}

#[tokio::test]
async fn string_error_completes_only_its_workspace_request() {
    use futures_util::poll;
    use paseo_client::Event;
    use std::pin::pin;

    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Config::new(listener.local_addr().unwrap());
        let (client, mut ws) =
            tokio::join!(Client::connect(config), handshake(&listener, "host", false));
        let client = client.unwrap();
        let mut events = client.subscribe();
        let fetch = |id: &str| {
            client.rpc(
                json!({"type":"fetch_workspace_request","workspaceId":id}),
                Duration::from_secs(5),
            )
        };
        let mut first = pin!(fetch("first"));
        let mut second = pin!(fetch("second"));
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        let a = receive(&mut ws).await;
        let b = receive(&mut ws).await;
        assert_eq!(a["message"]["workspaceId"], "first");
        assert_eq!(b["message"]["workspaceId"], "second");
        let first_id = a["message"]["requestId"].as_str().unwrap();
        let second_id = b["message"]["requestId"].as_str().unwrap();
        assert_ne!(first_id, second_id);
        let reply = |id: &str, error: Option<&str>| {
            json!({"type":"fetch_workspace_response","payload":{
                "requestId":id,"workspace":null,"error":error
            }})
        };
        send(&mut ws, reply(second_id, Some("fixture detail"))).await;
        send(&mut ws, reply(second_id, None)).await;
        let marker = json!({"type":"status","payload":{"status":"ready"}});
        send(&mut ws, marker.clone()).await;
        assert!(matches!(events.recv().await,Some(Event::Message(v)) if *v==marker));
        assert_eq!(
            second.await,
            Err(Error::Remote {
                code: "request_failed".into()
            })
        );
        assert!(poll!(&mut first).is_pending());
        let success = reply(first_id, None);
        send(&mut ws, success.clone()).await;
        assert_eq!(first.await, Ok(success["payload"].clone()));
        client.close().await;
        assert!(events.recv().await.is_none());
    })
    .await
    .expect("workspace replies did not drain");
}
