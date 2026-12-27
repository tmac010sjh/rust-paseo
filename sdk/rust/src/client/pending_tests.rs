use super::*;
use futures_util::{StreamExt, poll};
use serde_json::json;
use tokio::net::TcpSocket;
use tokio_tungstenite::{accept_async, client_async};

const LIMIT: Duration = Duration::from_secs(5);

async fn connection() -> (Driver, Client, Calls, Socket, Socket, watch::Receiver<bool>) {
    // Bound the real TCP buffers so an unread long request stalls mid-frame.
    let listener = TcpSocket::new_v4().unwrap();
    listener.set_recv_buffer_size(4096).unwrap();
    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = listener.listen(1).unwrap();
    let addr = listener.local_addr().unwrap();
    let tcp = TcpSocket::new_v4().unwrap();
    tcp.set_send_buffer_size(4096).unwrap();
    let tcp = tcp.connect(addr).await.unwrap();
    let (client, server) = tokio::join!(client_async(format!("ws://{addr}/ws"), tcp), async {
        accept_async(listener.accept().await.unwrap().0).await
    });
    let mut config = Config::new(addr);
    config.max_in_flight = 1;
    let (state, link) = watch::channel(None);
    let (shutdown, stop) = watch::channel(false);
    let (events, _) = broadcast::channel(4);
    let client_handle = Client {
        link,
        shutdown,
        events: events.downgrade(),
    };
    let driver = Driver {
        state,
        events,
        directory: None,
        config,
    };
    let calls = driver.publish(json!({"serverId":"test"}).into());
    (
        driver,
        client_handle,
        calls,
        client.unwrap().0,
        server.unwrap(),
        stop,
    )
}

fn request() -> Value {
    json!({"type":"project.list.request"})
}

#[tokio::test]
async fn queue_and_inflight_capacity_are_released_independently() {
    timeout(LIMIT, async {
        let (mut driver, client, (mut calls, _), mut socket, mut peer, _stop) = connection().await;
        let mut pending = HashMap::new();
        // Drive each future only until its submission, keeping the reader paused.
        let mut cancelled = Box::pin(client.rpc(request(), LIMIT));
        assert!(poll!(&mut cancelled).is_pending());
        assert_eq!(client.rpc(request(), LIMIT).await, Err(Error::Busy));
        drop(cancelled);
        driver
            .submit(&mut socket, &mut pending, calls.try_recv().unwrap())
            .await
            .unwrap();
        assert!(pending.is_empty());
        let mut expired = Box::pin(client.rpc(request(), LIMIT));
        assert!(poll!(&mut expired).is_pending());
        let mut call = calls.try_recv().unwrap();
        call.deadline = Instant::now();
        driver
            .submit(&mut socket, &mut pending, call)
            .await
            .unwrap();
        assert_eq!(expired.await, Err(Error::Timeout));
        assert!(pending.is_empty());
        let mut previous = None;
        for retiring in [true, false] {
            let mut waiter = Box::pin(client.rpc(request(), LIMIT));
            assert!(poll!(&mut waiter).is_pending());
            let call = calls.try_recv().unwrap();
            let id = call.request.id.clone();
            driver
                .submit(&mut socket, &mut pending, call)
                .await
                .unwrap();
            // Only the live calls may have reached the real socket.
            let wire = peer.next().await.unwrap().unwrap().into_text().unwrap();
            let sent: Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(sent["message"]["requestId"], id);
            assert_eq!(pending.len(), 1);
            assert!(pending.contains_key(&id));
            if retiring {
                drop(waiter);
                previous = Some(id);
                continue;
            }
            for wrong in [json!({}), json!({"requestId":previous})] {
                driver.dispatch(
                    &mut pending,
                    json!({"type":"project.list.response","payload":wrong}),
                );
                assert!(poll!(&mut waiter).is_pending());
                assert!(pending.contains_key(&id));
            }
            let result = json!({"requestId":id,"projects":[]});
            driver.dispatch(
                &mut pending,
                json!({"type":"project.list.response","payload":result}),
            );
            assert_eq!(waiter.await, Ok(result));
            assert!(pending.is_empty());
        }
        drop(calls);
        assert_eq!(client.rpc(request(), LIMIT).await, Err(Error::Disconnected));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn socket_closed_for_writes_disconnects_the_waiter() {
    timeout(LIMIT, async {
        let (mut driver, client, calls, mut socket, mut peer, _stop) = connection().await;
        socket.close(None).await.unwrap();
        assert!(matches!(peer.next().await, Some(Ok(Message::Close(_)))));
        let mut call = Box::pin(client.rpc(request(), LIMIT));
        assert!(poll!(&mut call).is_pending());
        assert_eq!(driver.serve(&mut socket, calls).await, Error::Disconnected);
        assert_eq!(call.await, Err(Error::Disconnected));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn partial_write_timeout_disconnects_without_registering_the_request() {
    timeout(LIMIT, async {
        let (driver, client, (mut calls, _), mut socket, peer, _stop) = connection().await;
        let mut pending = HashMap::new();
        let mut request = request();
        request["extension"] = json!("x".repeat(512 * 1024));
        let mut waiter = Box::pin(client.rpc(request, LIMIT));
        assert!(poll!(&mut waiter).is_pending());
        let mut call = calls.try_recv().unwrap();
        // Start the write with time left, then withhold all reads until the
        // driver's deadline. A peek proves a prefix reached the peer.
        call.deadline = Instant::now() + Duration::from_millis(500);
        let mut first = [0];
        let (result, prefix) = tokio::join!(
            driver.submit(&mut socket, &mut pending, call),
            peer.get_ref().peek(&mut first),
        );
        assert_eq!(prefix.unwrap(), 1);
        assert_eq!(first[0], 0x81); // FIN + text opcode
        assert_eq!(result, Err(Error::Disconnected));
        assert!(pending.is_empty());
        assert_eq!(waiter.await, Err(Error::Disconnected));
    })
    .await
    .unwrap();
}
