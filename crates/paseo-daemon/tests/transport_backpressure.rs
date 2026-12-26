//! rp-5g: real WebSocket fan-out with stalled consumers. Every session uses an
//! isolated loopback listener on an ephemeral port; no daemon home is touched.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    stream_capsule::{PreparedStream, StreamCapsule, SubscriptionId},
    transport::{LocalServer, LocalSession, LocalTransportConfig},
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpSocket, TcpStream},
    sync::{Barrier, watch},
    task::JoinSet,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, protocol::frame::coding::CloseCode},
};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WAIT: Duration = Duration::from_secs(10);
const HEALTHY: usize = 56;
const STALLED: usize = 4;
const MIN_ROUNDS: u64 = 150;
const MAX_ROUNDS: u64 = 4_000;
const PAYLOAD_BYTES: usize = 32 * 1024;
// Stay below the default 28 realtime slots between healthy reader checkpoints.
const BATCH: u64 = 8;

/// A small fixed receive window keeps a non-reading peer from absorbing
/// megabytes in kernel buffers, so the daemon-side queue is what overflows.
async fn connect(address: SocketAddr, small_window: bool) -> WebSocketStream<TcpStream> {
    let socket = TcpSocket::new_v4().unwrap();
    if small_window {
        socket.set_recv_buffer_size(4096).unwrap();
    }
    let stream = socket.connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}/ws"), stream)
        .await
        .unwrap();
    let hello = json!({"type":"hello","clientId":"rp5g-fixture","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}});
    socket.send(Message::text(hello.to_string())).await.unwrap();
    socket
        .send(Message::text(json!({"type":"ping"}).to_string()))
        .await
        .unwrap();
    let pong = timeout(WAIT, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(pong.to_text().unwrap()).unwrap(),
        json!({"type":"pong"})
    );
    socket
}

fn sequence(message: &Message, subscription: Option<&str>) -> u64 {
    let value: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(value["type"], "session");
    assert_eq!(value["message"]["type"], "agent_stream");
    let payload = &value["message"]["payload"];
    if let Some(id) = subscription {
        assert_eq!(payload["subscriptionId"], id);
        assert_eq!(payload["data"].as_str().unwrap().len(), PAYLOAD_BYTES);
    }
    payload["seq"].as_u64().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_streaming_sessions_progress_while_stalled_consumers_overflow_and_close_for_resync() {
    // A long write timeout isolates the queue-quota path: stalled peers must be
    // cut off by their bounded queue, not by the socket write deadline.
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            write_timeout: Duration::from_secs(30),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();

    // Interleave stalled peers among healthy ones so fan-out order cannot hide
    // head-of-line blocking behind the first or last session.
    let mut clients = Vec::new();
    let mut sessions: Vec<LocalSession> = Vec::new();
    for index in 0..HEALTHY + STALLED {
        let stalled = index % ((HEALTHY + STALLED) / STALLED) == 0;
        clients.push((stalled, connect(address, stalled).await));
        sessions.push(timeout(WAIT, server.accept()).await.unwrap().unwrap());
    }
    assert_eq!(
        clients.iter().filter(|(stalled, _)| *stalled).count(),
        STALLED
    );

    // Producer publishes to every session in one non-blocking pass per round,
    // the same shape as a daemon broadcast. It reports each stalled session's
    // first refused frame and fails on any refusal to a healthy session.
    let (overflowed_tx, overflowed_rx) = watch::channel(vec![None::<u64>; clients.len()]);
    let stalled_flags: Vec<bool> = clients.iter().map(|(stalled, _)| *stalled).collect();
    let (total_tx, total_rx) = watch::channel(None::<u64>);
    let progress = Arc::new(Barrier::new(HEALTHY + 1));
    let producer = {
        let stalled_flags = stalled_flags.clone();
        let progress = progress.clone();
        tokio::spawn(async move {
            let payload = "x".repeat(PAYLOAD_BYTES);
            let subscriptions: Vec<_> = (0..sessions.len())
                .map(|index| Arc::new(SubscriptionId::new(&format!("sub-{index}"))))
                .collect();
            let mut overflow = vec![None::<u64>; sessions.len()];
            let mut round = 0;
            while round < MAX_ROUNDS {
                // Mirror live fan-out: one encoded event and a distinct routing
                // token per subscriber. Every queue still pays for the full frame.
                let capsule = Arc::new(StreamCapsule::from_wire(&json!({
                    "type":"agent_stream", "payload":{"agentId":"shared","seq":round,"data":payload}
                })));
                for (index, session) in sessions.iter().enumerate() {
                    if overflow[index].is_some() {
                        continue;
                    }
                    let frame = PreparedStream {
                        capsule: capsule.clone(),
                        subscription: subscriptions[index].clone(),
                    };
                    if let Err(error) = session.outbound.try_send_prepared(frame) {
                        assert!(
                            stalled_flags[index],
                            "healthy session {index} was refused at round {round}"
                        );
                        // The bounded queue must refuse first; a closed channel
                        // would mean the socket died for some other reason.
                        assert!(
                            matches!(error, tokio::sync::mpsc::error::TrySendError::Full(_)),
                            "stalled session {index} closed before its queue overflowed"
                        );
                        overflow[index] = Some(round);
                        overflowed_tx.send_replace(overflow.clone());
                    }
                }
                round += 1;
                // Only healthy readers participate. No slow socket can hold up
                // the next batch, including the batch that triggers overload.
                if round.is_multiple_of(BATCH) {
                    progress.wait().await;
                }
                let all_stalled_overflowed = overflow
                    .iter()
                    .zip(&stalled_flags)
                    .all(|(seen, stalled)| !stalled || seen.is_some());
                if all_stalled_overflowed && round >= MIN_ROUNDS {
                    break;
                }
            }
            total_tx.send_replace(Some(round));
            (round, overflow, sessions)
        })
    };

    let mut readers = JoinSet::new();
    for (index, (stalled, mut socket)) in clients.into_iter().enumerate() {
        let progress = progress.clone();
        let subscription = format!("sub-{index}");
        let mut overflowed = overflowed_rx.clone();
        let mut total = total_rx.clone();
        readers.spawn(async move {
            if stalled {
                // Stop reading until the daemon refuses a frame for this peer,
                // then drain: the delivered prefix must be gap free and end in
                // an explicit overload close rather than a silent truncation.
                let refused_at = timeout(
                    Duration::from_secs(30),
                    overflowed.wait_for(|seen| seen[index].is_some()),
                )
                .await
                .expect("stalled consumer never overflowed its bounded queue")
                .unwrap()[index]
                    .unwrap();
                let mut next = 0;
                loop {
                    match timeout(WAIT, socket.next()).await.unwrap() {
                        Some(Ok(message @ Message::Text(_))) => {
                            assert_eq!(
                                sequence(&message, Some(&subscription)),
                                next,
                                "gap on stalled session {index}"
                            );
                            next += 1;
                        }
                        Some(Ok(Message::Close(Some(frame)))) => {
                            assert_eq!(frame.code, CloseCode::Again);
                            assert_eq!(frame.reason.as_str(), "Outbound queue overloaded");
                            break;
                        }
                        other => panic!(
                            "stalled session {index} ended without overload close: {other:?}"
                        ),
                    }
                }
                assert!(
                    next <= refused_at,
                    "frames after refusal leaked to session {index}"
                );
                (index, true, next, None)
            } else {
                let mut next = 0;
                loop {
                    let known = *total.borrow_and_update();
                    if known == Some(next) {
                        break;
                    }
                    let message = if known.is_some() {
                        timeout(WAIT, socket.next()).await
                    } else {
                        tokio::select! {
                            message = timeout(WAIT, socket.next()) => message,
                            // The producer only publishes the final count once.
                            _ = total.changed() => continue,
                        }
                    };
                    let message = message
                        .unwrap_or_else(|_| panic!("healthy session {index} stalled at {next}"))
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        sequence(&message, Some(&subscription)),
                        next,
                        "gap on healthy session {index}"
                    );
                    next += 1;
                    if next.is_multiple_of(BATCH) {
                        progress.wait().await;
                    }
                }
                (index, false, next, Some(socket))
            }
        });
    }

    let started = Instant::now();
    let (rounds, overflow, sessions) = timeout(Duration::from_secs(60), producer)
        .await
        .expect("producer did not finish")
        .unwrap();
    let stalled_refusals: Vec<u64> = overflow
        .iter()
        .zip(&stalled_flags)
        .filter(|(_, stalled)| **stalled)
        .map(|(seen, _)| seen.unwrap())
        .collect();
    assert!(rounds >= MIN_ROUNDS);
    // Every stalled queue is refused before the run ends: the bound holds while
    // healthy peers keep receiving every round.
    assert!(stalled_refusals.iter().all(|round| *round < rounds));
    let mut open_healthy = Vec::new();
    while let Some(result) = timeout(Duration::from_secs(60), readers.join_next())
        .await
        .expect("reader did not finish")
    {
        let (index, stalled, received, socket) = result.unwrap();
        open_healthy.extend(socket);
        if !stalled {
            assert_eq!(received, rounds, "healthy session {index} missed frames");
        }
    }
    eprintln!(
        "rp-5g fan-out: {} sessions, {rounds} rounds of {PAYLOAD_BYTES} B in {:?}; stalled refused at {stalled_refusals:?}",
        HEALTHY + STALLED,
        started.elapsed()
    );

    // Closed stalled connections release their queues; healthy ones remain open.
    for (index, session) in sessions.iter().enumerate() {
        if stalled_flags[index] {
            timeout(WAIT, session.outbound.closed())
                .await
                .unwrap_or_else(|_| panic!("stalled session {index} kept its queue"));
        } else {
            assert!(!session.outbound.is_closed());
        }
    }
    assert_eq!(open_healthy.len(), HEALTHY);
    drop(open_healthy);
    drop(sessions);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_socket_write_deadline_tears_down_only_that_connection() {
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            write_timeout: Duration::from_millis(300),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut stalled = connect(server.local_addr(), true).await;
    let session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let mut healthy = connect(server.local_addr(), false).await;
    let healthy_session = timeout(WAIT, server.accept()).await.unwrap().unwrap();

    // Fill kernel buffers with a few large frames, then stay far below the queue
    // quota so only the socket write deadline can end the stalled connection.
    let payload = "w".repeat(256 * 1024);
    let mut queued = 0;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !session.outbound.is_closed() {
        assert!(Instant::now() < deadline, "write deadline never fired");
        if queued < 16 {
            session
                .outbound
                .try_send(json!({"type":"agent_stream","payload":{"seq":queued,"data":payload}}))
                .expect("queue quota must not be the limiting factor");
            queued += 1;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut next = 0;
    let close = loop {
        match timeout(WAIT, stalled.next()).await.unwrap() {
            Some(Ok(message @ Message::Text(_))) => {
                assert_eq!(sequence(&message, None), next);
                next += 1;
            }
            Some(Ok(Message::Close(frame))) => break frame,
            // A peer that is still not reading cannot receive the close frame
            // within the bounded close grace either; the daemon then drops the
            // socket and the client observes an abnormal closure instead.
            Some(Err(tokio_tungstenite::tungstenite::Error::Protocol(
                tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
            ))) => break None,
            other => panic!("stalled peer ended unexpectedly: {other:?}"),
        }
    };
    if let Some(close) = close {
        assert_eq!(close.code, CloseCode::Again);
        assert_eq!(close.reason.as_str(), "Outbound write timed out");
    }
    assert!(
        next < queued,
        "a timed-out write must not report full delivery"
    );

    // The other connection is unaffected.
    healthy_session
        .outbound
        .try_send(json!({"type":"agent_stream","payload":{"seq":0}}))
        .unwrap();
    let message = timeout(WAIT, healthy.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(sequence(&message, None), 0);
    drop((session, healthy_session));
    server.shutdown().await.unwrap();
}
