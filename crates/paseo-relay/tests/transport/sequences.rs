use super::*;
use std::{collections::VecDeque, future::ready, pin::pin};

// A one-slot link makes backpressure observable even in short traces. Model
// full writes by taking one item and resuming the same send, and empty reads
// by cancelling the pending receive before the next step.
#[tokio::test]
async fn duplex_queues_follow_bounded_fifo_until_eof() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let key = KeyPair::generate();
        let public = export_public_key(&key.public_key);
        for trace in 0..64 {
            let (mut a, mut b, mut a_closes, mut b_closes) = pair();
            (a.tx, b.rx) = mpsc::channel(1);
            (b.tx, a.rx) = mpsc::channel(1);
            let (mut client, mut daemon) = tokio::try_join!(
                open_client_secure_channel(a, &public, SecurityMode::Protected),
                open_daemon_secure_channel(b, &key, SecurityMode::Protected),
            ).unwrap();
            let mut outbound = VecDeque::new();
            let mut inbound = VecDeque::new();
            for step in 0..3 {
                let action = (trace >> (step * 2)) & 3;
                let (tx, rx, queue) = if action < 2 {
                    (&mut client, &mut daemon, &mut outbound)
                } else {
                    (&mut daemon, &mut client, &mut inbound)
                };
                if action % 2 == 0 {
                    let frame = if step == 1 {
                        Frame::binary([trace, step, 0xff])
                    } else {
                        Frame::text(format!("{trace}/{step}"))
                    };
                    if let Some(expected) = queue.pop_front() {
                        let mut blocked = pin!(tx.send(&frame));
                        tokio::select! {
                            biased;
                            _ = &mut blocked => panic!("full send completed: {trace}/{step}"),
                            received = rx.receive() => assert_eq!(received.unwrap(), Some(expected), "{trace}/{step}"),
                        }
                        blocked.await.unwrap();
                    } else {
                        tx.send(&frame).await.unwrap();
                    }
                    queue.push_back(frame);
                } else if let Some(expected) = queue.pop_front() {
                    assert_eq!(rx.receive().await.unwrap(), Some(expected), "{trace}/{step}");
                } else {
                    tokio::select! {
                        biased;
                        _ = rx.receive() => panic!("empty read completed: {trace}/{step}"),
                        () = ready(()) => {}
                    }
                }
                assert!(tx.is_open() && rx.is_open(), "{trace}/{step}");
            }
            // Disconnect one side, then observe precisely the committed suffix.
            let (mut last, expected) = if trace % 2 == 0 {
                drop(client);
                (daemon, outbound)
            } else {
                drop(daemon);
                (client, inbound)
            };
            for frame in expected {
                assert_eq!(last.receive().await.unwrap(), Some(frame), "{trace}");
            }
            assert_eq!(last.receive().await.unwrap(), None, "{trace}");
            assert!(matches!(last.receive().await, Err(Error::Closed)));
            assert_eq!(last.endpoint().close_info().unwrap().code, 1006);
            drop(last);
            for closes in [&mut a_closes, &mut b_closes] {
                assert_eq!(closes.try_recv(), Err(mpsc::error::TryRecvError::Disconnected));
            }
        }
    }).await.expect("duplex sequence stalled");
}
