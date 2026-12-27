use super::pair;
use paseo_relay::{
    Error, Frame, KeyPair, SecurityMode, crypto::export_public_key, open_client_secure_channel,
    open_daemon_secure_channel,
};
use std::{pin::pin, time::Duration};
use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

#[tokio::test]
async fn backpressured_tail_drains_before_local_eof() {
    timeout(Duration::from_secs(5), async {
        let (a, b, _client_closes, mut daemon_closes) = pair();
        let capacity = a.tx.max_capacity();
        let key = KeyPair::generate();
        let public = export_public_key(&key.public_key);
        let (mut client, mut daemon) = tokio::try_join!(
            open_client_secure_channel(a, &public, SecurityMode::Protected),
            open_daemon_secure_channel(b, &key, SecurityMode::Protected),
        )
        .unwrap();
        for i in 0..capacity {
            client.send_text(&format!("queued:{i}")).await.unwrap();
        }
        {
            // Poll before freeing a slot, then resume that same send, not a retry.
            let mut tail = pin!(client.send_text("tail"));
            tokio::select! {
                biased;
                result = &mut tail => panic!("send finished on a full pipe: {result:?}"),
                first = daemon.receive() => assert_eq!(first.unwrap(), Some(Frame::text("queued:0"))),
            }
            tail.await.unwrap();
        }
        drop(client);
        for i in 1..capacity {
            assert_eq!(daemon.receive().await.unwrap(), Some(Frame::text(format!("queued:{i}"))));
        }
        assert_eq!(daemon.receive().await.unwrap(), Some(Frame::text("tail")));
        assert_eq!(daemon.receive().await.unwrap(), None);
        assert_eq!(daemon.endpoint().close_info().unwrap().code, 1006);
        assert!(matches!(daemon.receive().await, Err(Error::Closed)));
        assert!(matches!(daemon.send_text("late").await, Err(Error::Closed)));
        // Abnormal EOF is local, including on attempts to reuse the channel.
        assert_eq!(daemon_closes.try_recv(), Err(TryRecvError::Empty));
    })
    .await
    .expect("bounded transport did not drain");
}

#[tokio::test]
async fn peer_drop_fails_a_blocked_send_without_closing_the_new_connection() {
    timeout(Duration::from_secs(10), async {
        let key = KeyPair::generate();
        let public = export_public_key(&key.public_key);
        for from_client in [true, false] {
            let (mut a, mut b, client_closes, daemon_closes) = pair();
            (a.tx, b.rx) = tokio::sync::mpsc::channel(1);
            (b.tx, a.rx) = tokio::sync::mpsc::channel(1);
            let (client, daemon) = tokio::try_join!(
                open_client_secure_channel(a, &public, SecurityMode::Protected),
                open_daemon_secure_channel(b, &key, SecurityMode::Protected),
            )
            .unwrap();
            let (mut sender, receiver, mut closes) = if from_client {
                (client, daemon, client_closes)
            } else {
                (daemon, client, daemon_closes)
            };
            sender.send_text("old:queued").await.unwrap();

            // The very same write must stay pending until the old receiver drops.
            let (a, b, _client_closes, _daemon_closes) = pair();
            let (mut new_client, mut new_daemon) = {
                let mut pending = pin!(sender.send_text("old:blocked"));
                let replacement = async {
                    let (mut client, mut daemon) = tokio::try_join!(
                        open_client_secure_channel(a, &public, SecurityMode::Protected),
                        open_daemon_secure_channel(b, &key, SecurityMode::Protected),
                    )
                    .unwrap();
                    client.send_text("new").await.unwrap();
                    assert_eq!(daemon.receive().await.unwrap(), Some(Frame::text("new")));
                    (client, daemon)
                };
                let connected = tokio::select! {
                    biased;
                    r = &mut pending => panic!("full pipe completed early: {r:?}"),
                    pair = replacement => pair,
                };
                assert_eq!(closes.try_recv(), Err(TryRecvError::Empty));
                drop(receiver);
                assert!(matches!(pending.await, Err(Error::TransportClosed)));
                connected
            };
            assert!(!sender.is_open());
            assert_eq!(sender.endpoint().close_info().unwrap().code, 1011);
            assert_eq!(
                closes.try_recv().unwrap(),
                (1011, "transport send failed".into())
            );
            assert!(matches!(sender.send_text("late").await, Err(Error::Closed)));

            new_daemon.send_text("ack").await.unwrap();
            assert_eq!(
                new_client.receive().await.unwrap(),
                Some(Frame::text("ack"))
            );
            assert!(new_client.is_open() && new_daemon.is_open());
        }
    })
    .await
    .expect("pending write or replacement connection did not progress");
}
