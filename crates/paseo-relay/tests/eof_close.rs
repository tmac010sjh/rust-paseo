use paseo_relay::{
    Error, Frame, KeyPair, SecureChannel, SecurityMode, crypto::export_public_key,
    open_client_secure_channel, open_daemon_secure_channel,
};
use tokio::sync::mpsc::{Receiver, error::TryRecvError};

#[path = "support/pipe.rs"]
mod pipe;
use pipe::{Close, Pipe, pair};

struct Peer {
    channel: SecureChannel<Pipe>,
    closes: Receiver<Close>,
}

async fn open_pair(key: &KeyPair) -> (Peer, Peer) {
    let public = export_public_key(&key.public_key);
    let (a, b, client_closes, daemon_closes) = pair();
    let (client, daemon) = tokio::try_join!(
        open_client_secure_channel(a, &public, SecurityMode::Protected),
        open_daemon_secure_channel(b, key, SecurityMode::Protected),
    )
    .unwrap();
    (
        Peer {
            channel: client,
            closes: client_closes,
        },
        Peer {
            channel: daemon,
            closes: daemon_closes,
        },
    )
}

async fn deliver(from: &mut Peer, to: &mut Peer, frame: Frame) {
    from.channel.send(&frame).await.unwrap();
    assert_eq!(to.channel.receive().await.unwrap(), Some(frame));
}

async fn check_eof_and_reconnect(key: &KeyPair, mut local: Peer, mut remote: Peer) {
    deliver(&mut local, &mut remote, Frame::text("request")).await;
    deliver(&mut remote, &mut local, Frame::binary(vec![0, 1, 255])).await;
    assert!(local.channel.is_open());
    assert!(local.channel.endpoint().close_info().is_none());

    // Dropping the only sender ends input without an explicit close notification.
    drop(remote);
    assert_eq!(local.channel.receive().await.unwrap(), None);
    assert!(!local.channel.is_open());
    assert_eq!(local.channel.endpoint().close_info().unwrap().code, 1006);
    assert_eq!(local.closes.try_recv(), Err(TryRecvError::Empty));

    assert!(matches!(local.channel.receive().await, Err(Error::Closed)));
    assert!(matches!(
        local.channel.send(&Frame::text("after EOF")).await,
        Err(Error::Closed)
    ));
    assert_eq!(local.channel.endpoint().close_info().unwrap().code, 1006);
    assert_eq!(local.closes.try_recv(), Err(TryRecvError::Empty));

    // Keep the closed endpoint alive during a fresh handshake with the same daemon key.
    let (mut client, mut daemon) = open_pair(key).await;
    deliver(&mut client, &mut daemon, Frame::text("new request")).await;
    deliver(&mut daemon, &mut client, Frame::text("new response")).await;
    assert!(!local.channel.is_open());
}

#[tokio::test]
async fn client_keeps_eof_local_after_complete_frame() {
    let key = KeyPair::generate();
    let (client, daemon) = open_pair(&key).await;
    check_eof_and_reconnect(&key, client, daemon).await;
}

#[tokio::test]
async fn daemon_keeps_eof_local_after_complete_frame() {
    let key = KeyPair::generate();
    let (client, daemon) = open_pair(&key).await;
    check_eof_and_reconnect(&key, daemon, client).await;
}

#[tokio::test]
async fn explicit_normal_close_reaches_each_transport() {
    let (client, daemon) = open_pair(&KeyPair::generate()).await;
    for (mut peer, reason) in [(client, "client done"), (daemon, "daemon done")] {
        peer.channel.close(1000, reason).await.unwrap();
        assert_eq!(peer.closes.try_recv().unwrap(), (1000, reason.into()));
        assert_eq!(peer.closes.try_recv(), Err(TryRecvError::Empty));
    }
}
