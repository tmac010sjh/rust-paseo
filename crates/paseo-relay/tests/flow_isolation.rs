use std::{pin::pin, time::Duration};

use paseo_relay::{
    Error, Frame, KeyPair, Result, SecureChannel, SecurityMode, Transport, WireFrame,
    crypto::export_public_key, open_client_secure_channel, open_daemon_secure_channel,
};
use tokio::{
    sync::{Barrier, mpsc},
    time::timeout,
};

struct Pipe {
    tx: Option<mpsc::Sender<WireFrame>>,
    rx: mpsc::Receiver<WireFrame>,
}

impl Transport for Pipe {
    async fn send(&mut self, frame: WireFrame) -> Result<()> {
        self.tx
            .as_ref()
            .ok_or(Error::TransportClosed)?
            .send(frame)
            .await
            .map_err(|_| Error::TransportClosed)
    }

    async fn receive(&mut self) -> Result<Option<WireFrame>> {
        Ok(self.rx.recv().await)
    }

    async fn close(&mut self, _code: u16, _reason: &str) -> Result<()> {
        // Drop the only sender so the peer sees EOF after all queued frames.
        self.tx = None;
        Ok(())
    }
}

type Pair = (SecureChannel<Pipe>, SecureChannel<Pipe>);

async fn open_pair() -> Pair {
    let (client_tx, daemon_rx) = mpsc::channel(1);
    let (daemon_tx, client_rx) = mpsc::channel(1);
    let client = Pipe {
        tx: Some(client_tx),
        rx: client_rx,
    };
    let daemon = Pipe {
        tx: Some(daemon_tx),
        rx: daemon_rx,
    };
    let key = KeyPair::generate();
    let public = export_public_key(&key.public_key);
    let (client, daemon) = tokio::try_join!(
        open_client_secure_channel(client, &public, SecurityMode::Protected),
        open_daemon_secure_channel(daemon, &key, SecurityMode::Protected),
    )
    .unwrap();
    for endpoint in [&client, &daemon] {
        assert!(endpoint.is_open());
        assert_eq!(endpoint.security_mode(), SecurityMode::Protected);
    }
    (client, daemon)
}

async fn close_pair((mut client, mut daemon): Pair) {
    client.close(1000, "done").await.unwrap();
    assert!(!client.is_open());
    assert_eq!(daemon.receive().await.unwrap(), None);
    assert!(!daemon.is_open());
}

fn messages(stream: u8) -> [Frame; 4] {
    [
        Frame::text(format!("{stream}:0 开始")),
        Frame::binary([stream, 1, 0, 0xff]),
        Frame::text(format!("{stream}:2 继续")),
        Frame::binary([stream, 3, 0x80, 0, 0x7f]),
    ]
}

async fn exchange_and_close((mut client, mut daemon): Pair) {
    for (request, reply) in messages(1).into_iter().zip(messages(2)) {
        client.send(&request).await.unwrap();
        daemon.send(&reply).await.unwrap();
        assert_eq!(daemon.receive().await.unwrap(), Some(request));
        assert_eq!(client.receive().await.unwrap(), Some(reply));
    }
    close_pair((client, daemon)).await;
}

async fn isolate_flows() {
    let ((mut slow_client, mut slow_daemon), fast) = tokio::join!(open_pair(), open_pair());
    let frames = messages(0);
    let resume = Barrier::new(2);
    slow_client.send(&frames[0]).await.unwrap(); // Fill the only slot.

    let receive = async {
        resume.wait().await;
        for frame in &frames {
            assert_eq!(slow_daemon.receive().await.unwrap().as_ref(), Some(frame));
        }
    };
    let send = async {
        {
            // Poll the second send first. Keep that exact future alive across the
            // fast exchange: cancelling a pending send closes its secure channel.
            let mut blocked = pin!(slow_client.send(&frames[1]));
            tokio::select! {
                biased;
                result = &mut blocked => panic!("slow send finished before resume: {result:?}"),
                () = exchange_and_close(fast) => {}
            }
            resume.wait().await;
            blocked.await.unwrap();
        }
        for frame in &frames[2..] {
            slow_client.send(frame).await.unwrap();
        }
    };
    tokio::join!(biased; receive, send);
    close_pair((slow_client, slow_daemon)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backpressured_receiver_does_not_block_another_duplex_session() {
    // All work is scoped to this future; timeout drops both pairs and all waits.
    timeout(Duration::from_secs(10), isolate_flows())
        .await
        .expect("relay flow isolation timed out");
}
