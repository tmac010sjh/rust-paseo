use paseo_relay::{Error, Result, Transport, WireFrame};
use tokio::sync::mpsc;

pub(super) type Close = (u16, String);
pub(super) struct Pipe {
    pub(super) tx: mpsc::Sender<WireFrame>,
    pub(super) rx: mpsc::Receiver<WireFrame>,
    pub(super) closes: mpsc::Sender<Close>,
}
impl Transport for Pipe {
    async fn send(&mut self, frame: WireFrame) -> Result<()> {
        self.tx
            .send(frame)
            .await
            .map_err(|_| Error::TransportClosed)
    }
    async fn receive(&mut self) -> Result<Option<WireFrame>> {
        Ok(self.rx.recv().await)
    }
    async fn close(&mut self, code: u16, reason: &str) -> Result<()> {
        self.closes
            .send((code, reason.into()))
            .await
            .map_err(|_| Error::TransportClosed)
    }
}
pub(super) fn pair() -> (Pipe, Pipe, mpsc::Receiver<Close>, mpsc::Receiver<Close>) {
    let (a_tx, b_rx) = mpsc::channel(16);
    let (b_tx, a_rx) = mpsc::channel(16);
    let (a_close_tx, a_close_rx) = mpsc::channel(16);
    let (b_close_tx, b_close_rx) = mpsc::channel(16);
    (
        Pipe {
            tx: a_tx,
            rx: a_rx,
            closes: a_close_tx,
        },
        Pipe {
            tx: b_tx,
            rx: b_rx,
            closes: b_close_tx,
        },
        a_close_rx,
        b_close_rx,
    )
}
