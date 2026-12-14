//! Shared direct and decrypted Relay framing. The socket actor awaits each
//! operation before reading a new frame, so there is no extra codec queue.
use paseo_protocol::frame_transport::{Decoder, Frame, FrameError, FrameOptions, Frames, Inbound};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};

use super::{RequestIngress, SessionFrame};

#[cfg(test)]
#[path = "framing_tests.rs"]
mod tests;

// Bound CPU and temporary inflate buffers across sockets. A cancelled waiter
// cannot free the permit of work that is still running in the blocking pool.
const JOB_LIMIT: u32 = 4;
static CODEC_JOBS: Semaphore = Semaphore::const_new(JOB_LIMIT as usize);

async fn offload<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, FrameError> + Send + 'static,
) -> Result<T, FrameError> {
    let permit = CODEC_JOBS.acquire().await.map_err(|_| FrameError::Budget)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|_| FrameError::Budget)?
}

pub(crate) struct Framing {
    pending: Option<FrameOptions>,
    active: FrameOptions,
    decoder: Decoder,
    maximum: usize,
    frame_bytes: usize,
}

impl Framing {
    pub fn new(offer: FrameOptions, maximum: usize, frame_bytes: usize) -> Self {
        Self {
            pending: Some(offer),
            active: FrameOptions::default(),
            decoder: Decoder::new(FrameOptions::default(), maximum),
            maximum,
            frame_bytes,
        }
    }

    pub fn can_reduce_wire_size(&self) -> bool {
        self.active.chunking || self.active.deflate_raw
    }

    pub async fn encode(&mut self, message: SessionFrame) -> Result<Frames, FrameError> {
        let options = self.active;
        let maximum = self.maximum;
        let frame_bytes = self.frame_bytes;
        let frame = match message {
            SessionFrame::Json(message) => {
                // Snapshot the old options for server_info itself. The actor only
                // resumes receive after a successful send, or drops the connection.
                if message["type"] == "status"
                    && message["payload"]["status"] == "server_info"
                    && let Some(offer) = self.pending.take()
                {
                    let features = &message["payload"]["features"];
                    self.active = FrameOptions {
                        chunking: offer.chunking && features["binaryChunkingV1"] == true,
                        deflate_raw: offer.deflate_raw
                            && features["frameCodecs"].as_array().is_some_and(|codecs| {
                                codecs
                                    .iter()
                                    .any(|id| id == paseo_protocol::frame_transport::DEFLATE_RAW)
                            }),
                    };
                    self.decoder = Decoder::new(self.active, maximum);
                }
                let mut value = json!({"type":"session"});
                value["message"] = message;
                let size = crate::timeline::encoded_size(&value, maximum)
                    .map_err(|_| FrameError::Budget)?;
                let mut bytes = Vec::with_capacity(size);
                serde_json::to_writer(&mut bytes, &value).map_err(|_| FrameError::Budget)?;
                Frame::Text(String::from_utf8(bytes).map_err(|_| FrameError::InvalidText)?)
            }
            SessionFrame::Stream(stream) => {
                Frame::Text(stream.render(maximum).ok_or(FrameError::Budget)?)
            }
            SessionFrame::Binary(bytes) => Frame::Binary(bytes),
        };
        if options.may_compress(&frame) {
            offload(move || options.encode(frame, frame_bytes, maximum)).await
        } else {
            options.encode(frame, frame_bytes, maximum)
        }
    }

    pub async fn receive(&mut self, frame: Frame) -> Result<Option<Frame>, FrameError> {
        match self.decoder.receive(frame)? {
            Some(Inbound::Plain(frame)) => Ok(Some(frame)),
            Some(encoded) => offload(move || encoded.decode()).await.map(Some),
            None => Ok(None),
        }
    }
}

pub(crate) enum Action {
    Delivered,
    Pong,
    Close,
}

/// Preserve the original application kind, including binary that parses as JSON.
pub(crate) fn deliver(
    frame: Frame,
    requests: &mpsc::Sender<Value>,
    binary: &mpsc::Sender<Vec<u8>>,
    ingress: Option<&RequestIngress>,
) -> Action {
    let delivered = match frame {
        Frame::Text(text) => {
            let Ok(mut value) = serde_json::from_str::<Value>(&text) else {
                return Action::Close;
            };
            match value["type"].as_str() {
                Some("ping") => return Action::Pong,
                Some("session") if value["message"].is_object() => {
                    let message = value["message"].take();
                    match ingress {
                        Some(ingress) => ingress.deliver(requests, message),
                        None => requests.try_send(message).is_ok(),
                    }
                }
                _ => return Action::Close,
            }
        }
        Frame::Binary(bytes) => binary.try_send(bytes).is_ok(),
    };
    if delivered {
        Action::Delivered
    } else {
        Action::Close
    }
}
