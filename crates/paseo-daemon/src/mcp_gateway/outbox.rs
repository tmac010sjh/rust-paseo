//! The queue owns one permit per reply (including the one being written).
//! Successful calls keep only compact JSON, never the tree or a second frame.
use super::{
    MAX_CONNECTION_REQUESTS, MAX_RESULT_BYTES, McpGateway, RESPONSE_WRITE_TIMEOUT, ReadError,
    ToolError, tool_error_result,
};
use serde_json::{Value, json};
use std::{io, pin::Pin, sync::Arc};
use tokio::{
    io::AsyncWrite,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    time::{Instant, timeout_at},
};

#[cfg(test)]
#[path = "outbox_tests.rs"]
mod tests;

const CONTROL_SLOTS: usize = 1024;
const CHUNK: usize = 16 * 1024;
const TEXT: &[u8] = br#"{"content":[{"type":"text","text":"#;
const STRUCTURED: &[u8] = br#"}],"isError":false,"structuredContent":"#;
// Two outer string quotes for text and one closing result brace.
const FIXED: usize = TEXT.len() + STRUCTURED.len() + 3;
const MAX_RAW: usize = (MAX_RESULT_BYTES - FIXED) / 2;

#[derive(Default)]
struct LimitedJson(Vec<u8>);

impl io::Write for LimitedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RAW - self.0.len() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // A long unescaped string may leave the Vec exactly full before
        // its closing quote. Do not let geometric growth double it to 4 MiB.
        if self.0.len() + bytes.len() > self.0.capacity() && self.0.capacity() > MAX_RAW / 2 {
            self.0.reserve_exact(MAX_RAW - self.0.len());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) struct Raw {
    json: String,
    escapes: usize,
    // Only populated after leaving the main queue. A plain JSON string
    // can borrow its interior directly, even if it contains non-ASCII text.
    escaped: Option<Vec<u8>>,
}

impl Raw {
    fn encode(value: &Value) -> Result<Self, ToolError> {
        let mut sink = LimitedJson::default();
        let too_large =
            || ToolError::new("RESULT_TOO_LARGE", "Tool result exceeds the 4 MiB limit");
        serde_json::to_writer(&mut sink, value).map_err(|_| too_large())?;
        // Compact serde_json never emits literal control bytes. Each quote or
        // backslash needs exactly one more byte when embedded in `text`.
        let escapes = sink
            .0
            .iter()
            .map(|&b| usize::from(matches!(b, b'"' | b'\\')))
            .sum::<usize>();
        if FIXED + sink.0.len() * 2 + escapes > MAX_RESULT_BYTES {
            return Err(too_large());
        }
        Ok(Self {
            json: String::from_utf8(sink.0).expect("serde_json emits UTF-8"),
            escapes,
            escaped: None,
        })
    }

    fn plain_string(&self) -> bool {
        self.escapes == 2 && self.json.starts_with('"')
    }

    fn escape_text(&self) -> io::Result<Vec<u8>> {
        let mut text = Vec::with_capacity(self.json.len() + self.escapes + 2);
        if self.escapes == self.json.len() {
            // Every byte needs the same prefix. Avoid per-character I/O
            // through serde_json's writer for dense quote/backslash strings.
            text.push(b'"');
            text.resize(1 + self.json.len() * 2, b'\\');
            let (pairs, _) = text[1..].as_chunks_mut::<2>();
            for (pair, byte) in pairs.iter_mut().zip(self.json.bytes()) {
                pair[1] = byte;
            }
            text.push(b'"');
        } else {
            serde_json::to_writer(&mut text, &self.json)?;
        }
        Ok(text)
    }
}

fn tool_response(id: Value, result: Value) -> Value {
    let mut response = json!({"jsonrpc":"2.0","id":id});
    response["result"] = result;
    response
}

pub(super) fn direct(id: Value, output: Result<Value, ToolError>) -> Value {
    let result = output.and_then(|value| {
        let raw = Raw::encode(&value)?;
        let mut result = json!({"content":[{"type":"text"}],"isError":false});
        result["content"][0]["text"] = Value::String(raw.json);
        result["structuredContent"] = value;
        Ok(result)
    });
    tool_response(id, result.unwrap_or_else(tool_error_result))
}

pub(super) enum Reply {
    Json(Value),
    List(Value),
    Success { id: Value, raw: Raw },
}

impl Reply {
    pub(super) fn tool(id: Value, output: Result<Value, ToolError>) -> Self {
        match output.and_then(|value| Raw::encode(&value)) {
            Ok(raw) => Self::Success { id, raw },
            Err(error) => Self::Json(tool_response(id, tool_error_result(error))),
        }
    }
}

pub(super) struct Queued {
    reply: Reply,
    deadline: Instant,
    _ticket: OwnedSemaphorePermit,
    initialized: Option<oneshot::Sender<()>>,
}

#[derive(Clone)]
pub(super) struct Outbox {
    tx: mpsc::Sender<Queued>,
    controls: Arc<Semaphore>,
}

impl Outbox {
    pub(super) fn new() -> (Self, mpsc::Receiver<Queued>) {
        let (tx, rx) = mpsc::channel(CONTROL_SLOTS + MAX_CONNECTION_REQUESTS);
        (
            Self {
                tx,
                controls: Arc::new(Semaphore::new(CONTROL_SLOTS)),
            },
            rx,
        )
    }

    pub(super) async fn call(&self, reply: Reply, ticket: OwnedSemaphorePermit) {
        // Capacity is reserved before execution: even a full control window
        // cannot displace an executed call. Closed means the connection died.
        let _ = self
            .tx
            .send(Queued {
                reply,
                deadline: Instant::now() + RESPONSE_WRITE_TIMEOUT,
                _ticket: ticket,
                initialized: None,
            })
            .await;
    }

    pub(super) async fn control(&self, reply: Reply, handshake: bool) -> Result<(), ReadError> {
        let deadline = Instant::now() + RESPONSE_WRITE_TIMEOUT;
        let ticket = timeout_at(deadline, self.controls.clone().acquire_owned())
            .await
            .map_err(|_| timed_out())?
            .expect("control semaphore never closed");
        let ack = handshake.then(oneshot::channel);
        let (initialized, flushed) = ack.unzip();
        self.tx
            .send(Queued {
                reply,
                deadline,
                _ticket: ticket,
                initialized,
            })
            .await
            .map_err(|_| ReadError::WriterStopped)?;
        if let Some(flushed) = flushed {
            flushed.await.map_err(|_| ReadError::WriterStopped)?;
        }
        Ok(())
    }
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "MCP response write timed out")
}

struct Frame<'a, W> {
    writer: &'a mut W,
    deadline: Instant,
}

impl<W: AsyncWrite + Unpin> Frame<'_, W> {
    // timeout_at wakes a pending writer. Check *before* every poll too: Tokio
    // can otherwise accept a ready write at (or beyond) the deadline.
    async fn bytes(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let n = std::future::poll_fn(|cx| {
                if Instant::now() >= self.deadline {
                    return std::task::Poll::Ready(Err(timed_out()));
                }
                Pin::new(&mut *self.writer).poll_write(cx, bytes)
            })
            .await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            bytes = &bytes[n..];
        }
        Ok(())
    }

    async fn flush(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| {
            if Instant::now() >= self.deadline {
                return std::task::Poll::Ready(Err(timed_out()));
            }
            Pin::new(&mut *self.writer).poll_flush(cx)
        })
        .await
    }

    async fn success(&mut self, id: &Value, raw: &Raw, buf: &mut Vec<u8>) -> io::Result<()> {
        buf.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
        serde_json::to_writer(&mut *buf, id)?;
        buf.extend_from_slice(br#","result":"#);
        buf.extend_from_slice(TEXT);
        if raw.json.len() <= CHUNK {
            // Keep normal responses to one write, reusing the scratch space.
            serde_json::to_writer(&mut *buf, &raw.json)?;
            buf.extend_from_slice(STRUCTURED);
            buf.extend_from_slice(raw.json.as_bytes());
            buf.extend_from_slice(b"}}\n");
            return self.bytes(buf).await;
        }
        if raw.plain_string() {
            buf.extend_from_slice(b"\"\\\"");
            self.bytes(buf).await?;
            self.bytes(&raw.json.as_bytes()[1..raw.json.len() - 1])
                .await?;
            buf.clear();
            buf.extend_from_slice(b"\\\"\"");
        } else {
            self.bytes(buf).await?;
            if let Some(text) = &raw.escaped {
                self.bytes(text).await?;
            } else {
                self.bytes(&raw.escape_text()?).await?;
            }
            buf.clear();
        }
        buf.extend_from_slice(STRUCTURED);
        self.bytes(buf).await?;
        self.bytes(raw.json.as_bytes()).await?;
        self.bytes(b"}}\n").await
    }

    async fn write(
        &mut self,
        gateway: &McpGateway,
        reply: &Reply,
        buf: &mut Vec<u8>,
    ) -> io::Result<()> {
        buf.clear();
        match reply {
            Reply::Success { id, raw } => self.success(id, raw, buf).await?,
            Reply::Json(response) => {
                serde_json::to_writer(&mut *buf, response)?;
                buf.push(b'\n');
                self.bytes(buf).await?;
            }
            Reply::List(id) => {
                buf.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
                serde_json::to_writer(&mut *buf, id)?;
                buf.extend_from_slice(br#","result":{"tools":["#);
                for (i, tool) in gateway.tools.values().enumerate() {
                    if i != 0 {
                        buf.push(b',');
                    }
                    serde_json::to_writer(&mut *buf, tool)?;
                    if buf.len() >= CHUNK {
                        self.bytes(buf).await?;
                        buf.clear();
                    }
                }
                buf.extend_from_slice(b"]}}\n");
                self.bytes(buf).await?;
            }
        }
        self.flush().await
    }
}

// Reserve the *one* look-ahead slot before allocating any text. The writer
// may hold one other prepared frame. This stage never participates in call
// admission and cannot reorder control messages relative to tool replies.
async fn prefetch(mut rx: mpsc::Receiver<Queued>, ready: mpsc::Sender<Queued>) -> io::Result<()> {
    while let Ok(slot) = ready.reserve().await {
        let Some(mut item) = rx.recv().await else {
            break;
        };
        if Instant::now() < item.deadline
            && let Reply::Success { raw, .. } = &mut item.reply
            && raw.json.len() > CHUNK
            && !raw.plain_string()
        {
            raw.escaped = Some(raw.escape_text()?);
        }
        slot.send(item);
    }
    Ok(())
}

pub(super) async fn pump<W: AsyncWrite + Unpin>(
    gateway: &McpGateway,
    writer: W,
    rx: mpsc::Receiver<Queued>,
    lookahead: bool,
) -> io::Result<()> {
    if !lookahead {
        return write_replies(gateway, writer, rx).await;
    }
    let (tx, ready) = mpsc::channel(1);
    let mut stage = tokio::task::JoinSet::new();
    stage.spawn(prefetch(rx, tx));
    let result = write_replies(gateway, writer, ready).await;
    if result.is_err() {
        stage.shutdown().await;
    } else if let Some(done) = stage.join_next().await {
        done.map_err(io::Error::other)??;
    }
    result
}

async fn write_replies<W: AsyncWrite + Unpin>(
    gateway: &McpGateway,
    mut writer: W,
    mut rx: mpsc::Receiver<Queued>,
) -> io::Result<()> {
    let mut buf = Vec::new();
    while let Some(item) = rx.recv().await {
        let mut frame = Frame {
            writer: &mut writer,
            deadline: item.deadline,
        };
        timeout_at(item.deadline, frame.write(gateway, &item.reply, &mut buf))
            .await
            .map_err(|_| timed_out())??;
        if let Some(ack) = item.initialized {
            let _ = ack.send(());
        }
    }
    Ok(())
}
