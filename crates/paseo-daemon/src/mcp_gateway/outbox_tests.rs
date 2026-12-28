use super::*;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader, duplex},
    time::{advance, sleep},
};

#[tokio::test]
async fn outbox_exact_limit_escape_and_utf8() {
    let n = (MAX_RESULT_BYTES - 82) / 2;
    for (value, ok) in [
        (Value::String("x".repeat(n)), true),
        (Value::String(format!("{}\n", "x".repeat(n - 2))), false),
        (Value::String("\"".repeat(1024 * 1024)), false),
        (
            json!({"x":format!("{}界\n\r\t\u{0001}\"\\", "a".repeat(CHUNK-7)),"f":[null,false,3.125]}),
            true,
        ),
        (json!("\"".repeat(10000)), true),
        (json!(null), true),
        (json!({"mixed":"\u{0007}字\"\\\n".repeat(8192)}), true),
    ] {
        let id = json!("i\"\\\n界");
        let text = serde_json::to_string(&value).unwrap();
        let expected = json!({"content":[{"type":"text","text":text}],"isError":false,"structuredContent":value});
        let size = serde_json::to_vec(&expected).unwrap().len();
        assert_eq!(size <= MAX_RESULT_BYTES, ok);
        if text.len() == n + 2 {
            assert_eq!(size, MAX_RESULT_BYTES + usize::from(!ok));
        }
        let response = direct(id.clone(), Ok(value.clone()));
        if ok {
            assert_eq!(response["result"], expected);
        } else {
            assert_eq!(
                response["result"]["structuredContent"]["error"]["code"],
                "RESULT_TOO_LARGE"
            );
        }
        let g = McpGateway::new([], 1, Duration::from_secs(1)).unwrap();
        let (out, rx) = Outbox::new();
        let (writer, client) = duplex(8192);
        out.call(
            Reply::tool(id, Ok(value)),
            g.state.replies.clone().try_acquire_owned().unwrap(),
        )
        .await;
        drop(out);
        let mut c = BufReader::new(client);
        let (done, wire) = tokio::join!(write_replies(&g, writer, rx), async {
            let mut bytes = Vec::new();
            assert_ne!(c.read_until(b'\n', &mut bytes).await.unwrap(), 0);
            serde_json::from_slice::<Value>(&bytes).unwrap()
        });
        done.unwrap();
        assert_eq!(wire, response);
        assert_eq!(
            c.read_u8().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FaultMode {
    Write,
    Timeout,
    Expired,
    Flush,
}

struct Fault {
    accepted: Arc<AtomicUsize>,
    cut: usize,
    mode: FaultMode,
    polls: Arc<AtomicUsize>,
}
impl AsyncWrite for Fault {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        let at = self.accepted.load(Ordering::Relaxed);
        if at == self.cut && self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
            if self.mode == FaultMode::Write {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            return Poll::Pending;
        }
        let n = if at < self.cut {
            (self.cut - at).min(b.len())
        } else {
            b.len()
        };
        self.accepted.fetch_add(n, Ordering::Relaxed);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.mode == FaultMode::Flush && self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(start_paused = true)]
async fn outbox_first_fault() {
    let first_bytes = serde_json::to_vec(&direct(json!(0), Ok(json!("x".repeat(1024)))))
        .unwrap()
        .len()
        + 1;
    // The transport would recover on its next poll. The writer must never
    // retry the damaged frame or start another response, even on flush failure.
    use FaultMode::*;
    for mode in [Write, Timeout, Expired, Flush] {
        let g = McpGateway::new([], 1, Duration::from_secs(1)).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let polls = Arc::new(AtomicUsize::new(0));
        let writer = Fault {
            accepted: accepted.clone(),
            cut: if mode == Flush {
                usize::MAX
            } else {
                first_bytes / 2
            },
            mode,
            polls: polls.clone(),
        };
        let (out, rx) = Outbox::new();
        for i in 0..2 {
            out.call(
                Reply::tool(json!(i), Ok(json!("x".repeat(1024)))),
                g.state.replies.clone().try_acquire_owned().unwrap(),
            )
            .await;
        }
        out.control(Reply::Json(json!({"id":"ping"})), false)
            .await
            .unwrap();
        if mode == Expired {
            advance(RESPONSE_WRITE_TIMEOUT).await;
        }
        let e = pump(&g, writer, rx, true).await.unwrap_err();
        assert_eq!(
            e.kind(),
            if matches!(mode, Write | Flush) {
                io::ErrorKind::BrokenPipe
            } else {
                io::ErrorKind::TimedOut
            }
        );
        assert_eq!(
            accepted.load(Ordering::Relaxed),
            match mode {
                Expired => 0,
                Flush => first_bytes,
                Write | Timeout => first_bytes / 2,
            }
        );
        assert_eq!(polls.load(Ordering::Relaxed), usize::from(mode != Expired));
        assert_eq!(g.state.replies.available_permits(), MAX_CONNECTION_REQUESTS);
        assert_eq!(out.controls.available_permits(), CONTROL_SLOTS);
    }
}

#[tokio::test(start_paused = true)]
async fn outbox_queue_deadline() {
    let g = McpGateway::new([], 1, Duration::from_secs(1)).unwrap();
    let (out, rx) = Outbox::new();
    for _ in 0..2 {
        out.control(Reply::Json(json!("x".repeat(61))), false)
            .await
            .unwrap();
    }
    let (writer, mut reader) = duplex(32);
    let start = Instant::now();
    let (result, ()) = tokio::join!(pump(&g, writer, rx, true), async {
        sleep(Duration::from_secs(9)).await;
        reader.read_exact(&mut [0; 64]).await.unwrap();
    });
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert!(start.elapsed() < Duration::from_secs(11));
    assert_eq!(out.controls.available_permits(), CONTROL_SLOTS);
}

#[tokio::test]
async fn outbox_prefetch_only_holds_one_extra_escaped_frame() {
    let g = McpGateway::new([], 1, Duration::from_secs(1)).unwrap();
    let (out, rx) = Outbox::new();
    for id in 1..=4 {
        out.call(
            Reply::tool(json!(id), Ok(Value::String("\\".repeat(CHUNK)))),
            g.state.replies.clone().try_acquire_owned().unwrap(),
        )
        .await;
    }
    let (tx, mut ready) = mpsc::channel(1);
    let mut preparing = std::pin::pin!(prefetch(rx, tx));
    for expected in 1..=4 {
        // Poll until blocked: no scheduling assumptions or sleeps. The head
        // moved to 'ready', but no further entries left the raw FIFO.
        assert!(futures_util::poll!(&mut preparing).is_pending());
        assert_eq!(out.tx.max_capacity() - out.tx.capacity(), 4 - expected);
        let item = ready.try_recv().unwrap();
        let Reply::Success { id, raw } = item.reply else {
            panic!("expected success")
        };
        assert_eq!(id, expected);
        assert_eq!(raw.escaped.unwrap(), serde_json::to_vec(&raw.json).unwrap());
    }
    drop(out);
    preparing.await.unwrap();
    assert_eq!(g.state.replies.available_permits(), MAX_CONNECTION_REQUESTS);
}

#[path = "outbox_drain_tests.rs"]
mod outbox_drain_tests;
