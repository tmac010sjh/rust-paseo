//! Bounded HTTP admission shared by health probes and WebSocket connections.
//! Keep tungstenite's parser and handshake validation for the existing WS path.

use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::{
            machine::TryParse,
            server::{Request, create_response, write_response},
        },
        http::{StatusCode, header::AUTHORIZATION},
        protocol::{Role, WebSocketConfig},
    },
};

use crate::{auth::LocalCredential, lifecycle::metrics::RuntimeMetrics};

const MAX_HEADER_BYTES: usize = 16 * 1024;

/// The caller applies the existing connection semaphore and handshake deadline.
/// A bounded pre-read also preserves pipelined WS frames after the HTTP header.
pub(crate) async fn accept<S>(
    mut stream: S,
    config: WebSocketConfig,
    credential: Option<&LocalCredential>,
    metrics: Option<&Arc<RuntimeMetrics>>,
) -> Option<WebSocketStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut bytes = Vec::with_capacity(1024);
    let (size, request) = loop {
        if let Some(request) = Request::try_parse(&bytes).ok()? {
            break request;
        }
        let remaining = MAX_HEADER_BYTES.checked_sub(bytes.len())?;
        if remaining == 0 {
            return None;
        }
        let mut chunk = [0; 1024];
        let limit = remaining.min(chunk.len());
        let count = stream.read(&mut chunk[..limit]).await.ok()?;
        if count == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..count]);
    };
    if request.uri().path() == "/health" {
        let mut authorization = request.headers().get_all(AUTHORIZATION).iter();
        let authorized = authorization
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .is_some_and(|token| credential.is_some_and(|credential| credential.matches(token)))
            && authorization.next().is_none();
        let (status, body) = if !authorized {
            (
                StatusCode::UNAUTHORIZED,
                "{\"error\":\"unauthorized\"}".to_owned(),
            )
        } else if let Some(metrics) = metrics {
            let (status, snapshot) = metrics.health_response();
            (
                StatusCode::from_u16(status).ok()?,
                serde_json::to_string(&snapshot).ok()?,
            )
        } else {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "{\"error\":\"health unavailable\"}".to_owned(),
            )
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.ok()?;
        stream.shutdown().await.ok()?;
        return None;
    }
    // This validates Connection/Upgrade/version/key exactly as the original
    // tungstenite accept path did, before any session or hello is admitted.
    let response = create_response(&request).ok()?;
    let mut encoded = Vec::new();
    write_response(&mut encoded, &response).ok()?;
    stream.write_all(&encoded).await.ok()?;
    stream.flush().await.ok()?;
    Some(
        WebSocketStream::from_partially_read(
            stream,
            bytes.split_off(size),
            Role::Server,
            Some(config),
        )
        .await,
    )
}
