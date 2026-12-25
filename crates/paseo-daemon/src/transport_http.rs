//! Bounded HTTP admission shared by health probes and WebSocket connections.
//! Keep tungstenite's parser and handshake validation for the existing WS path.

use std::{collections::HashSet, sync::Arc};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::{
            machine::TryParse,
            server::{Request, create_response, write_response},
        },
        http::{
            StatusCode,
            header::{AUTHORIZATION, SEC_WEBSOCKET_PROTOCOL},
        },
        protocol::{Role, WebSocketConfig},
    },
};

use crate::{auth::LocalCredential, lifecycle::metrics::RuntimeMetrics};

const MAX_HEADER_BYTES: usize = 16 * 1024;

/// Match Node's selection order after validating the complete RFC token list.
/// Bearer text is opaque here: hello remains the only session admission path.
fn select_protocol(request: &Request, has_password: bool) -> Result<Option<&str>, ()> {
    let mut seen = HashSet::new();
    let mut selected = None;
    for header in request.headers().get_all(SEC_WEBSOCKET_PROTOCOL) {
        for protocol in header.to_str().map_err(|_| ())?.split(',') {
            let protocol = protocol.trim_matches([' ', '\t']);
            if protocol.is_empty()
                || !protocol.bytes().all(|b| {
                    b.is_ascii_alphanumeric()
                        || matches!(
                            b,
                            b'!' | b'#'
                                | b'$'
                                | b'%'
                                | b'&'
                                | b'\''
                                | b'*'
                                | b'+'
                                | b'-'
                                | b'.'
                                | b'^'
                                | b'_'
                                | b'`'
                                | b'|'
                                | b'~'
                        )
                })
                || !seen.insert(protocol)
            {
                return Err(());
            }
            if selected.is_none() && (!has_password || protocol.starts_with("paseo.bearer.")) {
                selected = Some(protocol);
            }
        }
    }
    Ok(selected)
}

/// The caller applies the existing connection semaphore and handshake deadline.
/// A bounded pre-read also preserves pipelined WS frames after the HTTP header.
pub(crate) async fn accept<S>(
    mut stream: S,
    upgrade: Option<WebSocketConfig>,
    credential: Option<&LocalCredential>,
    has_password: bool,
    metrics: Option<&Arc<RuntimeMetrics>>,
) -> Option<(WebSocketStream<S>, Option<String>)>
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
    let path = request.uri().path();
    if matches!(
        path,
        "/health" | "/metrics" | "/diagnostics" | "/diagnostics/timeline"
    ) {
        let mut authorization = request.headers().get_all(AUTHORIZATION).iter();
        let authorized = authorization
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .is_some_and(|token| credential.is_some_and(|credential| credential.matches(token)))
            && authorization.next().is_none();
        let (status, content_type, body) = if !authorized {
            (
                StatusCode::UNAUTHORIZED,
                "application/json",
                "{\"error\":\"unauthorized\"}".to_owned(),
            )
        } else if let Some(metrics) = metrics {
            match path {
                "/metrics" => (
                    StatusCode::OK,
                    "text/plain; version=0.0.4; charset=utf-8",
                    metrics.prometheus_text(),
                ),
                "/diagnostics/timeline" => (
                    StatusCode::from_u16(metrics.health_response().0).ok()?,
                    "application/json",
                    serde_json::to_string(&metrics.timeline_snapshot()).ok()?,
                ),
                "/diagnostics" => {
                    let (status, snapshot) = metrics.diagnostics_response();
                    (
                        StatusCode::from_u16(status).ok()?,
                        "application/json",
                        serde_json::to_string(&snapshot).ok()?,
                    )
                }
                _ => {
                    let (status, snapshot) = metrics.health_response();
                    (
                        StatusCode::from_u16(status).ok()?,
                        "application/json",
                        serde_json::to_string(&snapshot).ok()?,
                    )
                }
            }
        } else {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "application/json",
                "{\"error\":\"health unavailable\"}".to_owned(),
            )
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.ok()?;
        stream.shutdown().await.ok()?;
        return None;
    }
    // Reserve slots never upgrade, even if a session ends during the pre-read.
    let Some(config) = upgrade else {
        stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.ok()?;
        stream.shutdown().await.ok()?;
        return None;
    };
    // This validates Connection/Upgrade/version/key exactly as the original
    // tungstenite accept path did, before any session or hello is admitted.
    let mut response = create_response(&request).ok()?;
    let protocol = match select_protocol(&request, has_password) {
        Ok(protocol) => protocol,
        Err(()) => {
            stream
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .ok()?;
            stream.shutdown().await.ok()?;
            return None;
        }
    };
    if let Some(protocol) = protocol {
        response
            .headers_mut()
            .insert(SEC_WEBSOCKET_PROTOCOL, protocol.parse().ok()?);
    }
    let user_agent = request
        .headers()
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.chars().take(1024).collect());
    let mut encoded = Vec::new();
    write_response(&mut encoded, &response).ok()?;
    stream.write_all(&encoded).await.ok()?;
    stream.flush().await.ok()?;
    Some((
        WebSocketStream::from_partially_read(
            stream,
            bytes.split_off(size),
            Role::Server,
            Some(config),
        )
        .await,
        user_agent,
    ))
}
