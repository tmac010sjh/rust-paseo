//! A fresh loopback connection for each public framing outcome.
use super::*;
use std::io;

async fn exchange(frame: &[u8]) -> (io::Result<()>, Vec<u8>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let gateway = McpGateway::new([], 1, Duration::from_secs(1)).unwrap();
    let local = crate::auth::LocalCredential::from_token(&"x".repeat(43)).unwrap();
    client.write_all(frame).await.unwrap();
    client.shutdown().await.unwrap();
    let result = serve_authenticated_mcp(server, gateway, local).await;
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    (result, response)
}

#[tokio::test]
async fn abandoned_and_oversized_initial_frames_close_without_a_partial_reply() {
    for frame in [
        vec![],
        b"{}".to_vec(),
        [vec![b' '; 4096], vec![b'\n']].concat(),
        b"{\n".to_vec(),
    ] {
        let (result, response) = exchange(&frame).await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert!(response.is_empty());
    }
}

#[tokio::test]
async fn invalid_requests_have_one_correlated_error_and_notifications_are_silent() {
    for (request, expected) in [
        (
            json!({}),
            error_response(Value::Null, -32600, "Invalid Request"),
        ),
        (
            json!({"jsonrpc":"2.0","method":true}),
            error_response(Value::Null, -32600, "Invalid Request"),
        ),
        (
            json!({"jsonrpc":"1.0","method":"paseo/authenticate","id":7}),
            error_response(json!(7), -32001, "Unauthorized"),
        ),
        (
            json!({"jsonrpc":"2.0","method":"initialize","id":"call"}),
            error_response(json!("call"), -32001, "Unauthorized"),
        ),
    ] {
        let (result, response) = exchange(format!("{request}\n").as_bytes()).await;
        result.unwrap();
        assert_eq!(response, format!("{expected}\n").as_bytes());
    }
    let (result, response) =
        exchange(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n").await;
    result.unwrap();
    assert!(response.is_empty());
}
