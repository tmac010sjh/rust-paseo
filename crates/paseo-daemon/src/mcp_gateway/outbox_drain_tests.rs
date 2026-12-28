use super::*;

#[tokio::test]
async fn lookahead_drains_large_catalog_and_plain_response_in_order_before_eof() {
    let tools = (0..32).map(|n| {
        crate::mcp_gateway::Tool::new(
            format!("t{n:02}"),
            "x".repeat(600),
            json!({"type":"object","properties":{}}),
            |_| async { Ok(Value::Null) },
        )
    });
    let g = McpGateway::new(tools, 1, Duration::from_secs(1)).unwrap();
    let permits = g.state.replies.available_permits();
    let (out, rx) = Outbox::new();
    out.control(Reply::List(json!("catalog")), false)
        .await
        .unwrap();
    let text = json!("z".repeat(CHUNK + 1));
    out.call(
        Reply::tool(json!("done"), Ok(text.clone())),
        g.state.replies.clone().try_acquire_owned().unwrap(),
    )
    .await;
    assert_eq!(g.state.replies.available_permits(), permits - 1);
    drop(out);
    let (writer, mut client) = duplex(512);
    let mut buf = Vec::new();
    let (done, bytes) = tokio::join!(pump(&g, writer, rx, true), client.read_to_end(&mut buf));
    done.unwrap();
    assert!(bytes.unwrap() > 2 * CHUNK);
    assert_eq!(buf.last(), Some(&b'\n'));
    let frames = std::str::from_utf8(&buf)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(frames.len(), 2);
    assert_eq!(
        frames[0],
        json!({"jsonrpc":"2.0","id":"catalog","result":{"tools":g.tools.values().collect::<Vec<_>>()}})
    );
    assert_eq!(frames[1], direct(json!("done"), Ok(text)));
    assert_eq!(g.state.replies.available_permits(), permits);
}

#[tokio::test(start_paused = true)]
async fn expired_flush_and_abandoned_prefetch_release_their_tickets() {
    let mut wire = Vec::new();
    let mut frame = Frame {
        writer: &mut wire,
        deadline: Instant::now() + Duration::from_secs(1),
    };
    frame.bytes(b"one").await.unwrap();
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        frame.flush().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(wire, b"one");
    let (out, rx) = Outbox::new();
    let permits = Arc::new(Semaphore::new(1));
    out.call(
        Reply::Json(json!(null)),
        permits.clone().try_acquire_owned().unwrap(),
    )
    .await;
    let (tx, ready) = mpsc::channel(1);
    drop(ready);
    prefetch(rx, tx).await.unwrap();
    assert_eq!(permits.available_permits(), 1);
    assert!(out.tx.is_closed());
}
