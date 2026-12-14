//! Synthetic requests cross real loopback WS and the daemon's secure data socket.
use super::*;
use paseo_protocol::frame_transport::{Decoder, Frame as AppFrame, FrameOptions};
use paseo_relay::channel::{ChannelEvent, max_secured_plaintext_byte_length};

const BOTH: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: true,
};

fn offer(options: FrameOptions) -> Value {
    let mut message = hello(Some(TOKEN));
    message["capabilities"] = json!({
        "frame_codecs": if options.deflate_raw { vec!["unsupported", "deflate-raw"] } else { vec!["unknown"] },
        "binary_chunking_v1": options.chunking,
    });
    message
}

fn request(id: &str) -> AppFrame {
    AppFrame::Text(
        json!({"type":"session","message":{"type":"project.list.request","requestId":id}})
            .to_string(),
    )
}

fn check_response(message: AppFrame, id: &str) {
    let AppFrame::Text(message) = message else {
        panic!("text response expected")
    };
    let response: Value = serde_json::from_str(&message).unwrap();
    assert_eq!(response["message"]["type"], "project.list.response");
    assert!(response["message"]["payload"]["requestId"] == id);
}

// Enough entropy to require multiple application chunks after compression.
fn synthetic_id(bytes: usize) -> String {
    let mut seed = 0x12345678_u32;
    (0..bytes)
        .map(|_| {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            char::from(b'a' + (seed >> 28) as u8)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_chunks_are_individually_sealed_and_obey_the_ciphertext_budget() {
    const WIRE: usize = 96 * 1024;
    let limits = RelayLimits {
        max_wire_bytes: NonZeroUsize::new(WIRE).unwrap(),
        ..Default::default()
    };
    let fixture = Fixture::new(true, SessionServerConfig::default(), limits).await;
    let mut control = fixture.socket().await;
    let socket = fixture.announce(&mut control, "chunked").await;
    let (mut transport, mut endpoint) =
        handshake_with_limit(socket, &fixture.daemon, false, WIRE).await;
    assert!(endpoint.binary_ciphertext());
    transport
        .send(endpoint.encode_text(&offer(BOTH).to_string()).unwrap())
        .await
        .unwrap();
    let ready = timeout(WAIT, transport.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(ready, WireFrame::Binary(_)));
    let ChannelEvent::Frame(info) = endpoint.receive(&ready).unwrap() else {
        panic!()
    };
    assert_eq!(info.kind, FrameKind::Text);
    let initial: Value = serde_json::from_slice(&info.data).unwrap();
    assert_eq!(initial["message"]["payload"]["status"], "server_info");
    let features = &initial["message"]["payload"]["features"];
    assert_eq!(features["frameCodecs"], json!(["deflate-raw"]));
    assert_eq!(features["binaryChunkingV1"], true);

    let maximum = 1024 * 1024;
    let frame_bytes = max_secured_plaintext_byte_length(WIRE as u64) as usize;
    let id = synthetic_id(384 * 1024);
    let mut sent = 0;
    for part in BOTH.encode(request(&id), frame_bytes, maximum).unwrap() {
        let AppFrame::Binary(data) = part else {
            panic!("expected compressed request")
        };
        assert_eq!(data[3] & 4, 4);
        let wire = endpoint.encode(&Frame::binary(data)).unwrap();
        assert!(wire.byte_length() <= WIRE);
        transport.send(wire).await.unwrap();
        sent += 1;
    }
    assert!(sent >= 3);
    let mut decoder = Decoder::new(BOTH, maximum);
    let mut received = 0;
    loop {
        let wire = timeout(WAIT, transport.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(wire.byte_length() <= WIRE);
        let ChannelEvent::Frame(frame) = endpoint.receive(&wire).unwrap() else {
            panic!()
        };
        assert_eq!(frame.kind, FrameKind::Binary);
        assert_eq!(&frame.data[..3], &[0x31, 1, 0]);
        assert_eq!(frame.data[3] & 4, 4);
        if received == 0 {
            assert_eq!(frame.data.len(), frame_bytes);
            assert!(frame.data.len() > paseo_relay::protected_records::MAX_CHUNK_DATA_BYTES);
        }
        received += 1;
        if let Some(assembled) = decoder.receive(AppFrame::Binary(frame.data)).unwrap() {
            check_response(assembled.decode().unwrap(), &id);
            break;
        }
    }
    assert!(received >= 3);
    // The next nonce still carries plain text in an outer binary record.
    let mut channel = SecureChannel::from_parts(transport, endpoint);
    healthy_rpc(&mut channel).await;
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn protected_base64_records_can_carry_negotiated_binary_envelopes() {
    use paseo_relay::{
        base64,
        channel::NOISE_PROLOGUE,
        noise::HandshakeState,
        protected_records::{decode_protected_record, encode_protected_record},
    };

    async fn receive_text(socket: &mut Socket) -> String {
        let Some(Ok(Message::Text(text))) = timeout(WAIT, socket.next()).await.unwrap() else {
            panic!("expected a text WebSocket message")
        };
        text.to_string()
    }

    let fixture = Fixture::standard(true).await;
    let mut control = fixture.socket().await;
    let mut socket = fixture.announce(&mut control, "base64-codec").await;
    // The regular client helper always offers binary ciphertext. Request Base64
    // in the authenticated Noise parameters, independently of the app hello.
    let mut noise = HandshakeState::initiator(fixture.daemon.public_key, NOISE_PROLOGUE, None);
    let message = noise.write_message(&[1, 0]).unwrap();
    let hello = json!({"type":"e2ee_hello", "key":"route",
        "protected":{"v":1,"message":base64::encode(&message)}});
    socket.send(Message::text(hello.to_string())).await.unwrap();
    let ready: Value = serde_json::from_str(&receive_text(&mut socket).await).unwrap();
    assert_eq!(ready["type"], "e2ee_ready");
    let reply = base64::decode(ready["protected"]["message"].as_str().unwrap()).unwrap();
    assert_eq!(noise.read_message(&reply).unwrap(), [1, 0]);
    let mut keys = noise.split().unwrap();

    let id = "🦀".repeat(1024);
    let mut frames = BOTH.encode(request(&id), 8192, 8192).unwrap();
    let Some(AppFrame::Binary(encoded)) = frames.next() else {
        panic!("expected a compressed request")
    };
    assert!(frames.next().is_none());
    assert_eq!(&encoded[..4], &[0x31, 1, 0, 7]);
    for frame in [Frame::text(offer(BOTH).to_string()), Frame::binary(encoded)] {
        let record = encode_protected_record(frame.kind, &frame.data, &mut keys.send).unwrap();
        socket
            .send(Message::text(base64::encode(&record)))
            .await
            .unwrap();
        let record = base64::decode(&receive_text(&mut socket).await).unwrap();
        let response = decode_protected_record(&record, &mut keys.receive).unwrap();
        assert_eq!(response.kind, frame.kind);
        if frame.kind == FrameKind::Text {
            let info: Value = serde_json::from_slice(&response.data).unwrap();
            let payload = &info["message"]["payload"];
            assert_eq!(payload["status"], "server_info");
            assert_eq!(payload["features"]["frameCodecs"], json!(["deflate-raw"]));
        } else {
            assert_eq!(&response.data[..4], &[0x31, 1, 0, 7]);
            let reply = Decoder::new(BOTH, 8192)
                .receive(AppFrame::Binary(response.data))
                .unwrap()
                .unwrap();
            check_response(reply.decode().unwrap(), &id);
        }
    }
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn protected_ciphertext_alone_never_enables_compression_and_old_peers_stay_plain() {
    let fixture = Fixture::standard(true).await;
    let mut control = fixture.socket().await;
    let mut old = fixture.healthy(&mut control, "legacy-offer", false).await;
    assert!(old.endpoint().binary_ciphertext());
    let id = "z".repeat(4096);
    call(
        &mut old,
        json!({"type":"project.list.request","requestId":id}),
    )
    .await;
    let mut bad = fixture.healthy(&mut control, "not-negotiated", false).await;
    bad.send(&Frame::binary([0x31, 1, 0, 7, 3, 0]))
        .await
        .unwrap();
    assert!(
        timeout(WAIT, bad.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    healthy_rpc(&mut old).await;
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn direct_codec_can_be_negotiated_without_chunking_and_plain_fallback_is_per_socket() {
    let fixture = Fixture::standard(true).await;
    let mut control = fixture.socket().await;
    for options in [
        BOTH,
        FrameOptions::default(),
        FrameOptions {
            chunking: false,
            deflate_raw: true,
        },
        FrameOptions {
            chunking: true,
            deflate_raw: false,
        },
    ] {
        let (mut socket, info) = local_hello(&fixture, &offer(options)).await;
        assert_eq!(info.unwrap()["message"]["payload"]["status"], "server_info");
        let id = "x中🦀".repeat(1300);
        let frames: Vec<_> = options.encode(request(&id), 32, 65536).unwrap().collect();
        assert_eq!(frames.len() > 1, options.chunking);
        for frame in frames {
            socket
                .send(match frame {
                    AppFrame::Text(text) => Message::text(text),
                    AppFrame::Binary(bytes) => Message::Binary(bytes.into()),
                })
                .await
                .unwrap();
        }
        let response = timeout(WAIT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(response.is_binary(), options.deflate_raw);
        let frame = match response {
            Message::Binary(bytes) => {
                assert_eq!(&bytes[..4], &[0x31, 1, 0, 7]);
                AppFrame::Binary(bytes.to_vec())
            }
            Message::Text(text) => AppFrame::Text(text.to_string()),
            _ => panic!("expected session response"),
        };
        let message = Decoder::new(options, 65536)
            .receive(frame)
            .unwrap()
            .unwrap()
            .decode()
            .unwrap();
        check_response(message, &id);
        local_healthy_rpc(&mut socket).await;
    }
    pong(&mut control).await;
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_interrupted_or_over_budget_frames_close_only_their_connection() {
    let mut config = SessionServerConfig::default();
    config.transport.message_bytes = NonZeroUsize::new(8192).unwrap();
    let fixture = Fixture::new(true, config, RelayLimits::default()).await;
    let _control = fixture.socket().await;
    let (mut healthy, _) = local_hello(&fixture, &hello(Some(TOKEN))).await;
    let bomb = BOTH
        .encode(request(&"a".repeat(32768)), 8192, 65536)
        .unwrap()
        .next()
        .unwrap();
    for frames in [
        vec![Message::binary(vec![0x31, 1, 0, 7, 0xff])],
        vec![Message::binary(vec![0x31, 1, 0, 3, 0xff])],
        vec![
            Message::binary(vec![0x31, 1, 0, 1, 1]),
            Message::text("{\"type\":\"ping\"}"),
        ],
        vec![Message::binary(bomb.as_bytes().to_vec())],
        vec![
            Message::binary([&[0x31, 1, 0, 1][..], &[1; 5000]].concat()),
            Message::binary([&[0x31, 1, 0, 2][..], &[2; 5000]].concat()),
        ],
    ] {
        let (mut socket, info) = local_hello(&fixture, &offer(BOTH)).await;
        assert!(info.is_some());
        for frame in frames {
            socket.send(frame).await.unwrap();
        }
        let Some(Ok(Message::Close(Some(close)))) = timeout(WAIT, socket.next()).await.unwrap()
        else {
            panic!("expected protocol close")
        };
        assert_eq!(u16::from(close.code), 1002);
        local_healthy_rpc(&mut healthy).await;
    }
    let (mut partial, _) = local_hello(&fixture, &offer(BOTH)).await;
    partial
        .send(Message::binary(vec![0x31, 1, 0, 5, 1]))
        .await
        .unwrap();
    partial.close(None).await.unwrap();
    local_healthy_rpc(&mut healthy).await;
    timeout(WAIT, fixture.server.shutdown())
        .await
        .unwrap()
        .unwrap();
}
