//! v0.21 file messages across the application frame boundary. Expected bytes
//! come from literal JSON and wire fields, independently of the Rust codecs.
use paseo_protocol::Optional;
use paseo_protocol::file::{
    self, FileBeginMetadata, FileRequest, FileResponse, FileTransfer, FileTransferEncoding,
    FileTransferFrame,
};
use paseo_protocol::frame_transport::{Decoder, Frame, FrameError, FrameOptions};

const ID: &str = "读🦀";
const ID_BYTES: &[u8; 7] = b"\xe8\xaf\xbb\xf0\x9f\xa6\x80";
const CHUNKING: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: false,
};

fn check_transport(expected: &[u8], make_frame: impl Fn() -> Frame) {
    let len = expected.len();
    let original = make_frame();
    assert_eq!(original.as_bytes(), expected);
    assert!(matches!(
        CHUNKING.encode(make_frame(), 5, len - 1),
        Err(FrameError::Budget)
    ));

    // A one-byte payload splits every UTF-8 sequence and the u16 length field.
    // Also straddle the direct-send threshold and the end of the 7-byte ID.
    for budget in [5, 12, 13, 14, len - 1, len] {
        let mut decoder = Decoder::new(CHUNKING, len);
        let mut short = Decoder::new(CHUNKING, len - 1);
        let mut frames = CHUNKING.encode(make_frame(), budget, len).unwrap();
        let direct = len <= budget;
        let capacity = if direct { len } else { budget - 4 };
        let parts = len.div_ceil(capacity);
        for (i, chunk) in expected.chunks(capacity).enumerate() {
            let wire = frames.next().unwrap();
            let last = i + 1 == parts;
            if direct {
                assert_eq!(wire, original);
            } else {
                let Frame::Binary(bytes) = &wire else {
                    panic!("expected a binary envelope at budget={budget} part={i}");
                };
                let kind = u8::from(matches!(original, Frame::Binary(_)));
                let flags = u8::from(i == 0) | (u8::from(last) << 1);
                assert_eq!(&bytes[..4], &[0x31, 1, kind, flags]);
                assert_eq!(&bytes[4..], chunk, "budget={budget} part={i}");

                // Only the last payload crosses the smaller message budget.
                let result = short.receive(Frame::Binary(bytes.clone()));
                if last {
                    assert!(matches!(result, Err(FrameError::Budget)));
                } else {
                    assert!(result.unwrap().is_none());
                }
            }
            let inbound = decoder.receive(wire).unwrap();
            if last {
                assert_eq!(inbound.unwrap().decode().unwrap(), original);
            } else {
                assert!(
                    inbound.is_none(),
                    "early delivery at budget={budget} part={i}"
                );
            }
        }
        assert!(frames.next().is_none());
    }
}

#[test]
fn explorer_preserves_both_accent_forms_and_counts_unescaped_content_bytes() {
    let path = "目录/é/e\u{301}🦀.txt";
    let content = "é\0e\u{301}🦀";
    assert_eq!((path.chars().count(), path.len()), (12, 21));
    assert_eq!((content.chars().count(), content.len()), (5, 10));

    let read = concat!(
        r#"{"type":"session","message":{"type":"file_explorer_request","cwd":"/库","#,
        r#""path":"$path","mode":"file","requestId":"读🦀","acceptBinary":true,"maxBytes":10}}"#,
    )
    .replace("$path", path);
    let reply = concat!(
        r#"{"type":"session","message":{"type":"file_explorer_response","payload":{"cwd":"/库","#,
        r#""path":"$path","mode":"file","directory":null,"file":{"path":"$path","kind":"text","#,
        r#""encoding":"utf-8","content":"é\u0000e"#,
        "\u{301}",
        r#"🦀","size":10,"modifiedAt":"now"},"#,
        r#""error":null,"requestId":"读🦀"}}}"#,
    )
    .replace("$path", path);
    assert_eq!((read.len(), reply.len()), (175, 314));
    let request = file::decode_client(read.as_bytes()).unwrap();
    let response = file::decode_daemon(reply.as_bytes()).unwrap();
    assert!(response.is_response_to(&request));
    let FileRequest::Explorer(query) = &request else {
        panic!()
    };
    assert_eq!(query.path.as_ref().unwrap(), path);
    assert_eq!(query.max_bytes.as_ref().unwrap().get(), 10);
    let FileResponse::Explorer(result) = &response else {
        panic!()
    };
    let inline = result.file.as_ref().unwrap();
    assert_eq!(inline.path, path);
    assert_eq!(inline.content.as_ref().unwrap(), content);
    assert_eq!(inline.size.as_u64(), Some(10));

    check_transport(read.as_bytes(), || {
        Frame::Text(String::from_utf8(file::encode_client(&request).unwrap()).unwrap())
    });
    check_transport(reply.as_bytes(), || {
        Frame::Text(String::from_utf8(file::encode_daemon(&response).unwrap()).unwrap())
    });
    for cut in 0..read.len() {
        assert!(
            file::decode_client(&read.as_bytes()[..cut]).is_err(),
            "read {cut}"
        );
    }
    for cut in 0..reply.len() {
        assert!(
            file::decode_daemon(&reply.as_bytes()[..cut]).is_err(),
            "reply {cut}"
        );
    }
}

fn check_transfer(frame: FileTransferFrame<'_>, expected: &[u8]) {
    check_transport(expected, || Frame::Binary(frame.encode().unwrap()));
    let decoded = FileTransferFrame::decode(expected).unwrap();
    assert_eq!(decoded, frame);
    assert_eq!(decoded.encode().unwrap(), expected);

    // Chunk has no payload length. Every prefix past the ID is a complete
    // chunk, even if empty or ending partway through a UTF-8 scalar.
    let header = 2 + usize::from(expected[1]);
    for cut in 0..expected.len() {
        let prefix = &expected[..cut];
        let actual = FileTransferFrame::decode(prefix);
        if let FileTransfer::Chunk(data) = frame.body
            && cut >= header
        {
            let shorter = actual.unwrap();
            assert_eq!(shorter.request_id, frame.request_id);
            assert_eq!(shorter.body, FileTransfer::Chunk(&data[..cut - header]));
            assert_eq!(shorter.encode().unwrap(), prefix);
        } else {
            assert_eq!(actual, None, "opcode={:#x} cut={cut}", expected[0]);
        }
    }
}

#[test]
fn begin_uses_big_endian_json_byte_length_across_255_and_256() {
    // Same visible filename. The two headers were checked with the v0.21 SDK.
    for (accent, length) in [("é", 255_u16), ("e\u{301}", 256)] {
        let name = format!("{}读🦀{accent}.txt", "📄".repeat(34));
        let json = format!(
            r#"{{"mime":"text/plain","size":0,"encoding":"utf-8","modifiedAt":"now","revision":"v\u0000一","fileName":"{name}"}}"#
        );
        assert_eq!(json.len(), usize::from(length));
        let frame = FileTransferFrame {
            request_id: ID,
            body: FileTransfer::Begin(FileBeginMetadata {
                mime: "text/plain".into(),
                size: 0_u64.try_into().unwrap(),
                encoding: FileTransferEncoding::Utf8,
                modified_at: "now".into(),
                revision: Optional::Present("v\0一".into()),
                file_name: Optional::Present(name),
            }),
        };
        let mut expected = [
            &[0x10, 7][..],
            ID_BYTES,
            &length.to_be_bytes(),
            json.as_bytes(),
        ]
        .concat();
        check_transfer(frame, &expected);
        for wrong in [json.chars().count() as u16, length - 1, length + 1] {
            expected[9..11].copy_from_slice(&wrong.to_be_bytes());
            assert!(
                FileTransferFrame::decode(&expected).is_none(),
                "length={wrong}"
            );
        }
    }
}

#[test]
fn chunk_preserves_empty_nul_and_arbitrary_payload_prefixes() {
    let mut seed = 0x15f0_0021_u32;
    let mut data = b"\0\xff\0\x31\xf0\x9f\xa6\x80\0".to_vec();
    for _ in 0..32 {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        data.push((seed >> 24) as u8);
    }
    // With the 9-byte header, straddle two 8-byte and three 9-byte payloads.
    for len in [0, 1, 6, 7, 8, 9, 17, 18, 19, data.len()] {
        let frame = FileTransferFrame {
            request_id: ID,
            body: FileTransfer::Chunk(&data[..len]),
        };
        let mut expected = [&[0x11, 7][..], ID_BYTES, &data[..len]].concat();
        check_transfer(frame, &expected);
        expected[1] = 6; // Full buffer, but the ID ends inside the emoji.
        assert!(FileTransferFrame::decode(&expected).is_none());
    }
}

#[test]
fn end_request_id_limit_is_in_bytes_even_with_an_embedded_nul() {
    for (suffix, len) in [("é", 254), ("\0é", 255), ("\0e\u{301}", 256)] {
        let id = "🦀".repeat(63) + suffix;
        assert_eq!(id.len(), len);
        assert!(id.chars().count() < 255);
        let frame = FileTransferFrame {
            request_id: &id,
            body: FileTransfer::End,
        };
        if len == 256 {
            assert!(frame.encode().is_err());
        } else {
            let mut expected = [&[0x12, len as u8][..], id.as_bytes()].concat();
            check_transfer(frame, &expected);
            expected.push(0);
            assert!(FileTransferFrame::decode(&expected).is_none());
        }
    }
}
