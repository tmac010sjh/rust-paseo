use paseo_protocol::{
    ClientSessionMessage, decode_client, encode_client,
    frame_transport::{Decoder, Frame, FrameOptions},
};
use serde_json::{Value, json};

#[test]
fn consecutive_patches_preserve_label_presence_across_utf8_splits() {
    let options = FrameOptions {
        chunking: true,
        deflate_raw: false,
    };
    let mut decoder = Decoder::new(options, 1024);
    // The four-byte header leaves 1..=4 payload bytes per fragment. In
    // particular, neither the BOM nor a Unicode scalar need fit in one frame.
    for budget in 5..=8 {
        for (patch, label) in [
            (json!({"label":"东🦀", "enabled":false}), Some(Some("东🦀"))),
            (json!({"label":null}), Some(None)),
            (json!({}), None),
            (json!({"label":""}), Some(Some(""))),
        ] {
            let expected = json!({"type":"session", "message":{
                "type":"hosts.update.request", "requestId":"r", "registrationId":"h", "patch":patch
            }});
            let text = Frame::Text(format!("\u{feff}{expected}"));
            let mut parts: Vec<_> = options.encode(text, budget, 1024).unwrap().collect();
            let last = parts.pop().unwrap();
            assert!(!parts.is_empty());
            for part in parts {
                assert!(decoder.receive(part).unwrap().is_none());
            }
            let frame = decoder.receive(last).unwrap().unwrap().decode().unwrap();
            assert_eq!(frame, Frame::Text(expected.to_string()));
            let message = decode_client(frame.as_bytes()).unwrap();
            let Some(ClientSessionMessage::HostsUpdateRequest(request)) = message.as_session()
            else {
                panic!("wrong patch discriminator");
            };
            assert_eq!(
                request
                    .patch
                    .label
                    .as_ref()
                    .map(|v| v.as_ref().map(String::as_str)),
                label
            );
            let encoded = encode_client(&message).unwrap();
            assert_eq!(serde_json::from_slice::<Value>(&encoded).unwrap(), expected);
            assert_eq!(decode_client(&encoded).unwrap(), message);
        }
    }
}
