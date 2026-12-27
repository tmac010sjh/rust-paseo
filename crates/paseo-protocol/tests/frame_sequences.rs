use paseo_protocol::frame_transport::{Decoder, Frame, FrameError, FrameOptions};

#[test]
fn every_short_fragment_sequence_agrees_with_a_bounded_text_buffer() {
    // Initial, middle, final, single-envelope and direct delivery. The model
    // stores only unfinished text. An error discards the whole connection.
    let options = FrameOptions {
        chunking: true,
        deflate_raw: false,
    };
    for case in 0..5usize.pow(4) {
        let mut decoder = Decoder::new(options, 2);
        let mut pending = String::new();
        for (step, byte) in b"abcd".iter().copied().enumerate() {
            let action = (case / 5usize.pow(step as u32) % 5) as u8;
            let text = char::from(byte).to_string();
            let input = if action == 4 {
                Frame::Text(text.clone())
            } else {
                Frame::Binary(vec![0x31, 1, 0, action, byte])
            };
            let expected = match (pending.is_empty(), action) {
                (true, 3 | 4) => Ok(Some(Frame::Text(text))),
                (true, 1) => {
                    pending = text;
                    Ok(None)
                }
                (false, 0 | 2) if pending.len() == 2 => Err(FrameError::Budget),
                (false, 0) => {
                    pending.push(char::from(byte));
                    Ok(None)
                }
                (false, 2) => Ok(Some(Frame::Text(std::mem::take(&mut pending) + &text))),
                _ => Err(FrameError::Sequence),
            };
            let actual = decoder
                .receive(input)
                .and_then(|result| result.map(|m| m.decode()).transpose());
            assert_eq!(actual, expected, "case={case} step={step} action={action}");
            if actual.is_err() {
                break;
            }
        }
    }
}

#[test]
fn codec_without_chunking_requires_both_boundary_flags() {
    let options = FrameOptions {
        chunking: false,
        deflate_raw: true,
    };
    let data = miniz_oxide::deflate::compress_to_vec(b"ok", 4);
    for flags in 4..=7 {
        let mut decoder = Decoder::new(options, 32);
        let mut wire = vec![0x31, 1, 0, flags];
        wire.extend_from_slice(&data);
        let result = decoder
            .receive(Frame::Binary(wire))
            .and_then(|result| result.map(|m| m.decode()).transpose());
        assert_eq!(
            result,
            if flags == 7 {
                Ok(Some(Frame::Text("ok".into())))
            } else {
                Err(FrameError::NotNegotiated)
            },
            "flags={flags}"
        );
    }
}
