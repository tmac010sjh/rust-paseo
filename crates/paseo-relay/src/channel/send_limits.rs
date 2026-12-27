use super::*;
use crate::noise::CipherState;

#[test]
fn typed_text_exhaustion_closes_both_directions_permanently() {
    // Start at the last usable counter instead of iterating the entire range.
    let mut send = CipherState::new();
    let mut receive = CipherState::new();
    send.initialize_key(Some([1; 32]), u64::MAX - 1);
    receive.initialize_key(Some([2; 32]), 0);
    let mut client = EncryptedChannel::new(
        Protection::Protected(TransportKeys { send, receive }),
        true,
        Role::Client,
        None,
    );
    assert!(matches!(
        client.encode_text("last"),
        Ok(WireFrame::Binary(_))
    ));
    assert!(matches!(
        client.encode_text("next"),
        Err(Error::Protocol("nonce exhausted"))
    ));
    let close = client.close_info().unwrap();
    assert_eq!(
        (close.code, close.reason.as_str()),
        (4003, "nonce exhausted")
    );
    assert!(matches!(client.encode_text("retry"), Err(Error::Closed)));
    assert!(matches!(
        client.receive(&WireFrame::Binary(vec![])),
        Err(Error::Closed)
    ));
    let Protection::Protected(keys) = &client.protection else {
        panic!()
    };
    assert!(!keys.send.has_key() && !keys.receive.has_key());
}
