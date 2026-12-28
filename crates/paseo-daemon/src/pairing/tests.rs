//! Offer/URL/QR contract vectors frozen from the read-only upstream sources.
use super::*;
use serde_json::json;

fn protected_config() -> PairingConfig {
    PairingConfig {
        relay_enabled: true,
        relay_endpoint: "relay.paseo.sh:443".into(),
        relay_public_endpoint: "relay.paseo.sh:443".into(),
        relay_use_tls: true,
        relay_public_use_tls: true,
        require_protected_security: true,
        app_base_url: DEFAULT_APP_BASE_URL.into(),
    }
}

#[test]
fn offer_keeps_the_upstream_field_order_and_optional_security_mode() {
    let config = protected_config();
    let offer = connection_offer("srv_abc", "PUBKEY=", &config);
    let text = serde_json::to_string(&offer).unwrap();
    assert_eq!(
        text,
        r#"{"v":2,"serverId":"srv_abc","daemonPublicKeyB64":"PUBKEY=","relay":{"endpoint":"relay.paseo.sh:443","useTls":true},"minimumSecurityMode":"protected"}"#
    );
    // requireProtectedSecurity=false must drop the field rather than null it.
    let relaxed = PairingConfig {
        require_protected_security: false,
        ..config
    };
    let text = serde_json::to_string(&connection_offer("srv_abc", "PUBKEY=", &relaxed)).unwrap();
    assert!(!text.contains("minimumSecurityMode"));
}

#[test]
fn offer_url_is_a_base64url_fragment_with_trimmed_base() {
    let offer = json!({"v":2,"serverId":"srv_x"});
    let url = encode_offer_url(&offer, "https://app.paseo.sh/").unwrap();
    let encoded = url.strip_prefix("https://app.paseo.sh/#offer=").unwrap();
    // No padding, no '+' or '/' in base64url.
    assert!(!encoded.contains('='));
    assert!(!encoded.contains('+'));
    assert!(!encoded.contains('/'));
    let decoded = URL_SAFE_NO_PAD.decode(encoded).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&decoded).unwrap(), offer);
    assert!(encode_offer_url(&offer, "  ").is_err());
}

#[test]
fn disabled_relay_publishes_no_url_and_no_qr() {
    let config = PairingConfig::default();
    let payload = pairing_offer("req-1", "srv_a", "PUB", &config).unwrap();
    assert_eq!(
        payload,
        json!({"requestId":"req-1","url":"","qr":null,"relayEnabled":false})
    );
}

#[test]
fn enabled_relay_qr_renders_the_exact_pairing_url_matrix() {
    let payload = pairing_offer("req-2", "srv_b", "PB=", &protected_config()).unwrap();
    assert_eq!(payload["relayEnabled"], true);
    let url = payload["url"].as_str().unwrap();
    assert!(url.starts_with("https://app.paseo.sh/#offer="));
    let qr = payload["qr"].as_str().unwrap();
    assert_qr_decodes_to_payload(qr, url);
}

/// Decode the terminal half blocks back into bytes with the encoder-independent
/// decoder in `pairing.rs`, so the published QR is proven to carry the exact
/// pairing URL instead of merely re-matching the matrix that produced it.
fn assert_qr_decodes_to_payload(qr: &str, payload: &str) {
    let lines: Vec<&str> = qr.lines().collect();
    assert!(lines.len() > 1);
    let width = lines[0]
        .strip_prefix(QR_SGR_START)
        .and_then(|line| line.strip_suffix(QR_SGR_END))
        .map(|body| body.chars().count())
        .expect("every QR line is SGR-bracketed");
    assert!(lines.iter().all(|line| {
        line.strip_prefix(QR_SGR_START)
            .and_then(|line| line.strip_suffix(QR_SGR_END))
            .is_some_and(|body| body.chars().count() == width)
    }));
    assert_eq!(decode_qr_payload(qr).as_deref(), Some(payload));
    // The renderer is deterministic for a fixed payload.
    assert_eq!(render_qr(payload).as_deref(), Some(qr));
    // The same URL reachable from a different mask/version must decode too.
    assert_eq!(
        decode_qr_payload(&render_qr(payload).unwrap()).as_deref(),
        Some(payload)
    );
}

#[test]
fn decoder_reads_the_boosted_ecc_level_from_the_format_bits() {
    // qrcodegen boosts ECC inside the chosen version when the payload still fits,
    // so a short payload requested as level M is emitted as level Q or H. The
    // decoder must take the level from the format bits instead of assuming M.
    let mut levels = std::collections::BTreeSet::new();
    for payload in ["A", "hello world", "https://app.paseo.sh/#offer=abc"] {
        let qr = render_qr(payload).unwrap();
        assert_eq!(decode_qr_payload(&qr).as_deref(), Some(payload));
        let grid = qr_module_grid(&qr).unwrap();
        let size = grid[0].len() - QR_MARGIN * 2;
        let symbol: Vec<Vec<bool>> = grid[QR_MARGIN..QR_MARGIN + size]
            .iter()
            .map(|row| row[QR_MARGIN..QR_MARGIN + size].to_vec())
            .collect();
        let (ecc_index, _) = qr_mask(&symbol).unwrap();
        levels.insert(ecc_index);
    }
    // One byte is always boosted to the highest level available in version 1.
    assert!(
        levels.contains(&3),
        "expected a High-ECC symbol: {levels:?}"
    );
    assert!(
        levels.len() > 1,
        "payloads must span more than one ECC level: {levels:?}"
    );
}

#[test]
fn decoder_rejects_damaged_or_foreign_qr_text() {
    let qr = render_qr("https://app.paseo.sh/#offer=abc").unwrap();
    assert!(decode_qr_payload(&qr).is_some());
    // Unbracketed, truncated, empty and non-QR text are rejected.
    assert!(decode_qr_payload("").is_none());
    assert!(decode_qr_payload("not a qr code").is_none());
    let mut lines: Vec<String> = qr.lines().map(str::to_owned).collect();
    lines.pop();
    assert!(decode_qr_payload(&lines.join("\n")).is_none());
    // Corrupt the quiet zone, which is outside Reed-Solomon correction and must
    // be rejected rather than decoded as the original payload.
    let damaged = qr.replacen(&format!("{QR_SGR_START} "), &format!("{QR_SGR_START}█"), 1);
    assert_ne!(damaged, qr);
    assert!(decode_qr_payload(&damaged).is_none());
}

#[test]
fn qr_width_is_counted_without_sgr_sequences() {
    let qr = render_qr("https://app.paseo.sh/#offer=abc").unwrap();
    let width = qr_visible_width(&qr);
    // A v2 offer URL needs a version-4..6 symbol, i.e. a 33..41 module quote.
    assert!((30..=60).contains(&width), "visible width {width}");
    assert!(qr.lines().count() >= 18);
    assert_eq!(qr_visible_width(""), 0);
    assert_eq!(qr_visible_width(&format!("{QR_SGR_START}{QR_SGR_END}")), 0);
}

#[test]
fn config_parsing_matches_the_persisted_upstream_shape() {
    let document = json!({
        "version": 1,
        "daemon": {
            "listen": "127.0.0.1:6767",
            "relay": {"enabled": true}
        },
        "app": {"baseUrl": "https://app.paseo.sh"}
    });
    let config = parse_config(&document).unwrap();
    assert!(config.relay_enabled);
    assert_eq!(config.relay_endpoint, "relay.paseo.sh:443");
    assert_eq!(config.relay_public_endpoint, "relay.paseo.sh:443");
    assert!(config.relay_use_tls);
    assert!(config.relay_public_use_tls);
    assert!(!config.require_protected_security);
    assert_eq!(config.app_base_url, "https://app.paseo.sh");

    // A present legacy relay object with no `enabled` defaults enabled, and
    // requireProtectedSecurity defaults to false for the local offer.
    let legacy = parse_config(&json!({"daemon":{"relay":{"endpoint":"relay.local:443"}}})).unwrap();
    assert!(legacy.relay_enabled);
    assert_eq!(legacy.relay_endpoint, "relay.local:443");
    assert!(!legacy.require_protected_security);

    let off = parse_config(&json!({"daemon":{"relay":{"enabled":false}}})).unwrap();
    assert!(!off.relay_enabled);

    // A missing config file is read as the empty document: relay off, upstream
    // defaults kept. `null` is not an object and is therefore rejected.
    let empty = parse_config(&json!({})).unwrap();
    assert!(!empty.relay_enabled);
    assert_eq!(empty.app_base_url, DEFAULT_APP_BASE_URL);
    assert_eq!(empty.relay_endpoint, "relay.paseo.sh:443");
    assert_eq!(empty.relay_public_endpoint, "relay.paseo.sh:443");
    assert!(empty.relay_use_tls && empty.relay_public_use_tls);
    assert!(!empty.require_protected_security);
    assert!(parse_config(&Value::Null).is_err());
}

#[test]
fn config_parsing_rejects_malformed_documents_without_echoing_them() {
    for document in [
        Value::Null,
        json!([]),
        json!([1, 2]),
        json!("text"),
        json!({"daemon": {"relay": "on"}}),
        json!({"daemon": {"relay": {"enabled": "yes"}}}),
        json!({"app": {"baseUrl": 7}}),
        json!({"app": {"baseUrl": "   "}}),
        json!({"daemon": {"relay": {"endpoint": "no-port"}}}),
        json!({"daemon": {"relay": {"enabled": true, "endpoint": "/evil"}}}),
    ] {
        assert!(parse_config(&document).is_err(), "must reject {document}");
    }
}

#[test]
fn public_key_only_offer_never_includes_the_secret_half() {
    let payload = pairing_offer("req-3", "srv_c", "PB", &protected_config()).unwrap();
    let text = serde_json::to_string(&payload).unwrap();
    assert!(!text.contains("secret"));
    assert!(!text.contains("local-credential"));
    assert!(!text.contains("password"));
}

#[tokio::test]
async fn identity_is_created_once_and_reused() {
    let home = tempfile::tempdir().unwrap();
    let storage = paseo_storage::HomeStorage::new(home.path());
    let (first_id, first_key) = load_identity(&storage).await.unwrap();
    let (second_id, second_key) = load_identity(&storage).await.unwrap();
    assert_eq!(first_id, second_id);
    assert_eq!(first_key, second_key);
    assert!(first_id.starts_with("srv_"));
    // The published key is the public half of the stored keypair.
    let stored = storage.read_daemon_keypair().await.unwrap().unwrap();
    assert_eq!(stored.public_key_b64, first_key);
    let mode = std::os::unix::fs::PermissionsExt::mode(
        &std::fs::metadata(home.path().join("daemon-keypair.json"))
            .unwrap()
            .permissions(),
    );
    assert_eq!(mode & 0o077, 0, "keypair stays private");
}

#[path = "qr_boundary_tests.rs"]
mod qr_boundary_tests;
