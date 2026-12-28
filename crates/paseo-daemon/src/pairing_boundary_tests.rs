//! Reload compares persisted preferences with startup. An offline dispatcher
//! cannot turn a config edit into a live relay or replace a bound endpoint.
use super::*;
use crate::{pairing::decode_qr_payload, relay_bridge::RelayConfig};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::fs;

fn reload() -> Value {
    json!({"type":"daemon.config.reload.request","requestId":"reload"})
}

fn offer() -> Value {
    json!({"type":"daemon.get_pairing_offer.request","requestId":"offer"})
}

async fn check_paths(d: &SessionDispatcher, paths: &[&str]) {
    assert_eq!(
        d.dispatch(reload()).await,
        json!({
            "type":"daemon.config.reload.response", "payload":{
                "requestId":"reload", "appliedPaths":[], "overrideControlledPaths":[],
                "restartRequiredPaths": paths
            }
        })
    );
}

#[tokio::test]
async fn reload_compares_each_setting_to_startup_and_does_not_activate_a_relay() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let path = home.path().join("config.json");
    check_paths(&d, &[]).await;
    for change in [
        json!({"enabled":true}),
        json!({"endpoint":"local.invalid:4050"}),
        json!({"publicEndpoint":"public.invalid:443"}),
        json!({"useTls":false}),
        json!({"publicUseTls":false}),
        json!({"requireProtectedSecurity":true}),
    ] {
        let mut relay = json!({"enabled": false});
        relay
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let doc = json!({"daemon":{"relay":relay}});
        fs::write(&path, doc.to_string()).unwrap();
        check_paths(&d, &["daemon.relay"]).await;
        assert_eq!(
            d.dispatch(offer()).await,
            json!({"type":"daemon.get_pairing_offer.response",
            "payload":{"requestId":"offer","url":"","qr":null,"relayEnabled":false}})
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), doc.to_string());
    }
    fs::write(
        &path,
        "\u{feff}".to_owned()
            + &json!({"daemon":{"listen":"127.0.0.1:0","relay":{}},
        "app":{"baseUrl":"https://example.invalid"}})
            .to_string(),
    )
    .unwrap();
    check_paths(&d, &["daemon.relay", "app.baseUrl", "daemon.listen"]).await;
    fs::remove_file(path).unwrap();
    check_paths(&d, &[]).await;
    d.shutdown().await;
}

#[tokio::test]
async fn unreadable_or_malformed_preferences_have_a_stable_public_error_and_can_be_repaired() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let path = home.path().join("config.json");
    let expected = json!({"type":"rpc_error", "payload":{"requestId":"reload",
        "requestType":"daemon.config.reload.request", "code":"INVALID_REQUEST",
        "error":"Invalid daemon configuration"}});
    fs::create_dir(&path).unwrap();
    assert_eq!(d.dispatch(reload()).await, expected);
    fs::remove_dir(&path).unwrap();
    for bad in ["{", "null", r#"{"app":[]}"#, r#"{"app":{"baseUrl":" "}}"#] {
        fs::write(&path, bad).unwrap();
        assert_eq!(d.dispatch(reload()).await, expected);
        assert_eq!(fs::read_to_string(&path).unwrap(), bad);
    }
    for relay in [
        json!([]),
        json!({"enabled":1}),
        json!({"endpoint":""}),
        json!({"publicEndpoint":null}),
        json!({"useTls":1}),
        json!({"publicUseTls":"true"}),
        json!({"requireProtectedSecurity":null}),
        json!({"endpoint":"invalid-private-address"}),
        json!({"unsupported":true}),
    ] {
        let doc = json!({"daemon":{"relay":relay}});
        fs::write(&path, doc.to_string()).unwrap();
        assert_eq!(d.dispatch(reload()).await, expected);
    }
    fs::write(&path, "{}").unwrap();
    check_paths(&d, &[]).await;
    d.shutdown().await;
}

#[tokio::test]
async fn offer_uses_only_the_bound_public_endpoint_and_reports_an_invalid_app_url() {
    let relay = RelayConfig {
        enabled: Some(true),
        endpoint: Some("internal.invalid:4000".into()),
        public_endpoint: Some("public.invalid:443".into()),
        public_use_tls: Some(true),
        require_protected_security: Some(true),
        ..Default::default()
    }
    .resolve()
    .unwrap();
    for base in ["https://client.invalid/", " / "] {
        let home = tempfile::tempdir().unwrap();
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let config = PairingConfig::from_relay(&relay, &json!({"app":{"baseUrl":base}}));
        assert!(
            d.pairing_runtime
                .set(Some(PairingRuntime {
                    config,
                    server_id: "offline".into(),
                    daemon_public_key_b64: "fixture".into()
                }))
                .is_ok()
        );
        let result = d.dispatch(offer()).await;
        if base == " / " {
            assert_eq!(
                result,
                json!({"type":"rpc_error","payload":{"requestId":"offer",
                "requestType":"daemon.get_pairing_offer.request","code":"PAIRING_OFFER_UNAVAILABLE",
                "error":"Pairing offer is unavailable for this daemon configuration"}})
            );
        } else {
            assert_eq!(result["type"], "daemon.get_pairing_offer.response");
            let payload = &result["payload"];
            assert_eq!(payload["requestId"], "offer");
            assert_eq!(payload["relayEnabled"], true);
            let url = payload["url"].as_str().unwrap();
            assert_eq!(
                decode_qr_payload(payload["qr"].as_str().unwrap()).as_deref(),
                Some(url)
            );
            let bytes = URL_SAFE_NO_PAD
                .decode(url.strip_prefix("https://client.invalid/#offer=").unwrap())
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap(),
                json!({"v":2,"serverId":"offline",
                "daemonPublicKeyB64":"fixture","relay":{"endpoint":"public.invalid:443","useTls":true},
                "minimumSecurityMode":"protected"})
            );
            fs::write(
                home.path().join("config.json"),
                r#"{"app":{"baseUrl":"https://edited.invalid"}}"#,
            )
            .unwrap();
            check_paths(&d, &["app.baseUrl"]).await;
            assert_eq!(d.dispatch(offer()).await, result);
        }
        d.shutdown().await;
    }
}
