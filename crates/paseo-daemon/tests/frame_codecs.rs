//! Run the published SDKs only against a fresh loopback daemon. The SDKs use
//! generated test auth, an empty HOME and their own unmodified transport code.
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_sdk_frame_negotiation_and_fallback() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher,
        LocalCredential::from_token(&"A".repeat(43)).unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let sdk_home = tempfile::tempdir().unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(60),
        tokio::process::Command::new("node")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/frame_codecs.mjs"
            ))
            .arg(address.to_string())
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", sdk_home.path())
            .current_dir(sdk_home.path())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    server.shutdown().await.unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"4 SDK profiles passed\n");
}
