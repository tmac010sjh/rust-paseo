use crate::support::Peer;
use paseo_providers::ProviderKind;
use serde_json::Value;
use std::{fs, time::Duration};
use tokio::time::timeout;

pub fn peer(scenario: &str) -> Peer {
    let mut peer = Peer::new(ProviderKind::Codex, scenario);
    fs::write(
        &peer.spec.binary,
        include_str!("../fixtures/history_codex.py"),
    )
    .unwrap();
    peer.spec.model = Some("test-model".into());
    peer.spec.request_timeout = Duration::from_secs(3);
    peer
}

pub fn wire(peer: &Peer) -> Vec<Value> {
    fs::read_to_string(peer.file("wire.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub async fn checkpoint(peer: &Peer, name: &str) {
    let path = peer.file(name);
    timeout(Duration::from_secs(3), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()));
}

pub fn gone(peer: &Peer) {
    let pid = fs::read_to_string(peer.file("pid"))
        .unwrap()
        .parse::<i32>()
        .unwrap();
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        -1,
        "history process {pid} not reaped"
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
}
