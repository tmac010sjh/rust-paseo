//! Published UDS selection uses isolated peers; no guessed path or host daemon.
use futures_util::{SinkExt, StreamExt};
use paseo_cli::{client::Client, target::DaemonTarget};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, UnixListener},
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

struct Fixture {
    home: tempfile::TempDir,
    tcp: TcpListener,
    socket: PathBuf,
    address: String,
}

impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert_ne!(tcp.local_addr().unwrap().port(), 6767);
        let address = format!("ws://{}/ws", tcp.local_addr().unwrap());
        let socket = home.path().join("published.sock");
        // Synthetic test credential only.
        std::fs::write(home.path().join("local-credential"), "A".repeat(43)).unwrap();
        let fixture = Self {
            home,
            tcp,
            socket,
            address,
        };
        fixture.publish(json!(fixture.socket));
        fixture
    }

    fn publish(&self, unix_socket: Value) {
        std::fs::write(
            self.home.path().join("paseo.pid"),
            json!({"listen":self.address,"unixSocket":unix_socket}).to_string(),
        )
        .unwrap();
    }

    fn local(&self) -> DaemonTarget {
        DaemonTarget::Local {
            home: self.home.path().to_owned(),
        }
    }
}

async fn ready<S>(stream: S, transport: &str, credential: bool)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut ws = accept_async(stream).await.unwrap();
    let hello: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    if credential {
        assert_eq!(hello["auth"]["kind"], "localCredential");
        assert!(
            hello["auth"]["token"]
                .as_str()
                .is_some_and(|s| s.len() == 43)
        );
    } else {
        assert!(hello.get("auth").is_none());
    }
    ws.send(Message::text(
        json!({"type":"session","message":{
            "type":"status","payload":{"status":"server_info","transport":transport}
        }})
        .to_string(),
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn local_home_prefers_published_unix_without_tcp_handshake() {
    for legacy in [false, true] {
        let f = Fixture::new().await;
        if legacy {
            std::fs::write(
                f.home.path().join("paseo.pid"),
                json!({"listen":format!("unix://{}", f.socket.display())}).to_string(),
            )
            .unwrap();
        }
        let unix = UnixListener::bind(&f.socket).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = timeout(Duration::from_secs(3), unix.accept())
                .await
                .unwrap()
                .unwrap();
            ready(stream, "unix", true).await;
        });
        let client = Client::connect(&f.local(), f.home.path()).await.unwrap();
        assert_eq!(client.info["transport"], "unix");
        server.await.unwrap();
        assert!(
            timeout(Duration::from_millis(20), f.tcp.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn explicit_tcp_is_never_replaced_by_advertised_unix() {
    let f = Fixture::new().await;
    let unix = UnixListener::bind(&f.socket).unwrap();
    let target = DaemonTarget::Endpoint {
        address: f.address.clone(),
    };
    let server = async {
        let (stream, _) = f.tcp.accept().await.unwrap();
        ready(stream, "tcp", true).await;
    };
    let (client, ()) = timeout(Duration::from_secs(6), async {
        tokio::join!(Client::connect(&target, f.home.path()), server)
    })
    .await
    .unwrap();
    assert_eq!(client.unwrap().info["transport"], "tcp");
    assert!(
        timeout(Duration::from_millis(20), unix.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn unavailable_or_invalid_optional_unix_uses_legacy_listen() {
    for kind in ["missing", "stale", "relative", "object", "nul", "legacy"] {
        let f = Fixture::new().await;
        match kind {
            "stale" => drop(std::os::unix::net::UnixListener::bind(&f.socket).unwrap()),
            "relative" => f.publish(json!("relative.sock")),
            "object" => f.publish(json!({"path":f.socket})),
            "nul" => f.publish(json!("/invalid\0.sock")),
            "legacy" => {
                std::fs::write(
                    f.home.path().join("paseo.pid"),
                    json!({"listen":f.address}).to_string(),
                )
                .unwrap();
            }
            _ => {}
        }
        let target = f.local();
        let server = async {
            let (stream, _) = f.tcp.accept().await.unwrap();
            ready(stream, "tcp", true).await;
        };
        let (client, ()) = timeout(Duration::from_secs(6), async {
            tokio::join!(Client::connect(&target, f.home.path()), server)
        })
        .await
        .unwrap();
        assert_eq!(client.unwrap().info["transport"], "tcp", "{kind}");
    }
}

#[tokio::test]
async fn explicit_unix_gets_local_credential_only_for_same_published_path() {
    for same_home in [true, false] {
        let f = Fixture::new().await;
        let path = if same_home {
            f.socket.clone()
        } else {
            f.home.path().join("other.sock")
        };
        let unix = UnixListener::bind(&path).unwrap();
        // Cover both existing explicit UDS address forms.
        let address = if same_home {
            format!("unix://{}", path.display())
        } else {
            path.display().to_string()
        };
        let target = DaemonTarget::Endpoint { address };
        let server = async {
            let (stream, _) = unix.accept().await.unwrap();
            ready(stream, "unix", same_home).await;
        };
        let (client, ()) = timeout(Duration::from_secs(6), async {
            tokio::join!(Client::connect(&target, f.home.path()), server)
        })
        .await
        .unwrap();
        assert_eq!(client.unwrap().info["transport"], "unix");
        assert!(
            timeout(Duration::from_millis(20), f.tcp.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn accepted_unix_handshake_or_authentication_failure_never_retries_tcp() {
    for reject_auth in [true, false] {
        let f = Fixture::new().await;
        let unix = UnixListener::bind(&f.socket).unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = timeout(Duration::from_secs(3), unix.accept())
                .await
                .unwrap()
                .unwrap();
            if reject_auth {
                let mut ws = accept_async(stream).await.unwrap();
                ws.next().await.unwrap().unwrap();
                ws.send(Message::text(
                    r#"{"type":"hello.rejected","reason":"incorrect_password"}"#,
                ))
                .await
                .unwrap();
            } // Otherwise drop the raw stream before the WS upgrade completes.
        });
        let error = Client::connect(&f.local(), f.home.path())
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.code,
            if reject_auth {
                "AUTH_FAILED"
            } else {
                "DAEMON_UNREACHABLE"
            }
        );
        server.await.unwrap();
        assert!(
            timeout(Duration::from_millis(20), f.tcp.accept())
                .await
                .is_err()
        );
    }
}
