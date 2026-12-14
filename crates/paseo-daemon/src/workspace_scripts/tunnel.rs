//! A service owns one exposure. Only a daemon-launched process can supply its target.
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    io::{self, BufRead, BufReader, Read},
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::timeout,
};

pub(super) const PROVIDER: &str = "loopback";
const READY_LIMIT: Duration = Duration::from_secs(30);
const CONNECTION_LIMIT: usize = 8;
const CONNECTION_LIFETIME: Duration = Duration::from_secs(300);
const CANCELLED: &str = "Tunnel closed before becoming ready";

#[derive(Clone, Copy)]
pub(super) struct Target {
    pub pid: u32,
    pub port: u16,
}

impl Target {
    // A port number alone is not proof of ownership. Restrict forwarding to a
    // loopback listener held by the service leader, even after a port is reused.
    fn owns_listener(self) -> io::Result<bool> {
        let mut sockets = HashSet::new();
        for file in std::fs::read_dir(format!("/proc/{}/fd", self.pid))?.take(1024) {
            let Ok(link) = std::fs::read_link(file?.path()) else {
                continue;
            };
            if let Some(inode) = link
                .to_str()
                .and_then(|s| s.strip_prefix("socket:["))
                .and_then(|s| s.strip_suffix(']'))
            {
                sockets.insert(inode.to_owned());
            }
        }
        let local = format!(
            "{:08X}:{:04X}",
            u32::from_ne_bytes(Ipv4Addr::LOCALHOST.octets()),
            self.port
        );
        let table = std::fs::File::open(format!("/proc/{}/net/tcp", self.pid))?;
        for row in BufReader::new(table.take(2 * 1024 * 1024)).lines() {
            let row = row?;
            let mut fields = row.split_ascii_whitespace();
            if fields.nth(1) == Some(&local) && fields.nth(1) == Some("0A") {
                return Ok(fields.nth(5).is_some_and(|inode| sockets.contains(inode)));
            }
        }
        Ok(false)
    }

    async fn verify(self) -> io::Result<()> {
        if tokio::task::spawn_blocking(move || self.owns_listener()).await?? {
            Ok(())
        } else {
            Err(io::ErrorKind::ConnectionRefused.into())
        }
    }

    async fn connect(self) -> io::Result<TcpStream> {
        self.verify().await?;
        let stream = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.port)).await?;
        self.verify().await?;
        Ok(stream)
    }

    async fn prepare(self, name: &str) -> Result<TcpListener, String> {
        self.connect().await.map_err(|_| {
            format!(
                "Service '{name}' is not accepting connections on port {}",
                self.port
            )
        })?;
        TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .map_err(|_| "Failed to open tunnel".into())
    }
}

struct Entry {
    stop: watch::Sender<bool>,
    url: Option<String>,
}

pub(super) struct Tunnel {
    id: String,
    current: Mutex<Option<Entry>>,
    retired: AtomicBool,
    changed: Box<dyn Fn() + Send + Sync>,
}

// An unfinished open owns the reservation until the forwarding task takes over.
// Dropping the request (including timeout or disconnect) releases it immediately.
struct Lease(Arc<Tunnel>);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.current.lock().unwrap().take();
        (self.0.changed)();
    }
}

impl Tunnel {
    pub fn new(
        workspace: &str,
        name: &str,
        changed: impl Fn() + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: format!("service:{workspace}:{name}"),
            current: Mutex::new(None),
            retired: AtomicBool::new(false),
            changed: Box::new(changed),
        })
    }

    pub fn snapshot(&self) -> Value {
        let current = self.current.lock().unwrap();
        let Some(entry) = current.as_ref() else {
            return Value::Null;
        };
        let ready = entry.url.is_some();
        json!({"exposureId": self.id, "providerId": PROVIDER,
            "state": if ready {"ready"} else {"connecting"}, "url": entry.url,
            "stability": ready.then_some("ephemeral"), "detail":null, "error":null})
    }

    pub async fn open(self: &Arc<Self>, target: Target, name: &str) -> Result<(), String> {
        self.open_with(target, target.prepare(name)).await
    }

    async fn open_with(
        self: &Arc<Self>,
        target: Target,
        prepare: impl Future<Output = Result<TcpListener, String>>,
    ) -> Result<(), String> {
        let (stop, mut stopped) = watch::channel(false);
        {
            let mut current = self.current.lock().unwrap();
            if self.retired.load(Ordering::Acquire) {
                return Err(CANCELLED.into());
            }
            if current.is_some() {
                return Err(format!("Tunnel exposure \"{}\" is already active", self.id));
            }
            *current = Some(Entry { stop, url: None });
        }
        let lease = Lease(self.clone());
        // The projection takes the same lock. Never call it under `current`.
        (self.changed)();
        let listener = tokio::select! {
            biased;
            _ = stopped.changed() => return Err(CANCELLED.into()),
            result = timeout(READY_LIMIT, prepare) => result.map_err(|_| format!("Timed out waiting for tunnel provider \"{PROVIDER}\" to become ready"))??,
        };
        let address = listener.local_addr().map_err(|_| "Failed to open tunnel")?;
        {
            let mut current = self.current.lock().unwrap();
            if *stopped.borrow() {
                return Err(CANCELLED.into());
            }
            current.as_mut().unwrap().url = Some(format!("http://{address}"));
        }
        (self.changed)();
        tokio::spawn(async move {
            forward(listener, target, &mut stopped).await;
            drop(lease);
            drop(stopped);
        });
        Ok(())
    }

    pub async fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        self.close().await;
    }

    pub async fn close(&self) {
        let stop = {
            let current = self.current.lock().unwrap();
            let Some(entry) = current.as_ref() else {
                return;
            };
            entry.stop.send_replace(true);
            entry.stop.clone()
        };
        stop.closed().await;
    }
}

async fn forward(listener: TcpListener, target: Target, stopped: &mut watch::Receiver<bool>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stopped.changed() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < CONNECTION_LIMIT => {
                let Ok((mut client, _)) = accepted else { break };
                connections.spawn(async move {
                    let _ = timeout(CONNECTION_LIFETIME, async {
                        let mut peer = target.connect().await?;
                        tokio::io::copy_bidirectional(&mut client, &mut peer).await
                    }).await;
                });
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn forwards_real_bytes_and_close_joins_all_streams() {
        let service = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let target = Target {
            pid: std::process::id(),
            port: service.local_addr().unwrap().port(),
        };
        let tunnel = Tunnel::new("ws", "demo", || {});
        tunnel.open(target, "demo").await.unwrap();
        assert_eq!(
            tunnel.open(target, "demo").await.unwrap_err(),
            "Tunnel exposure \"service:ws:demo\" is already active"
        );
        drop(service.accept().await.unwrap()); // readiness probe
        let ready = tunnel.snapshot();
        let addr = ready["url"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (mut server, _) = timeout(Duration::from_secs(2), service.accept())
            .await
            .unwrap()
            .unwrap();
        client.write_all(b"request").await.unwrap();
        let mut buf = [0; 7];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"request");
        server.write_all(b"replied").await.unwrap();
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"replied");
        tokio::join!(tunnel.close(), tunnel.close());
        assert_eq!(client.read(&mut buf).await.unwrap(), 0);
        assert_eq!(server.read(&mut buf).await.unwrap(), 0);
        assert!(TcpStream::connect(addr).await.is_err());
        assert!(tunnel.snapshot().is_null());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn old_close_waiters_leave_a_reopened_tunnel_and_its_stream_alive() {
        use futures_util::poll;

        // Pause only the first open's synchronous notifications. Dropping the
        // receiver lets the new open and close run without any test hooks.
        let (changes, mut changed) = tokio::sync::mpsc::unbounded_channel();
        let tunnel = Tunnel::new("ws", "demo", move || {
            let (resume, paused) = std::sync::mpsc::channel();
            if changes.send(resume).is_ok() {
                tokio::task::block_in_place(|| paused.recv_timeout(Duration::from_secs(10)))
                    .unwrap();
            }
        });
        let service = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let target = Target {
            pid: std::process::id(),
            port: service.local_addr().unwrap().port(),
        };
        timeout(Duration::from_secs(10), async {
            let opening = tokio::spawn({
                let tunnel = tunnel.clone();
                async move { tunnel.open(target, "demo").await }
            });
            let connecting = changed.recv().await.unwrap();
            assert_eq!(tunnel.snapshot()["state"], "connecting");
            connecting.send(()).unwrap();
            let ready = changed.recv().await.unwrap();
            drop(service.accept().await.unwrap()); // first probe
            let old = tunnel.snapshot();
            let address = old["url"]
                .as_str()
                .unwrap()
                .strip_prefix("http://")
                .unwrap();

            // Both closes must bind to the old receiver before forward starts.
            let first = tunnel.close();
            let second = tunnel.close();
            tokio::pin!(first, second);
            assert!(poll!(&mut first).is_pending());
            assert!(poll!(&mut second).is_pending());
            assert!(
                tunnel
                    .open(target, "demo")
                    .await
                    .unwrap_err()
                    .contains("already active")
            );
            ready.send(()).unwrap();
            opening.await.unwrap().unwrap();

            // Lease::drop has freed the slot but has not dropped the receiver.
            let released = changed.recv().await.unwrap();
            drop(changed);
            assert!(tunnel.snapshot().is_null());
            assert!(TcpStream::connect(address).await.is_err());
            assert!(poll!(&mut first).is_pending());
            assert!(poll!(&mut second).is_pending());
            tunnel.open(target, "demo").await.unwrap();
            drop(service.accept().await.unwrap()); // second probe
            let new = tunnel.snapshot();
            let address = new["url"]
                .as_str()
                .unwrap()
                .strip_prefix("http://")
                .unwrap();
            let mut client = TcpStream::connect(address).await.unwrap();
            let (mut peer, _) = service.accept().await.unwrap();
            client.write_u8(1).await.unwrap();
            assert_eq!(peer.read_u8().await.unwrap(), 1);
            peer.write_u8(2).await.unwrap();
            assert_eq!(client.read_u8().await.unwrap(), 2);

            released.send(()).unwrap();
            tokio::join!(first, second);
            assert_eq!(tunnel.snapshot(), new);
            client.write_u8(3).await.unwrap();
            assert_eq!(peer.read_u8().await.unwrap(), 3);
            peer.write_u8(4).await.unwrap();
            assert_eq!(client.read_u8().await.unwrap(), 4);
            tunnel.close().await;
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
            assert!(TcpStream::connect(address).await.is_err());
            assert!(tunnel.snapshot().is_null());
        })
        .await
        .expect("old close waiters stalled during same-key reopen");
    }

    #[tokio::test(start_paused = true)]
    async fn pending_exposure_is_exclusive_cancellable_and_retryable() {
        let target = Target {
            pid: std::process::id(),
            port: 0,
        };
        let changes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = changes.clone();
        let tunnel = Tunnel::new("ws", "demo", move || {
            observed.fetch_add(1, Ordering::Relaxed);
        });
        let open = || tunnel.open_with(target, std::future::pending());
        let (result, ()) = tokio::join!(biased; open(), async {
            assert_eq!(tunnel.snapshot()["state"], "connecting");
            assert!(open().await.unwrap_err().contains("already active"));
            tunnel.close().await;
        });
        assert_eq!(result.unwrap_err(), CANCELLED);
        assert!(tunnel.snapshot().is_null());
        assert!(timeout(Duration::from_secs(1), open()).await.is_err());
        assert!(tunnel.snapshot().is_null());
        assert_eq!(
            open().await.unwrap_err(),
            "Timed out waiting for tunnel provider \"loopback\" to become ready"
        );
        assert!(tunnel.snapshot().is_null());
        assert_eq!(changes.load(Ordering::Relaxed), 6);
        tunnel.retire().await;
        assert_eq!(open().await.unwrap_err(), CANCELLED);
        assert_eq!(changes.load(Ordering::Relaxed), 6);
    }
}
