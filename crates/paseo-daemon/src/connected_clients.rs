//! Connection presence, sharded by owner/trust/client identity. No I/O under locks.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{sync::watch, time::Instant};

use crate::{auth::Hello, auth_admission::OWNER_PERMISSIONS};

const RECONNECT_GRACE: Duration = Duration::from_secs(90);
// Keep reconnect-only metadata bounded even under a burst of unique identities.
const MAX_RETAINED_PER_SHARD: usize = 128;

#[derive(Clone)]
pub struct PeerIdentity {
    pub transport: &'static str,
    pub ip: Option<std::net::IpAddr>,
    pub user_agent: Option<String>,
}

// Keep only display fields during the reconnect grace period. A snapshot
// supplies the common permission list and wire keys for visible clients.
#[derive(Default)]
struct Metadata {
    name: Option<String>,
    platform: Value,
    app_kind: Option<String>,
    os_name: Option<String>,
    os_version: Option<String>,
    device_model: Option<String>,
    browser_name: Option<String>,
}

#[derive(Clone, Copy)]
struct Endpoint {
    transport: &'static str,
    ip: Option<std::net::IpAddr>,
}

struct Entry {
    id: String,
    device_key: String,
    connected_at: String,
    info: Metadata,
    kind: &'static str,
    auth_method: &'static str,
    host_link: bool,
    app_version: Option<String>,
    sockets: BTreeMap<u64, (Endpoint, watch::Sender<Option<&'static str>>)>,
    next_socket: u64,
    last_peer: Endpoint,
    expires: Option<Instant>,
}

pub(crate) struct ConnectedClients {
    shards: Vec<Mutex<BTreeMap<String, Entry>>>,
    changed: watch::Sender<u64>,
}

pub(crate) struct Registration {
    registry: Weak<ConnectedClients>,
    key: String,
    socket: u64,
    pub id: String,
}

impl Default for ConnectedClients {
    fn default() -> Self {
        Self {
            shards: (0..32).map(|_| Mutex::new(BTreeMap::new())).collect(),
            changed: watch::channel(0).0,
        }
    }
}

impl ConnectedClients {
    fn shard(&self, key: &str) -> &Mutex<BTreeMap<String, Entry>> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        &self.shards[hasher.finish() as usize % self.shards.len()]
    }

    #[cfg(test)]
    pub fn register(self: &Arc<Self>, hello: &Hello, peer: PeerIdentity) -> Registration {
        self.register_session(hello, peer, watch::channel(None).0)
    }

    pub fn register_session(
        self: &Arc<Self>,
        hello: &Hello,
        peer: PeerIdentity,
        revocation: watch::Sender<Option<&'static str>>,
    ) -> Registration {
        let scope = if hello.auth_method == "local_credential" {
            "local_credential"
        } else {
            "remote"
        };
        let key = serde_json::to_string(&("owner", scope, &hello.client_id)).expect("identity key");
        let mut shard = self.shard(&key).lock().unwrap();
        let now = Instant::now();
        shard.retain(|_, e| e.expires.is_none_or(|expiry| expiry > now));
        let kind = match hello.client_type {
            crate::auth::ClientType::Browser => "browser",
            crate::auth::ClientType::Mobile => "mobile",
            crate::auth::ClientType::Cli => "cli",
            crate::auth::ClientType::Mcp => "mcp",
            crate::auth::ClientType::Hub => "hub",
        };
        let endpoint = Endpoint {
            transport: peer.transport,
            ip: peer.ip,
        };
        let entry = shard.entry(key.clone()).or_insert_with(|| Entry {
            id: uuid::Uuid::new_v4().to_string(),
            device_key: format!("client:owner:{}", hello.client_id),
            connected_at: crate::dispatch::now(),
            info: Metadata::default(),
            kind,
            auth_method: hello.auth_method,
            host_link: false,
            app_version: None,
            sockets: BTreeMap::new(),
            next_socket: 0,
            last_peer: endpoint,
            expires: None,
        });
        // Node resumes keep absent clientInfo/appVersion but update explicit metadata.
        if entry.next_socket == 0 || !hello.client_info.is_null() {
            entry.info = metadata(hello, &peer);
        }
        entry.kind = kind;
        entry.auth_method = hello.auth_method;
        entry.host_link |= hello.host_link;
        if let Some(version) = &hello.app_version {
            entry.app_version = sanitize(&json!(version), 64);
        }
        entry.expires = None;
        let socket = entry.next_socket;
        entry.next_socket += 1;
        entry.last_peer = endpoint;
        entry.sockets.insert(socket, (endpoint, revocation));
        let id = entry.id.clone();
        drop(shard);
        self.notify();
        Registration {
            registry: Arc::downgrade(self),
            key,
            socket,
            id,
        }
    }

    /// Called only inside the password publication fence. Each shard is held
    /// briefly; signalling a watch and removing metadata performs no I/O.
    pub fn revoke_remote(&self, except_session: Option<&str>, reason: &'static str) -> usize {
        let mut count = 0;
        let now = Instant::now();
        for shard in &self.shards {
            shard.lock().unwrap().retain(|_, entry| {
                if entry.expires.is_some_and(|expiry| expiry <= now) {
                    return false;
                }
                if except_session == Some(entry.id.as_str())
                    || entry.auth_method == "local_credential"
                {
                    return true;
                }
                count += 1;
                for (_, signal) in entry.sockets.values() {
                    signal.send_replace(Some(reason));
                }
                false
            });
        }
        if count > 0 {
            self.notify();
        }
        count
    }

    fn notify(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    // A single weakly-owned timer per daemon, not a timer/task per departed socket.
    pub fn start_reaper(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                interval.tick().await;
                let Some(registry) = weak.upgrade() else {
                    break;
                };
                registry.reap();
            }
        });
    }

    fn reap(&self) {
        let now = Instant::now();
        let mut changed = false;
        for shard in &self.shards {
            let mut shard = shard.lock().unwrap();
            let previous = shard.len();
            shard.retain(|_, e| e.expires.is_none_or(|expiry| expiry > now));
            changed |= previous != shard.len();
        }
        if changed {
            self.notify();
        }
    }

    pub fn snapshot(&self, current: &str, include_internal: bool) -> Value {
        let mut rows = Vec::new();
        let now = Instant::now();
        for shard in &self.shards {
            for entry in shard.lock().unwrap().values() {
                if entry.expires.is_some_and(|expiry| expiry <= now) {
                    continue;
                }
                let is_current = entry.id == current;
                if !include_internal
                    && !is_current
                    && !entry.host_link
                    && matches!(entry.kind, "cli" | "mcp")
                {
                    continue;
                }
                let info = &entry.info;
                let mut row = json!({
                    "principalId":"owner", "deviceKey":entry.device_key,
                    "permissions":OWNER_PERMISSIONS, "connectedAt":entry.connected_at,
                    "name":info.name, "platform":info.platform, "appKind":info.app_kind,
                    "osName":info.os_name, "osVersion":info.os_version,
                    "deviceModel":info.device_model, "browserName":info.browser_name,
                    "clientType":entry.kind, "authMethod":entry.auth_method
                });
                if entry.host_link {
                    row["servesHostLink"] = json!(true);
                }
                row["appVersion"] = json!(entry.app_version);
                row["sessionId"] = json!(entry.id);
                row["isCurrentSession"] = json!(is_current);
                row["socketCount"] = json!(entry.sockets.len());
                let peer = entry
                    .sockets
                    .last_key_value()
                    .map(|(_, (p, _))| p)
                    .unwrap_or(&entry.last_peer);
                row["transport"] = json!(peer.transport);
                row["remoteIp"] = json!(peer.ip.map(|ip| {
                    match ip {
                        std::net::IpAddr::V6(ip) => ip
                            .to_ipv4_mapped()
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| ip.to_string()),
                        ip => ip.to_string(),
                    }
                }));
                row["ipSource"] = if peer.ip.is_some() {
                    json!("direct")
                } else {
                    Value::Null
                };
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| {
            b["isCurrentSession"]
                .as_bool()
                .cmp(&a["isCurrentSession"].as_bool())
                .then_with(|| {
                    (b["socketCount"].as_u64().unwrap() > 0)
                        .cmp(&(a["socketCount"].as_u64().unwrap() > 0))
                })
                .then_with(|| a["connectedAt"].as_str().cmp(&b["connectedAt"].as_str()))
        });
        Value::Array(rows)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        let mut shard = registry.shard(&self.key).lock().unwrap();
        if let Some(entry) = shard.get_mut(&self.key)
            && entry.id == self.id
        {
            entry.sockets.remove(&self.socket);
            if entry.sockets.is_empty() {
                // Removing the last socket may leave an empty B-tree node.
                entry.sockets = BTreeMap::new();
                entry.expires = Some(Instant::now() + RECONNECT_GRACE);
            }
        }
        if shard.values().filter(|e| e.expires.is_some()).count() > MAX_RETAINED_PER_SHARD
            && let Some(key) = shard
                .iter()
                .filter_map(|(k, e)| e.expires.map(|t| (k, t)))
                .min_by_key(|(_, t)| *t)
                .map(|(k, _)| k.clone())
        {
            shard.remove(&key);
        }
        drop(shard);
        registry.notify();
    }
}

fn metadata(hello: &Hello, peer: &PeerIdentity) -> Metadata {
    let kind = match hello.client_type {
        crate::auth::ClientType::Cli => Some("cli"),
        crate::auth::ClientType::Mcp => Some("mcp"),
        crate::auth::ClientType::Hub => Some("hub"),
        _ => None,
    };
    let mut info = Metadata {
        name: sanitize(&hello.client_info["name"], 128),
        platform: hello.client_info["platform"].clone(),
        app_kind: sanitize(&hello.client_info["appKind"], 32),
        os_name: sanitize(&hello.client_info["osName"], 48),
        os_version: sanitize(&hello.client_info["osVersion"], 48),
        device_model: sanitize(&hello.client_info["deviceModel"], 96),
        browser_name: sanitize(&hello.client_info["browserName"], 48),
    };
    if let Some(ua) = peer.user_agent.as_deref() {
        let os = if ["iPhone", "iPad", "iPod"].iter().any(|s| ua.contains(s)) {
            Some(("ios", "iOS"))
        } else if ua.contains("Android") {
            Some(("android", "Android"))
        } else if ua.contains("CrOS") {
            Some(("web", "ChromeOS"))
        } else if ["Windows NT", "Win64", "WOW64"]
            .iter()
            .any(|s| ua.contains(s))
        {
            Some(("windows", "Windows"))
        } else if ua.contains("Macintosh") || ua.contains("Mac OS X") {
            Some(("macos", "macOS"))
        } else if ua.contains("Linux") || ua.contains("X11") {
            Some(("linux", "Linux"))
        } else {
            None
        };
        if ua.contains("Electron/") {
            info.app_kind.get_or_insert_with(|| "desktop".into());
            if let Some((platform, name)) = os {
                if info.platform.is_null() {
                    info.platform = json!(platform);
                }
                info.os_name.get_or_insert_with(|| name.to_owned());
            }
        } else if hello.client_type == crate::auth::ClientType::Browser {
            let browser = if ["Edg/", "EdgA/", "EdgiOS/"].iter().any(|s| ua.contains(s)) {
                Some("Edge")
            } else if ua.contains("OPR/") {
                Some("Opera")
            } else if ua.contains("Firefox/") || ua.contains("FxiOS/") {
                Some("Firefox")
            } else if ua.contains("Chrome/") || ua.contains("CriOS/") {
                Some("Chrome")
            } else if ua.contains("Safari/") {
                Some("Safari")
            } else {
                None
            };
            info.app_kind.get_or_insert_with(|| "web".into());
            if let Some((_, os)) = os {
                info.os_name.get_or_insert_with(|| os.to_owned());
            }
            if let Some(browser) = browser {
                info.browser_name.get_or_insert_with(|| browser.to_owned());
                info.name.get_or_insert_with(|| {
                    info.os_name
                        .as_deref()
                        .map(|os| format!("{browser} on {os}"))
                        .unwrap_or_else(|| browser.to_owned())
                });
            }
        }
    }
    if hello.client_type == crate::auth::ClientType::Hub {
        info.name.get_or_insert_with(|| "Paseo Hub".into());
    }
    if info.app_kind.is_none() {
        info.app_kind = kind.map(str::to_owned);
    }
    info
}

fn sanitize(value: &Value, max: usize) -> Option<String> {
    let input = value.as_str()?;
    let cleaned: String = input
        .chars()
        .filter_map(|c| match c {
            '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}'
            | '\u{200e}'
            | '\u{200f}'
            | '\u{061c}' => None,
            '\t' | '\n' | '\u{000b}' | '\u{000c}' | '\r' => Some(' '),
            '\0'..='\u{001f}' | '\u{007f}' => None,
            _ => Some(c),
        })
        .collect();
    // ECMAScript whitespace differs from Rust (notably FEFF versus U+0085).
    let text = cleaned
        .split(|c: char| c.is_whitespace() && c != '\u{0085}' || c == '\u{feff}')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    // Avoid splitting surrogate pairs: a valid UTF-8 display string is required
    // by the Rust protocol boundary. ASCII/BMP limits match the Node helper.
    let mut units = 0;
    let clipped: String = text
        .chars()
        .take_while(|c| {
            units += c.len_utf16();
            units <= max
        })
        .collect();
    (!clipped.is_empty()).then_some(clipped)
}

#[cfg(test)]
#[path = "connected_clients_tests.rs"]
mod tests;
