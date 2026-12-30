//! Revalidate one local inspect selection across asynchronous connection steps.
use super::{
    CliError, Client, DaemonTarget, Duration, Instant, Path, Value, published_unix_path,
    read_instance, sleep, timeout, unix_path,
};

impl Client {
    /// Inspect may begin between unlink of an old record and publication of
    /// its replacement. Other commands retain their existing startup policy.
    pub(crate) async fn connect_inspect(
        target: &DaemonTarget,
        auth_home: &Path,
    ) -> Result<Self, CliError> {
        let DaemonTarget::Local { home } = target else {
            return Self::connect(target, auth_home).await;
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut delay = Duration::from_millis(40);
        loop {
            let failure = match Selection::read(home) {
                Err(error) => error.into(),
                Ok(selected) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    // Never time out a preferred Unix handshake and then switch
                    // to TCP. A raw connect failure can still fall back once.
                    let budget = if published_unix_path(&selected.instance).is_some() {
                        remaining
                    } else {
                        remaining.min(Duration::from_secs(1))
                    };
                    match timeout(
                        budget,
                        Self::open(target, auth_home, false, true, Some(&selected), None),
                    )
                    .await
                    {
                        Ok(Ok(client)) => return Ok(client),
                        Ok(Err(failure)) => failure,
                        Err(_) => stale().into(),
                    }
                }
            };
            if !failure.retryable
                || !(super::retryable_local(&failure.error, true)
                    || matches!(
                        failure.error.code.as_str(),
                        "DAEMON_STALE_SELECTION" | "DAEMON_INVALID_INSTANCE"
                    ))
            {
                return Err(failure.error);
            }
            sleep(delay.min(deadline.saturating_duration_since(Instant::now()))).await;
            if Instant::now() >= deadline {
                return Err(failure.error);
            }
            delay = (delay * 2).min(Duration::from_millis(400));
        }
    }
}

pub(super) fn stale() -> CliError {
    CliError::new(
        "DAEMON_STALE_SELECTION",
        "Daemon discovery metadata changed or no longer identifies a live daemon",
    )
}

#[derive(Debug)]
pub(super) struct Selection<'a> {
    home: &'a Path,
    pub address: String,
    pub instance: Value,
}

impl<'a> Selection<'a> {
    pub fn read(home: &'a Path) -> Result<Self, CliError> {
        let instance = read_instance(home)?.ok_or_else(super::daemon_not_running)?;
        let address = instance["listen"]
            .as_str()
            .ok_or_else(super::daemon_not_running)?
            .to_owned();
        validate_local_endpoint(&address)?;
        // Missing extensions are valid on legacy locks. A malformed value
        // must not silently disable an identity check in is_alive().
        let invalid_string = [
            "serverId",
            "startedAt",
            "bootId",
            "processStartTicks",
            "startTicks",
        ]
        .iter()
        .any(|key| !instance[*key].is_null() && instance[*key].as_str().is_none_or(str::is_empty));
        if !instance["pid"].is_u64()
            || invalid_string
            || (!instance["uid"].is_null() && !instance["uid"].is_u64())
            || (!instance["heartbeat"].is_null() && instance["heartbeat"] != true)
        {
            return Err(CliError::new(
                "DAEMON_INVALID_INSTANCE",
                "Invalid daemon instance identity",
            ));
        }
        // Match daemon status even when a port has already been reused.
        if !crate::lifecycle::is_alive(&instance) {
            return Err(stale());
        }

        Ok(Self {
            home,
            address,
            instance,
        })
    }

    // The persistent serverId can survive a restart, even with a changed
    // transport. Recheck the actual owner as well as the published generation.
    pub fn ensure_current(&self) -> Result<(), CliError> {
        let current = read_instance(self.home)?.ok_or_else(stale)?;
        if [
            "listen",
            "unixSocket",
            "serverId",
            "pid",
            "startedAt",
            "bootId",
            "processStartTicks",
            "startTicks",
            "uid",
            "heartbeat",
        ]
        .iter()
        .all(|key| current[*key] == self.instance[*key])
            && crate::lifecycle::is_alive(&current)
        {
            Ok(())
        } else {
            Err(stale())
        }
    }

    pub fn verify_server(&self, info: &Value) -> Result<(), CliError> {
        if let Some(expected) = self.instance["serverId"].as_str()
            && info["serverId"].as_str() != Some(expected)
        {
            return Err(stale());
        }
        self.ensure_current()
    }
}

pub(super) fn validate_local_endpoint(address: &str) -> Result<(), CliError> {
    if let Some(path) = unix_path(address) {
        if path.is_absolute() && !address.contains('\0') {
            return Ok(());
        }
    } else {
        let valid = if address.starts_with("ws://") {
            address
                .parse::<tokio_tungstenite::tungstenite::http::Uri>()
                .ok()
                .and_then(|uri| {
                    let host = uri.host()?.trim_start_matches('[').trim_end_matches(']');
                    let loopback = host.eq_ignore_ascii_case("localhost")
                        || host
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback());
                    Some(loopback && uri.port_u16().is_some_and(|port| port != 0))
                })
                .unwrap_or(false)
        } else {
            address
                .strip_prefix("tcp://")
                .unwrap_or(address)
                .parse::<std::net::SocketAddr>()
                .is_ok_and(|socket| socket.ip().is_loopback() && socket.port() != 0)
        };
        if valid {
            return Ok(());
        }
    }
    Err(CliError::new(
        "DAEMON_INVALID_INSTANCE",
        "Daemon instance contains an invalid local endpoint",
    ))
}
