//! First-run configuration and pairing flow. All state belongs to the selected home.
use crate::{
    CliError,
    args::{GlobalArgs, OnboardArgs, VoiceChoice},
    client::{Client, RPC_TIMEOUT, read_instance},
    lifecycle,
    target::DaemonTarget,
};
use serde_json::{Value, json};
use std::{
    io::{IsTerminal, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

const MAX_CONFIG: u64 = 1024 * 1024;

/// Oracle-verified `paseo onboard --help` surface from Paseo CLI 0.18.2.
pub const HELP: &str = r#"Usage: paseo onboard [options]

Run first-time setup, start daemon, and print pairing instructions

Options:
  --home <path>          Local daemon home (default: ~/.paseo)
  --listen <listen>      Listen target (host:port, port, or unix socket path)
  --port <port>          Port to listen on (default: 6767)
  --relay                Enable relay connection without prompting
  --no-relay             Disable relay connection
  --no-mcp               Disable the Agent MCP HTTP endpoint
  --hostnames <hosts>    Daemon hostnames (comma-separated, e.g.
                         "myhost,.example.com" or "true" for any)
  --timeout <seconds>    Max time to wait for daemon readiness (default: 600)
  --voice <mode>         Voice setup mode: ask, enable, disable (default:
                         "ask")
  -o, --format <format>  output format: table, json, yaml (default: "table")
  --json                 output in JSON format (alias for --format json)
  -q, --quiet            minimal output (IDs only)
  --no-headers           omit table headers
  --no-color             disable colored output
  --host <host>          Explicit daemon endpoint: host:port, TCP, socket, SSH,
                         or pairing URL (default: local home). For TLS, use
                         wss://host:port.
  -v, --version          output the version number
  -h, --help             display help for command
"#;
fn err(code: &str, message: &str) -> CliError {
    CliError::new(code, message)
}

fn config_path(home: &Path) -> Result<Value, CliError> {
    match std::fs::symlink_metadata(home) {
        Ok(meta) if !meta.file_type().is_dir() => {
            return Err(err(
                "ONBOARD_HOME_INVALID",
                "Selected home must be a real directory",
            ));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir_all(home)
            .map_err(|_| err("ONBOARD_HOME_INVALID", "Cannot create selected home"))?,
        Err(_) => return Err(err("ONBOARD_HOME_INVALID", "Cannot inspect selected home")),
        _ => {}
    }
    let path = home.join("config.json");
    let mut options = std::fs::OpenOptions::new();
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = match options.open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(json!({"version":1})),
        Err(_) => {
            return Err(err(
                "ONBOARD_CONFIG_INVALID",
                "Cannot safely read selected home's configuration",
            ));
        }
    };
    if !file.metadata().is_ok_and(|m| m.is_file()) {
        return Err(err(
            "ONBOARD_CONFIG_INVALID",
            "Selected home's configuration must be a regular file",
        ));
    }
    use std::io::Read;
    let mut bytes = Vec::new();
    file.take(MAX_CONFIG + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| {
            err(
                "ONBOARD_CONFIG_INVALID",
                "Cannot read selected home's configuration",
            )
        })?;
    if bytes.len() as u64 > MAX_CONFIG {
        return Err(err(
            "ONBOARD_CONFIG_INVALID",
            "Selected home's configuration is too large",
        ));
    }
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| {
        err(
            "ONBOARD_CONFIG_INVALID",
            "Selected home's configuration is invalid JSON",
        )
    })?;
    if !value.is_object() {
        return Err(err(
            "ONBOARD_CONFIG_INVALID",
            "Selected home's configuration must be an object",
        ));
    }
    for (parent, child) in [(&value, "daemon"), (&value, "app"), (&value, "features")] {
        if parent.get(child).is_some_and(|entry| !entry.is_object()) {
            return Err(err(
                "ONBOARD_CONFIG_INVALID",
                "Selected home's configuration has an invalid section",
            ));
        }
    }
    for section in ["cors", "relay", "mcp"] {
        if value["daemon"]
            .get(section)
            .is_some_and(|entry| !entry.is_object())
        {
            return Err(err(
                "ONBOARD_CONFIG_INVALID",
                "Selected home's configuration has an invalid daemon section",
            ));
        }
    }
    if !value["daemon"]["listen"].is_string() && !value["daemon"]["listen"].is_null() {
        return Err(err(
            "ONBOARD_CONFIG_INVALID",
            "Selected home's listen address is invalid",
        ));
    }
    if !value["app"]["baseUrl"].is_string() && !value["app"]["baseUrl"].is_null() {
        return Err(err(
            "ONBOARD_CONFIG_INVALID",
            "Selected home's application URL is invalid",
        ));
    }
    for section in ["dictation", "voiceMode"] {
        if value["features"]
            .get(section)
            .is_some_and(|entry| !entry.is_object())
            || (!value["features"][section]["enabled"].is_boolean()
                && !value["features"][section]["enabled"].is_null())
        {
            return Err(err(
                "ONBOARD_CONFIG_INVALID",
                "Selected home's voice configuration is invalid",
            ));
        }
    }
    Ok(value)
}

fn write_config(home: &Path, value: &Value) -> Result<(), CliError> {
    let path = home.join("config.json");
    let tmp = home.join(format!(".onboard-config-{}.tmp", std::process::id()));
    let bytes = serde_json::to_vec_pretty(value).map_err(|_| {
        err(
            "ONBOARD_CONFIG_WRITE_FAILED",
            "Cannot encode daemon configuration",
        )
    })?;
    let save_error = || {
        err(
            "ONBOARD_CONFIG_WRITE_FAILED",
            "Cannot save daemon configuration",
        )
    };
    // Only a successful exclusive create gives us a temporary file to remove.
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp)
        .map_err(|_| save_error())?;
    let result = (|| -> std::io::Result<()> {
        f.write_all(&bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
        return Err(save_error());
    }
    Ok(())
}

fn pairing_offer_result(result: Result<Value, CliError>) -> Result<Value, CliError> {
    result.map_err(|_| err("ONBOARD_RPC_FAILED", "Daemon pairing offer request failed"))
}

fn valid_hostname(value: &str) -> bool {
    let host = value.trim();
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

fn validate_listen(value: &str) -> Result<String, CliError> {
    let addr: std::net::SocketAddr = value.parse().map_err(|_| {
        err(
            "ONBOARD_INVALID_LISTEN",
            "Listen address must be a loopback socket address",
        )
    })?;
    if !addr.ip().is_loopback() {
        return Err(err(
            "ONBOARD_INVALID_LISTEN",
            "Daemon must listen on a loopback address",
        ));
    }
    Ok(addr.to_string())
}
fn qr_display(qr: Option<&str>, is_tty: bool, width: Option<usize>) -> (bool, Option<String>) {
    let Some(qr) = qr else {
        return (false, None);
    };
    if !is_tty || width.is_none() {
        return (
            false,
            Some("QR code not shown because terminal width could not be detected.".to_owned()),
        );
    }
    let required = paseo_daemon::pairing::qr_visible_width(qr) + 1;
    if width.unwrap() < required {
        return (
            false,
            Some(format!(
                "QR code not shown. Resize the terminal to at least {required} columns, then run this command again."
            )),
        );
    }
    (true, None)
}

fn columns() -> Option<usize> {
    if let Ok(v) = std::env::var("COLUMNS")
        && let Ok(n) = v.parse::<usize>()
    {
        return Some(n);
    }
    #[cfg(unix)]
    {
        let mut size = libc::winsize {
            ws_row: 0,
            ws_col: 0,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        if unsafe { libc::ioctl(1, libc::TIOCGWINSZ, &mut size) } == 0 && size.ws_col > 0 {
            return Some(size.ws_col as usize);
        }
    }
    None
}

pub async fn execute(
    args: &OnboardArgs,
    global: &GlobalArgs,
    target: &DaemonTarget,
    _auth_home: &Path,
) -> Result<(), CliError> {
    let DaemonTarget::Local { home } = target else {
        return Err(err(
            "ONBOARD_LOCAL_ONLY",
            "Onboard requires a local home; remote hosts are not supported",
        ));
    };
    let mut config = config_path(home)?;
    let listen = if let Some(port) = args.port {
        validate_listen(&format!("127.0.0.1:{port}"))?
    } else if let Some(value) = args.listen.as_deref() {
        validate_listen(value)?
    } else if let Some(value) = config["daemon"]["listen"].as_str() {
        validate_listen(value)?
    } else {
        "127.0.0.1:0".to_owned()
    };
    let was_running = read_instance(home)
        .map_err(|_| err("ONBOARD_START_FAILED", "Cannot inspect selected daemon"))?
        .as_ref()
        .is_some_and(lifecycle::is_alive);
    let previous = config.clone();
    config["version"] = json!(1);
    config["daemon"]["listen"] = json!(listen);
    if !config["daemon"]["cors"]["allowedOrigins"].is_array() {
        config["daemon"]["cors"]["allowedOrigins"] = json!(["https://app.paseo.sh"]);
    }
    if args.relay || args.no_relay {
        config["daemon"]["relay"]["enabled"] = json!(args.relay);
    }
    if !config["app"]["baseUrl"].is_string() {
        config["app"]["baseUrl"] = json!(paseo_daemon::pairing::DEFAULT_APP_BASE_URL);
    }
    if args.no_mcp {
        config["daemon"]["mcp"]["enabled"] = json!(false);
    }
    if !args.hostnames.is_empty() {
        let hostnames = if args.hostnames.len() == 1 && args.hostnames[0].trim() == "true" {
            json!(true)
        } else {
            let mut values = Vec::new();
            for item in &args.hostnames {
                values.extend(
                    item.split(',')
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned),
                );
            }
            json!(values)
        };
        if let Some(values) = hostnames.as_array()
            && values.iter().any(|host| {
                host.as_str().is_none_or(|host| {
                    let dns = host.strip_prefix('.').unwrap_or(host);
                    !valid_hostname(dns)
                })
            })
        {
            return Err(err(
                "ONBOARD_INVALID_HOSTNAME",
                "Allowed hostnames must be valid DNS hostnames",
            ));
        }
        config["daemon"]["hostnames"] = hostnames;
    }
    if args.voice != VoiceChoice::Ask {
        let enabled = args.voice == VoiceChoice::Enable;
        config["features"]["dictation"]["enabled"] = json!(enabled);
        config["features"]["voiceMode"]["enabled"] = json!(enabled);
    } else {
        let enabled = config["features"]["voiceMode"]["enabled"]
            .as_bool()
            .or_else(|| config["features"]["dictation"]["enabled"].as_bool())
            .unwrap_or(false);
        config["features"]["dictation"]["enabled"] = json!(enabled);
        config["features"]["voiceMode"]["enabled"] = json!(enabled);
    }
    // Only touch the config file when the effective document changed, so a
    // repeated onboard performs zero writes and keeps mtime, inode and identity.
    let changed = config != previous;
    if changed {
        write_config(home, &config)?;
    }
    // The running daemon is the only authority on whether persisted parameters
    // need a restart: ask it first and stop/start only when it reports paths.
    let mut client = match (was_running, Client::connect(target, home).await) {
        (true, Ok(existing)) => Some(existing),
        _ => None,
    };
    if let Some(existing) = client.as_mut() {
        let reload = existing
            .request(json!({"type":"daemon.config.reload.request"}), RPC_TIMEOUT)
            .await
            .map_err(|_| err("ONBOARD_RPC_FAILED", "Daemon configuration reload failed"))?;
        if reload["restartRequiredPaths"]
            .as_array()
            .is_some_and(|paths| !paths.is_empty())
        {
            lifecycle::stop(target, args.timeout.min(30.0), false, false, 2.0)
                .await
                .map_err(|_| {
                    err(
                        "ONBOARD_START_FAILED",
                        "Cannot safely restart selected daemon",
                    )
                })?;
            client = None;
        }
    }
    let mut client = match client {
        Some(client) => client,
        None => {
            lifecycle::start_silent(target, args.timeout, Some(&listen), global)
                .await
                .map_err(|error| {
                    err(
                        if error.code == "DAEMON_NOT_READY" {
                            "ONBOARD_DAEMON_NOT_READY"
                        } else {
                            "ONBOARD_START_FAILED"
                        },
                        "Daemon did not become ready for onboarding",
                    )
                })?;
            Client::connect(target, home).await.map_err(|_| {
                err(
                    "ONBOARD_DAEMON_NOT_READY",
                    "Daemon did not become ready for onboarding",
                )
            })?
        }
    };
    let offer = pairing_offer_result(
        client
            .request(
                json!({"type":"daemon.get_pairing_offer.request"}),
                RPC_TIMEOUT,
            )
            .await,
    )?;
    let url = offer["url"].as_str().filter(|s| !s.is_empty());
    let qr = offer["qr"].as_str();
    if !args.no_relay && (url.is_none() || offer["relayEnabled"] != true) {
        return Err(err(
            "ONBOARD_OFFER_UNAVAILABLE",
            "Daemon did not provide a pairing offer",
        ));
    }
    let pid = read_instance(home)
        .map_err(|_| err("ONBOARD_START_FAILED", "Cannot inspect selected daemon"))?
        .and_then(|v| v["pid"].as_u64());
    let (display_qr, qr_note) = qr_display(qr, std::io::stdout().is_terminal(), columns());
    let qr_note = qr_note.or_else(|| {
        (qr.is_none() && url.is_some())
            .then(|| "QR code is unavailable. Use the pairing link below.".to_owned())
    });
    let listen = read_instance(home)
        .map_err(|_| err("ONBOARD_START_FAILED", "Cannot inspect selected daemon"))?
        .and_then(|value| value["listen"].as_str().map(str::to_owned));
    let data = json!({"url":url,"qr":qr,"relayEnabled":offer["relayEnabled"],"listen":listen,"pid":pid,"alreadyRunning":was_running,"note":qr_note});
    let mut out = std::io::stdout().lock();
    let failed = |_| err("OUTPUT_FAILED", "Cannot write output");
    if global.json || global.effective_format() == crate::args::Format::Json {
        writeln!(out, "{data}").map_err(failed)?;
    } else {
        if display_qr {
            writeln!(out, "Scan to pair:\n{}", qr.unwrap()).map_err(failed)?;
        }
        if let Some(url) = url {
            writeln!(out,
                "Pairing link:\n{url}\nTreat this pairing link like a password; anyone with it can pair a client."
            ).map_err(failed)?;
        }
        if let Some(note) = qr_note {
            writeln!(out, "{note}").map_err(failed)?;
        } else if args.no_relay {
            writeln!(
                out,
                "Relay pairing skipped because --no-relay was provided."
            )
            .map_err(failed)?;
        }
        writeln!(
            out,
            "Next steps: open the Paseo app and scan the QR code or use the pairing link."
        )
        .map_err(failed)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_rename_only_removes_our_temporary_file() {
        let home = tempfile::tempdir().unwrap();
        let target = home.path().join("config.json");
        std::fs::create_dir(&target).unwrap();
        let marker = target.join("keep");
        std::fs::write(&marker, b"original").unwrap();
        let error = write_config(home.path(), &serde_json::json!({"version":1})).unwrap_err();
        assert_eq!(error.code, "ONBOARD_CONFIG_WRITE_FAILED");
        assert_eq!(std::fs::read(marker).unwrap(), b"original");
        assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 1);
    }

    #[test]
    fn pairing_rpc_errors_are_stable_and_do_not_echo_remote_details() {
        let result = pairing_offer_result(Err(CliError::new(
            "UPSTREAM_SECRET_ERROR",
            "untrusted response contains secret material",
        )));
        let error = result.unwrap_err();
        assert_eq!(error.code, "ONBOARD_RPC_FAILED");
        assert_eq!(error.message, "Daemon pairing offer request failed");
        assert!(!error.message.contains("secret material"));
    }

    #[test]
    fn rejects_non_loopback_listen() {
        assert_eq!(
            validate_listen("0.0.0.0:6767").unwrap_err().code,
            "ONBOARD_INVALID_LISTEN"
        );
        assert!(validate_listen("127.0.0.1:0").is_ok());
    }
    #[test]
    fn rejects_invalid_hostnames() {
        for host in [
            "",
            "bad host",
            "-bad.example",
            "good..example",
            "a.example:443",
        ] {
            assert!(!valid_hostname(host), "accepted {host:?}");
        }
        assert!(valid_hostname("one.example"));
        assert!(valid_hostname(" node-2.example "));
    }

    #[test]
    fn non_tty_and_narrow_terminals_never_claim_the_qr_was_displayed() {
        let qr = "1234567890";
        let (shown, note) = qr_display(Some(qr), false, Some(200));
        assert!(!shown);
        assert!(note.unwrap().contains("terminal width"));
        let (shown, note) = qr_display(Some(qr), true, Some(10));
        assert!(!shown);
        assert!(note.unwrap().contains("at least 11 columns"));
        let (shown, note) = qr_display(Some(qr), true, Some(11));
        assert!(shown);
        assert!(note.is_none());
    }

    #[test]
    fn rejects_damaged_or_non_object_config() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config.json"), "{oops").unwrap();
        assert_eq!(
            config_path(dir.path()).unwrap_err().code,
            "ONBOARD_CONFIG_INVALID"
        );
    }
}
