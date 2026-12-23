//! Decode complete CLI snapshots. Keep only safe display rows in the replay ring.
use serde_json::Value;
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read};

const MAX_BYTES: u64 = 8 * 1024 * 1024;
const FRAME_BYTES: usize = 256 * 1024;
const MAX_FRAMES: usize = 4096;
const HISTORY: usize = 32;
const ROWS: usize = 256;
pub const FILTER_LEN: usize = 64;

pub fn printable(c: char) -> bool {
    !c.is_control()
        && !matches!(c, '\u{061c}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}' | '\u{feff}')
}

// Hide the whole field, not just ESC (an OSC payload could itself be sensitive).
// Check before clipping so a truncated credential marker cannot escape detection.
pub fn field(text: &str, limit: usize) -> String {
    let lower = text.to_ascii_lowercase();
    let markers = [
        "token",
        "password",
        "passwd",
        "secret",
        "authorization",
        "bearer ",
        "cookie",
        "api_key",
        "api-key",
        "api key",
        "apikey",
        "private key",
        "github_pat_",
        "ghp_",
        "://",
    ];
    // A key prefix should not hide ordinary names such as task-42.
    let key = lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
        .any(|word| word.starts_with("sk-"));
    if !text.chars().all(printable) || key || markers.iter().any(|&m| lower.contains(m)) {
        return "[hidden]".into();
    }
    text.chars().take(limit).collect()
}

#[derive(Default)]
pub struct History {
    pub frames: VecDeque<Frame>,
    pub bad: usize,
    pub dropped: usize,
}

impl History {
    fn push(&mut self, bytes: &[u8]) {
        let Some(frame) = Frame::parse(bytes) else {
            self.bad += 1;
            return;
        };
        if self.frames.len() == HISTORY {
            self.frames.pop_front();
            self.dropped += 1;
        }
        self.frames.push_back(frame);
    }

    pub fn load(input: impl Read, replay: bool) -> Result<Self, &'static str> {
        let mut history = Self::default();
        let mut buf = Vec::new();
        let mut reader = BufReader::new(input.take(MAX_BYTES + 1));
        if replay {
            // Bound read_until itself. Never parse the tail of an oversized line as a new frame.
            let mut count = 0;
            loop {
                buf.clear();
                let n = (&mut reader)
                    .take(FRAME_BYTES as u64 + 1)
                    .read_until(b'\n', &mut buf)
                    .map_err(|_| "input read failed")?;
                if n == 0 {
                    break;
                }
                if buf.last() == Some(&b'\n') {
                    buf.pop();
                }
                if buf.len() > FRAME_BYTES {
                    reader.skip_until(b'\n').map_err(|_| "input read failed")?;
                    history.bad += 1;
                } else if buf.iter().all(u8::is_ascii_whitespace) {
                    continue;
                } else {
                    history.push(&buf);
                }
                count += 1;
                if count > MAX_FRAMES {
                    return Err("frame limit exceeded");
                }
            }
            if reader.get_ref().limit() == 0 {
                return Err("input limit exceeded");
            }
        } else {
            reader
                .take(FRAME_BYTES as u64 + 1)
                .read_to_end(&mut buf)
                .map_err(|_| "input read failed")?;
            history.push(&buf);
        }
        if history.frames.is_empty() {
            return Err("no valid frames");
        }
        Ok(history)
    }
}

pub struct Frame {
    kind: &'static str,
    rows: Vec<String>,
    truncated: usize,
}

impl Frame {
    fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > FRAME_BYTES {
            return None;
        }
        let v: Value = serde_json::from_slice(bytes).ok()?;
        if let Some(sessions) = v.as_array() {
            let mut rows = Vec::new();
            for session in sessions {
                let id = session["id"].as_str()?;
                let name = session["name"].as_str()?;
                let provider = session["provider"].as_str()?;
                let status = session["status"].as_str()?;
                if id.is_empty() || status.is_empty() {
                    return None;
                }
                if rows.len() < ROWS {
                    rows.push(format!(
                        "{} {} {} {}",
                        field(status, 24),
                        field(id, 7),
                        field(name, 96),
                        field(provider, 48)
                    ));
                }
            }
            return Some(Self {
                kind: "sessions",
                truncated: sessions.len() - rows.len(),
                rows,
            });
        }
        let mut rows = Vec::new();
        let kind = if v.get("checks").is_some() {
            let ok = v["ok"].as_bool()?;
            let mut error = false;
            for check in v["checks"].as_array()? {
                let name = check["name"].as_str()?;
                let status = check["status"].as_str()?;
                if !matches!(
                    name,
                    "home" | "processes" | "disk" | "providers" | "daemon" | "relay"
                ) || !matches!(status, "ok" | "warning" | "error" | "skipped")
                    || rows.len() == ROWS
                {
                    return None;
                }
                error |= status == "error";
                rows.push(format!("{name} {status}"));
            }
            if error == ok {
                return None;
            }
            if ok { "doctor ok" } else { "doctor error" }
        } else {
            if let Some(local) = v.get("localDaemon") {
                let state = local.as_str()?;
                if !matches!(state, "running" | "not_ready" | "stopped") {
                    return None;
                }
                rows.push(format!("localDaemon {state}"));
            }
            let state = v["connectedDaemon"].as_str()?;
            if !matches!(
                state,
                "reachable" | "not_probed" | "auth_failed" | "auth_required" | "unreachable"
            ) {
                return None;
            }
            rows.push(format!("connectedDaemon {state}"));
            "status"
        };
        Some(Self {
            kind,
            rows,
            truncated: 0,
        })
    }

    pub fn view(&self, query: &str) -> (String, Vec<&str>) {
        let mut title = self.kind.to_owned();
        let mut rows: Vec<_> = self.rows.iter().map(String::as_str).collect();
        if self.kind == "sessions" {
            if !query.is_empty() {
                let needle = query.to_lowercase();
                rows.retain(|row| row.to_lowercase().contains(&needle));
            }
            title.push_str(&format!(" {}/{}", rows.len(), self.rows.len()));
            if self.truncated > 0 {
                title.push_str(&format!(" truncated={}", self.truncated));
            }
        }
        if rows.is_empty() {
            rows.push("(empty)");
        }
        (title, rows)
    }
}
