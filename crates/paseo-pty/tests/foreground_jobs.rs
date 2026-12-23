//! Real job control in an isolated interactive shell, not `exec` in the shell's group.
#![cfg(target_os = "linux")]

use std::{fs, path::Path, time::Duration};

use paseo_pty::{Session, SessionOptions, Subscription, TerminalSize};
use tempfile::TempDir;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(15);

// The background job reads a private pipe, never the terminal. A reply after
// Ctrl-C proves it is still running, not merely present as a stopped job/zombie.
const JOBS: &str = r#"
stty -echo
trap 'printf "@shell-interrupted:%s\n" "$$"' INT
coproc BG {
    trap 'exit 130' INT
    while IFS= read -r request; do
        printf '%s:%s\n' "$request" "$BASHPID"
    done
}
probe() {
    printf '%s\n' "$1" >&"${BG[1]}" &&
        IFS= read -r reply <&"${BG[0]}" &&
        printf '@%s\n' "$reply"
}
foreground() {
    trap 'printf "@winch:%s:%s\n" "$BASHPID" "$(stty size)"' WINCH
    printf '@foreground:%s\n@size:%s\n' "$BASHPID" "$(stty size)"
    while IFS= read -r input; do :; done
}
probe before
"#;

struct Events {
    sub: Subscription,
    pending: Vec<u8>,
}

impl Events {
    // Keep partial lines across chunks and any later events in the same chunk.
    async fn next(&mut self, expected: &str) -> String {
        loop {
            if let Some(end) = self.pending.iter().position(|&b| b == b'\n') {
                let line = String::from_utf8(self.pending.drain(..=end).collect()).unwrap();
                if let Some(event) = line.trim_end().strip_prefix('@') {
                    let (name, value) = event.split_once(':').unwrap();
                    assert_eq!(name, expected, "unexpected PTY event: {event}");
                    return value.to_owned();
                }
            } else {
                let chunk = self.sub.recv().await.expect("PTY ended before event");
                self.pending.extend_from_slice(&chunk.data);
            }
        }
    }
}

// Linux /proc/<pid>/stat fields 4, 5 and 8, after the parenthesized comm.
fn groups(pid: u32) -> (u32, u32, u32) {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let mut fields = stat.rsplit_once(") ").unwrap().1.split_whitespace();
    let parent = fields.nth(1).unwrap().parse().unwrap();
    let group = fields.next().unwrap().parse().unwrap();
    let tty_foreground = fields.nth(2).unwrap().parse().unwrap();
    (parent, group, tty_foreground)
}

fn assert_reaped(pid: u32) {
    assert!(
        !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
        "unreaped PID {pid}"
    );
}

async fn exercise(session: Session) -> [u32; 4] {
    let shell = session.pid();
    let mut sub = session.attach();
    let pending = std::mem::take(&mut sub.replay.data);
    let mut events = Events { sub, pending };
    let ready = format!("{shell}:0");
    assert_eq!(events.next("prompt").await, ready);
    let (supervisor, group, owner) = groups(shell);
    assert_eq!((group, owner), (shell, shell));

    session.write(b"source ./jobs.sh\n").await.unwrap();
    let background = events.next("before").await.parse().unwrap();
    assert_eq!(events.next("prompt").await, ready);

    // Parentheses force a separate foreground job with the default SIGINT action.
    session.write(b"( foreground )\n").await.unwrap();
    let foreground = events.next("foreground").await.parse().unwrap();
    assert_eq!(events.next("size").await, "27 83");
    assert_eq!(groups(foreground), (shell, foreground, foreground));
    assert_eq!(groups(background), (shell, background, foreground));

    session
        .resize(TerminalSize {
            rows: 41,
            cols: 109,
        })
        .unwrap();
    // Bash may defer the WINCH trap until its current read completes. Wake it
    // without printing anything; only the signal handler can acknowledge resize.
    session.write(b"\n").await.unwrap();
    assert_eq!(events.next("winch").await, format!("{foreground}:41 109"));
    session.write(b"\x03").await.unwrap();
    assert_eq!(events.next("prompt").await, format!("{shell}:130"));
    assert_eq!(groups(shell), (supervisor, shell, shell));
    assert_reaped(foreground);

    session.write(b"probe after\n").await.unwrap();
    assert_eq!(events.next("after").await, background.to_string());
    assert_eq!(events.next("prompt").await, ready);
    assert_eq!(groups(background), (shell, background, shell));
    [foreground, background, shell, supervisor]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctrl_c_interrupts_only_the_resized_foreground_job() {
    let home = TempDir::new().unwrap();
    fs::write(home.path().join("jobs.sh"), JOBS).unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = "/bin/bash".into();
    options.args = ["--noprofile", "--norc", "--noediting", "-i"]
        .map(Into::into)
        .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert("PATH".into(), "/bin:/usr/bin".into());
    options.env.insert("TERM".into(), "dumb".into());
    options.env.insert("PS1".into(), "".into());
    options.env.insert(
        "PROMPT_COMMAND".into(),
        r#"printf '\n@prompt:%s:%s\n' "$$" "$?""#.into(),
    );
    options.size = TerminalSize { rows: 27, cols: 83 };
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup")
        .unwrap();

    // Keep a handle outside the task so even a panic or timeout gets a bounded close.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone()))).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    if !matches!(result, Ok(Ok(_))) {
        eprintln!(
            "PTY transcript: {:?}",
            String::from_utf8_lossy(&session.replay().data)
        );
    }
    assert_eq!(exit.error, None, "{exit:?}");
    for pid in result
        .expect("job control failed")
        .expect("job control timed out")
    {
        assert_reaped(pid);
    }
}
