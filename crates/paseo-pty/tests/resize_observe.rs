//! Observe the slave's window size during a numbered stream of foreground output.
#![cfg(target_os = "linux")]

use std::{fs, path::Path, time::Duration};

use paseo_pty::{Session, SessionOptions, Subscription, TerminalSize};
use tempfile::TempDir;
use tokio::{sync::broadcast::error::RecvError, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);
const INITIAL: TerminalSize = TerminalSize { rows: 27, cols: 83 };
const TALL: TerminalSize = TerminalSize { rows: 54, cols: 61 };
const WIDE: TerminalSize = TerminalSize {
    rows: 18,
    cols: 137,
};

// The trap only records activity. A separate input barrier makes the size
// sample causal even if the kernel coalesces WINCH or Bash defers the trap.
const OBSERVER: &str = r#"
    set -eu
    stty raw -echo
    winch=missing
    trap 'winch=seen' WINCH
    printf '@ready:%s:%s\n' "$$" "$(stty size)"
    while IFS= read -r tag; do
        if [[ $tag == quit ]]; then
            printf '@done:%s\n' "$winch"
            exit 0
        fi
        for ((i=0; i<64; i++)); do
            if ((i == 32)); then
                IFS= read -r probe
                printf '@%s:%s:%s\n' "$probe" "$tag" "$(stty size)"
            fi
            printf '@data:%s:%02d\n' "$tag" "$i"
        done
    done
    exit 91
"#;

struct Output {
    sub: Subscription,
    bytes: Vec<u8>,
    checked: usize,
}

impl Output {
    // A line can span reads, and the same read can include later lines.
    async fn expect(&mut self, line: &str) {
        let end = self.checked + line.len();
        while self.bytes.len() < end {
            let chunk = self.sub.recv().await.expect("missing foreground output");
            assert_eq!(chunk.offset, self.bytes.len() as u64);
            self.bytes.extend_from_slice(&chunk.data);
        }
        assert_eq!(
            &self.bytes[self.checked..end],
            line.as_bytes(),
            "expected {line:?}"
        );
        self.checked = end;
    }
}

async fn exercise(session: Session) -> u32 {
    let mut sub = session.attach();
    assert_eq!(sub.replay.start_offset, 0);
    let bytes = std::mem::take(&mut sub.replay.data);
    let mut output = Output {
        sub,
        bytes,
        checked: 0,
    };
    let pid = session.pid();
    output
        .expect(&format!("@ready:{pid}:{} {}\n", INITIAL.rows, INITIAL.cols))
        .await;

    // Linux stat fields 4, 5 and 8 are PPID, process group and tty foreground group.
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let mut fields = stat.rsplit_once(") ").unwrap().1.split_whitespace();
    let supervisor = fields.nth(1).unwrap().parse().unwrap();
    assert_eq!(fields.next().unwrap().parse::<u32>().unwrap(), pid);
    assert_eq!(fields.nth(2).unwrap().parse::<u32>().unwrap(), pid);

    let targets = [TALL, WIDE, TALL, WIDE, TALL, WIDE, TALL, WIDE, INITIAL];
    for (round, target) in targets.into_iter().enumerate() {
        session
            .write(format!("{round}\n").as_bytes())
            .await
            .unwrap();
        for line in 0..32 {
            output.expect(&format!("@data:{round}:{line:02}\n")).await;
            if line % 8 == 0 {
                // No acknowledgement between the individual resizes in a burst.
                for _ in 0..4 {
                    session.resize(TALL).unwrap();
                    session.resize(WIDE).unwrap();
                }
            }
        }
        session.resize(target).unwrap();
        session.write(b"size\n").await.unwrap();
        output
            .expect(&format!("@size:{round}:{} {}\n", target.rows, target.cols))
            .await;
        // This half cannot already be buffered when the resize happens.
        for line in 32..64 {
            output.expect(&format!("@data:{round}:{line:02}\n")).await;
        }
    }

    session.write(b"quit\n").await.unwrap();
    let exit = session.wait().await;
    assert!(exit.success(), "{exit:?}");
    assert_eq!(exit.signal, None);
    output.expect("@done:seen\n").await;
    assert_eq!(output.checked, output.bytes.len());
    assert_eq!(output.sub.recv().await.unwrap_err(), RecvError::Closed);
    assert_eq!(session.replay().data, output.bytes);
    supervisor
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_observes_resize_bursts_and_restored_size_without_output_gaps() {
    let home = TempDir::new().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = "/bin/bash".into();
    options.args = ["--noprofile", "--norc", "-c", OBSERVER]
        .map(Into::into)
        .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert("PATH".into(), "/bin:/usr/bin".into());
    options.size = INITIAL;
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup")
        .unwrap();

    // Retain a handle so panic and timeout both go through bounded cleanup.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone()))).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    assert_eq!(exit.error, None, "{exit:?}");
    let supervisor = result
        .expect("resize interaction failed")
        .expect("resize interaction timed out");
    for pid in [session.pid(), supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
}
