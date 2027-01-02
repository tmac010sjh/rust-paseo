//! Real Linux N_TTY restart rules and control-byte remapping.
#![cfg(target_os = "linux")]

#[path = "flow_control_edges/fixture.rs"]
mod fixture;

use std::{fs, path::Path, time::Duration};

use fixture::{
    CUSTOM_START, CUSTOM_STOP, Events, LIMIT,
    Mode::{self, Any, Custom, Disabled, Standard, StartDisabled, StopDisabled},
    READY, START, STOP,
};
use paseo_pty::{Session, SessionExit, Subscription};
use tokio::{
    sync::broadcast::error::{RecvError, TryRecvError},
    time::{error::Elapsed, timeout},
};

use Probe::{Blocked, Written};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probe {
    Blocked,
    Written,
}

struct Terminal {
    session: Session,
    events: Events,
    sub: Subscription,
    bytes: Vec<u8>,
}

impl Terminal {
    async fn attach(session: Session, events: Events) -> Self {
        let mut sub = session.attach();
        assert_eq!(sub.replay.start_offset, 0);
        let bytes = std::mem::take(&mut sub.replay.data);
        assert_eq!(sub.replay.end_offset, bytes.len() as u64);
        let mut tty = Self {
            session,
            events,
            sub,
            bytes,
        };
        // The libtest banner can straddle the replay/live boundary.
        while !tty.bytes.ends_with(READY) {
            tty.receive().await;
        }
        tty
    }

    async fn receive(&mut self) {
        let chunk = self.sub.recv().await.expect("missing live PTY output");
        assert_eq!(chunk.offset, self.bytes.len() as u64);
        self.bytes.extend_from_slice(&chunk.data);
        assert_eq!(chunk.end_offset(), self.bytes.len() as u64);
    }

    async fn sample<const N: usize>(&mut self, input: &[u8], read: &[u8; N], expected: Probe) {
        self.session.write(input).await.unwrap();
        self.expect_probe(read, expected).await;
    }

    async fn expect_probe<const N: usize>(&mut self, read: &[u8; N], expected: Probe) {
        let [outcome, len] = self.events.read().await;
        assert_eq!(usize::from(len), N, "expected slave input {read:?}");
        assert_eq!(&self.events.read::<N>().await, read, "slave input");
        let actual = match outcome {
            b'-' => Blocked,
            b'+' => Written,
            other => panic!("unexpected probe event {other}"),
        };
        assert_eq!(actual, expected, "slave write of {read:?}");
        match actual {
            Blocked => assert_eq!(self.sub.try_recv(), Err(TryRecvError::Empty)),
            Written => {
                let start = self.bytes.len();
                while self.bytes.len() < start + N {
                    self.receive().await;
                }
                assert_eq!(&self.bytes[start..], read);
            }
        }
        assert_eq!(self.session.replay().data, self.bytes);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Finish {
    Natural,
    Timeout,
    Panic,
}

struct PanicAfterStop;

async fn exercise(
    session: Session,
    events: Events,
    modes: &[Mode],
    finish: Finish,
) -> Result<SessionExit, Elapsed> {
    let mut tty = Terminal::attach(session, events).await;
    let start = tty.bytes.len();
    for &mode in modes {
        let [ready, disabled] = tty.events.read().await;
        assert_eq!(ready, b'R', "termios not ready for {mode:?}");
        if !matches!(mode, Disabled | StopDisabled) {
            let stop = if mode == Custom { CUSTOM_STOP } else { STOP };
            tty.sample(&[b'.', stop, stop], b".", Blocked).await;
            // The child cannot finish without 'x'. Inject failures only after
            // the independent WouldBlock report, with the child still alive.
            match finish {
                Finish::Natural => {}
                Finish::Timeout => return timeout(Duration::ZERO, tty.session.wait()).await,
                Finish::Panic => std::panic::panic_any(PanicAfterStop),
            }
        }

        match mode {
            Any | Standard => {
                // No other byte, in particular no VSTART, may help 'x' restart.
                let outcome = if mode == Any { Written } else { Blocked };
                tty.sample(b"x", b"x", outcome).await;
                // The custom pair must be plain data again after switching back.
                let tail = [CUSTOM_STOP, CUSTOM_START, b'y'];
                tty.sample(
                    &[START, START, CUSTOM_STOP, CUSTOM_START, b'y'],
                    &tail,
                    Written,
                )
                .await;
            }
            Custom => {
                let old = [STOP, START, b'x'];
                tty.sample(&old, &old, Blocked).await;
                tty.sample(
                    &[CUSTOM_START, CUSTOM_START, STOP, b'y'],
                    &[STOP, b'y'],
                    Written,
                )
                .await;
            }
            Disabled | StopDisabled => {
                // Check the old VSTOP before sending any possible VSTART.
                let first = [disabled, disabled, STOP, b'x'];
                tty.sample(&first, &first, Written).await;
                let second = [START, START, disabled, CUSTOM_STOP, CUSTOM_START, b'y'];
                if mode == StopDisabled {
                    tty.sample(
                        &second,
                        &[disabled, CUSTOM_STOP, CUSTOM_START, b'y'],
                        Written,
                    )
                    .await;
                } else {
                    tty.sample(&second, &second, Written).await;
                }
            }
            StartDisabled => {
                let held = [START, disabled, disabled, b'x'];
                tty.sample(&held, &held, Blocked).await;
                // Installing a new VSTART must not itself restart the slave.
                tty.expect_probe(&held, Blocked).await;
                tty.sample(
                    &[CUSTOM_START, CUSTOM_START, START, disabled, b'y'],
                    &[START, disabled, b'y'],
                    Written,
                )
                .await;
            }
        }
    }

    let exit = tty.session.wait().await;
    assert!(exit.success(), "{exit:?}");
    assert_eq!(tty.sub.recv().await, Err(RecvError::Closed));
    assert_eq!(tty.session.replay().data, tty.bytes);
    let tail = tty.session.replay_from(start as u64).unwrap();
    assert_eq!(tail.start_offset, start as u64);
    assert_eq!(tail.end_offset, tty.bytes.len() as u64);
    assert_eq!(tail.data, tty.bytes[start..]);
    Ok(exit)
}

async fn run(name: &str, modes: &'static [Mode], finish: Finish) {
    let (home, options, events) = fixture::prepare(name, modes);
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timed out")
        .unwrap();
    // Keep the session and home outside the interaction task. Defer assertions
    // on /proc and task failures until close has reaped the process tree.
    let child = session.pid();
    let status = fs::read_to_string(format!("/proc/{child}/status"));
    let interaction = exercise(session.clone(), events, modes, finish);
    let result = tokio::spawn(async move {
        timeout(LIMIT, interaction)
            .await
            .expect("PTY interaction timed out")
    })
    .await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    let supervisor: u32 = status
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    for pid in [child, supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
    assert_eq!(session.exit_status().as_ref(), Some(&exit));
    home.close().expect("remove private FIFO and home");
    if finish != Finish::Natural {
        assert_eq!(exit.error, None);
        assert_eq!(exit.signal, Some(libc::SIGTERM));
    }
    match finish {
        Finish::Natural => assert_eq!(result.expect("PTY interaction failed").unwrap(), exit),
        Finish::Timeout => {
            result
                .expect("PTY interaction failed")
                .expect_err("stopped fixture exited before cleanup");
        }
        Finish::Panic => {
            let failure = result.expect_err("driver did not panic");
            assert!(failure.into_panic().is::<PanicAfterStop>());
        }
    }
}

macro_rules! case {
    ($name:ident, $modes:expr, $finish:ident) => {
        #[tokio::test]
        async fn $name() {
            run(stringify!($name), $modes, Finish::$finish).await;
        }
    };
}

case!(ixany_restarts_on_x_and_preserves_it, &[Any], Natural);
case!(
    without_ixany_x_is_read_but_does_not_restart,
    &[Standard],
    Natural
);
case!(
    only_the_current_control_pair_is_consumed,
    &[Standard, Custom, Standard],
    Natural
);
case!(
    disabled_control_slots_preserve_every_byte,
    &[Disabled],
    Natural
);
case!(disabled_vstop_keeps_vstart_active, &[StopDisabled], Natural);
case!(
    disabled_vstart_can_be_remapped_while_stopped,
    &[StartDisabled],
    Natural
);
case!(
    timeout_while_stopped_reaps_child_and_supervisor,
    &[Any],
    Timeout
);
case!(
    panic_while_stopped_reaps_child_and_supervisor,
    &[Custom],
    Panic
);
