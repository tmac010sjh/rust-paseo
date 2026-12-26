//! Check individual blocking reads on a noncanonical Linux PTY slave.
#![cfg(target_os = "linux")]

use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::{fd::AsFd, unix::net::UnixDatagram as Control},
    path::Path,
    time::{Duration, Instant},
};

use paseo_pty::{Session, SessionOptions};
use tempfile::TempDir;
use tokio::{net::UnixDatagram, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);
const CHILD: &str = "PASEO_READ_THRESHOLDS_CHILD";
const EVENTS: &str = "events";
const MARKER: &[u8] = b"\0thresholds\n";
const MIN: u8 = 4;
const TIME: u8 = 6; // tenths of a second
const INTERVAL: Duration = Duration::from_millis(TIME as u64 * 100);
const PAUSE: Duration = Duration::from_millis(100);

fn attributes() -> libc::termios {
    // SAFETY: termios contains integer storage and stdin is the open slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(0, &mut attrs) }, 0);
    attrs
}

fn configure(min: u8, time: u8) {
    let mut attrs = attributes();
    attrs.c_lflag = 0; // Including ICANON, ECHO and ECHONL.
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_cc[libc::VMIN] = min;
    attrs.c_cc[libc::VTIME] = time;
    // SAFETY: attrs was obtained from this same slave descriptor.
    assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) }, 0);
    let actual = attributes();
    assert_eq!(actual.c_lflag, 0);
    assert_eq!(actual.c_iflag, 0);
    assert_eq!(actual.c_oflag, 0);
    assert_eq!(actual.c_cc[libc::VMIN], min);
    assert_eq!(actual.c_cc[libc::VTIME], time);
}

fn slave() -> ! {
    let events = Control::unbound().unwrap();
    events.connect(EVENTS).unwrap();
    // Bypass stdin buffering. Each report corresponds to one kernel read,
    // with 64 bytes of room regardless of VMIN or the expected result.
    let mut input = File::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
    let mut report = [0; 65];
    for (min, time, reads) in [(0, 0, 2), (MIN, 0, 1), (0, TIME, 2), (MIN, TIME, 2)] {
        configure(min, time);
        if (min, time) == (0, 0) {
            io::stdout().write_all(MARKER).unwrap();
        }
        for index in 0..reads {
            // Only publish readiness after the kernel has confirmed both settings.
            events.send(&[b'R', min, time]).unwrap();
            if (min, time, index) == (0, 0, 1) {
                // Queue input before the second immediate read without consuming it.
                let mut fd = libc::pollfd {
                    fd: 0,
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: fd is a single initialized pollfd for the live slave.
                assert_eq!(unsafe { libc::poll(&mut fd, 1, -1) }, 1);
                assert_ne!(fd.revents & libc::POLLIN, 0);
            }
            let start = Instant::now();
            let n = input.read(&mut report[1..]).unwrap();
            let elapsed = start.elapsed();
            if (min, time) == (0, 0) {
                assert!(elapsed < INTERVAL, "immediate read took {elapsed:?}");
            } else if (min, time, index) == (0, TIME, 0) {
                assert!(elapsed >= INTERVAL - PAUSE, "early timeout: {elapsed:?}");
            }
            report[0] = n as u8;
            events.send(&report[..=n]).unwrap();
        }
    }
    std::process::exit(0); // No libtest footer after the marker.
}

async fn event(events: &UnixDatagram, expected: &[u8]) {
    let mut buf = [0; 65];
    let n = timeout(Duration::from_secs(3), events.recv(&mut buf))
        .await
        .unwrap_or_else(|_| panic!("missing event {expected:?}"))
        .unwrap();
    assert_eq!(&buf[..n], expected);
}

async fn pending(events: &UnixDatagram, duration: Duration) {
    let mut buf = [0; 65];
    if let Ok(result) = timeout(duration, events.recv(&mut buf)).await {
        panic!("read returned too early: {:?}", &buf[..result.unwrap()]);
    }
}

async fn exercise(session: Session, events: UnixDatagram) {
    let status = fs::read_to_string(format!("/proc/{}/status", session.pid())).unwrap();
    let supervisor: u32 = status
        .lines()
        .find_map(|s| s.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    event(&events, &[b'R', 0, 0]).await;
    event(&events, &[0]).await;
    event(&events, &[b'R', 0, 0]).await;
    session.write(b"a").await.unwrap();
    event(&events, &[1, b'a']).await;

    event(&events, &[b'R', MIN, 0]).await;
    session.write(b"b\0").await.unwrap();
    pending(&events, PAUSE).await;
    session.write(b"\r").await.unwrap();
    pending(&events, PAUSE).await;
    session.write(&[0xff]).await.unwrap();
    event(&events, &[4, b'b', 0, b'\r', 0xff]).await;

    // With VMIN zero the timer starts on entry. A zero return is not EOF.
    event(&events, &[b'R', 0, TIME]).await;
    event(&events, &[0]).await;
    event(&events, &[b'R', 0, TIME]).await;
    pending(&events, PAUSE).await;
    session.write(b"c").await.unwrap();
    timeout(INTERVAL / 2, event(&events, &[1, b'c']))
        .await
        .expect("first byte should complete read");

    // With both positive there is no deadline before the first byte. The
    // second batch must restart the timer, taking us past the first deadline.
    event(&events, &[b'R', MIN, TIME]).await;
    pending(&events, INTERVAL + PAUSE).await;
    session.write(b"de").await.unwrap();
    pending(&events, INTERVAL / 2).await;
    session.write(b"f").await.unwrap();
    pending(&events, INTERVAL - PAUSE).await;
    event(&events, &[3, b'd', b'e', b'f']).await;

    event(&events, &[b'R', MIN, TIME]).await;
    session.write(b"gh").await.unwrap();
    pending(&events, PAUSE).await;
    session.write(b"ij").await.unwrap();
    timeout(INTERVAL / 2, event(&events, &[4, b'g', b'h', b'i', b'j']))
        .await
        .expect("VMIN reached but read still waiting");

    let exit = session.wait().await;
    assert!(exit.success(), "{exit:?}");
    assert!(session.replay().data.ends_with(MARKER), "unexpected echo");
    for pid in [session.pid(), supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
}

#[tokio::test]
async fn noncanonical_read_thresholds() {
    if std::env::var_os(CHILD).is_some() {
        slave();
    }
    let home = TempDir::new().unwrap();
    let events = UnixDatagram::bind(home.path().join(EVENTS)).unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = [
        "--exact",
        "noncanonical_read_thresholds",
        "--nocapture",
        "--test-threads=1",
    ]
    .map(Into::into)
    .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), "1".into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup")
        .unwrap();

    // Keep the session alive for bounded cleanup even on panic or timeout.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone(), events))).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    if !matches!(result, Ok(Ok(()))) {
        eprintln!(
            "PTY transcript: {:?}",
            String::from_utf8_lossy(&session.replay().data)
        );
    }
    result
        .expect("threshold interaction failed")
        .expect("threshold interaction timed out");
    assert!(exit.success(), "{exit:?}");
}
