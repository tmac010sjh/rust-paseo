//! Linux N_TTY soft output flow control, exercised through real session masters.
#![cfg(target_os = "linux")]

#[path = "flow_control/fixture.rs"]
mod fixture;

use std::{fs, io, path::Path, time::Duration};

use fixture::{START, STOP};
use paseo_pty::{Session, Subscription};
use tempfile::TempDir;
use tokio::{
    net::unix::pipe,
    sync::broadcast::error::{RecvError, TryRecvError},
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(15);

struct Terminal {
    session: Session,
    events: pipe::Receiver,
    sub: Subscription,
    bytes: Vec<u8>,
    supervisor: u32,
}

impl Terminal {
    fn attach(session: Session, events: pipe::Receiver) -> Self {
        let status = fs::read_to_string(format!("/proc/{}/status", session.pid())).unwrap();
        let supervisor = status
            .lines()
            .find_map(|l| l.strip_prefix("PPid:"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let mut sub = session.attach();
        assert_eq!(sub.replay.start_offset, 0);
        let bytes = std::mem::take(&mut sub.replay.data);
        Self {
            session,
            events,
            sub,
            bytes,
            supervisor,
        }
    }

    async fn ready(&mut self) {
        self.event(b'R').await;
        // Drain the libtest banner and the marker before measuring any output.
        while !self.bytes.ends_with(fixture::READY) {
            self.receive().await;
        }
    }

    async fn event(&self, expected: u8) {
        let mut byte = [0];
        loop {
            self.events.readable().await.unwrap();
            match self.events.try_read(&mut byte) {
                Ok(1) => return assert_eq!(byte[0], expected, "unexpected FIFO event"),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                result => panic!("expected FIFO event {}, got {result:?}", expected as char),
            }
        }
    }

    async fn receive(&mut self) {
        let chunk = self.sub.recv().await.expect("missing PTY output");
        assert_eq!(chunk.offset, self.bytes.len() as u64);
        self.bytes.extend_from_slice(&chunk.data);
    }

    async fn expect(&mut self, expected: &[u8]) {
        let start = self.bytes.len();
        while self.bytes.len() < start + expected.len() {
            self.receive().await;
        }
        assert_eq!(self.bytes.len() - start, expected.len());
        for (i, (&actual, &wanted)) in self.bytes[start..].iter().zip(expected).enumerate() {
            assert_eq!(actual, wanted, "wrong PTY byte at offset {}", start + i);
        }
    }

    fn unchanged(&mut self) {
        assert_eq!(self.sub.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(self.session.replay().data, self.bytes);
    }

    async fn blocked(&mut self, input: &[u8]) {
        self.session.write(input).await.unwrap();
        self.event(b'-').await; // Actual WouldBlock, not merely a quiet subscriber.
        self.unchanged();
    }

    async fn finish(mut self, stopped: bool) {
        if stopped {
            let exit = self.session.close().await;
            assert_eq!(exit.error, None);
            assert_eq!(exit.signal, Some(libc::SIGTERM));
            assert_eq!(self.session.wait().await, exit);
        } else {
            self.session.write(b"!").await.unwrap();
            let exit = self.session.wait().await;
            assert!(exit.success(), "{exit:?}");
        }
        assert_eq!(self.sub.recv().await, Err(RecvError::Closed));
        assert_eq!(self.session.replay().data, self.bytes);
        for pid in [self.session.pid(), self.supervisor] {
            assert!(
                !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
                "unreaped PID {pid}"
            );
        }
    }
}

// Give all participants one interaction deadline. Keep handles and temporary
// homes outside the task for bounded cleanup even after a panic or timeout.
async fn run<const N: usize, F>(
    modes: [bool; N],
    exercise: impl FnOnce([Terminal; N]) -> F + Send + 'static,
) where
    F: Future<Output = ()> + Send + 'static,
{
    let homes = modes.map(|_| TempDir::new().unwrap());
    let mut sessions = Vec::with_capacity(N);
    let mut terminals = Vec::with_capacity(N);
    for (home, ixon) in homes.iter().zip(modes) {
        let (options, events) = fixture::prepare(home.path(), ixon);
        let session = timeout(LIMIT, Session::spawn(options))
            .await
            .expect("PTY startup")
            .unwrap();
        terminals.push(Terminal::attach(session.clone(), events));
        sessions.push(session);
    }
    let result = tokio::spawn(timeout(LIMIT, async move {
        for tty in &mut terminals {
            tty.ready().await;
        }
        exercise(terminals.try_into().ok().unwrap()).await;
    }))
    .await;
    for session in sessions {
        timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    }
    result
        .expect("flow control interaction failed")
        .expect("flow control timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopped_a_does_not_stall_b_and_only_its_own_start_resumes_it() {
    run([true, true], async |[mut a, mut b]| {
        a.blocked(&[STOP, b'?']).await;
        b.session.write(&[START, b'B', b'1']).await.unwrap();
        b.expect(b"B1").await;

        // B's START didn't restart A: even the payload itself would block.
        // Keep A retrying on blocking stdout throughout B's next round trip.
        a.blocked(b"A").await;
        b.session.write(b"B2\r\n").await.unwrap();
        b.expect(b"B2\r\n").await;
        a.unchanged();

        a.session.write(&[START]).await.unwrap();
        a.expect(&fixture::payload()).await;
        a.finish(false).await;
        b.finish(false).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_ixon_delivers_both_controls_as_input_without_stopping() {
    run([false], async |[mut tty]| {
        tty.session.write(&[STOP, b'A']).await.unwrap();
        tty.event(b'+').await;
        let mut expected = vec![STOP];
        expected.extend(fixture::payload());
        tty.expect(&expected).await;
        tty.session.write(&[START]).await.unwrap();
        tty.expect(&[START]).await;
        tty.finish(false).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_a_stopped_writer_reaps_it_without_start() {
    run([true], async |[mut tty]| {
        tty.blocked(&[STOP, b'A']).await;
        tty.finish(true).await;
    })
    .await;
}
