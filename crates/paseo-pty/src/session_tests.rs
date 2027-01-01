use super::*;
use std::os::unix::net::{UnixListener, UnixStream};

fn state() -> Arc<State> {
    Arc::new(State {
        control: Arc::default(),
        stopping: watch::channel(false).0,
        exit: watch::channel(None).0,
        output: Mutex::new(Output {
            replay: ReplayBuffer::new(64),
            sender: Some(broadcast::channel(2).0),
        }),
    })
}

#[tokio::test]
async fn queued_writer_rechecks_shutdown_before_handing_off_input() {
    let state = state();
    let (input, mut queue) = mpsc::channel(1);
    let permit = input.clone().reserve_owned().await.unwrap();
    let session = Session(Arc::new(Handle {
        state: state.clone(),
        master: Weak::new(),
        input,
        pid: std::process::id(),
        max_input_bytes: 32,
    }));
    let mut pending = std::pin::pin!(session.write(b"after-close"));
    assert!(
        std::future::poll_fn(|cx| std::task::Poll::Ready(pending.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    state.request_close();
    drop(permit);
    assert_eq!(pending.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(matches!(
        queue.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    state.finish(SessionExit::failed("first failure"));
    state.finish(SessionExit::failed("late failure"));
    // A late drain can still advance replay, but must not reopen the stream
    // or replace the first exit published to waiting observers.
    state.publish(b"final bytes");
    assert_eq!(session.replay().data, b"final bytes");
    assert_eq!(session.wait().await.error.as_deref(), Some("first failure"));
    assert_eq!(
        session.attach().recv().await.unwrap_err(),
        broadcast::error::RecvError::Closed
    );
}

#[tokio::test]
async fn real_descriptor_errors_close_the_writer_and_do_not_report_normal_eof() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("pending");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let _peer = UnixStream::connect(&path).unwrap();
        // A listening socket has read readiness but is not a connected stream.
        // SAFETY: each registered nonblocking socket is owned exclusively by
        // its AsyncFd. No raw descriptor can be replaced while registered.
        let fd = Arc::new(unsafe { AsyncFd::register(OwnedFd::from(listener)) }.unwrap());
        let state = state();
        let error = read_output(fd, &state).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EINVAL));
        assert!(*state.stopping.borrow());
        let (stream, peer) = UnixStream::pair().unwrap();
        stream.set_nonblocking(true).unwrap();
        // SAFETY: as above, the stream is moved into the registration.
        let master = unsafe { AsyncFd::register(OwnedFd::from(stream)) }.unwrap();
        peer.shutdown(std::net::Shutdown::Both).unwrap();
        drop(peer);
        assert_eq!(
            write_all(&master, &mut state.stopping.subscribe(), b"cancelled")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        let (tx, mut rx) = watch::channel(false);
        let failure = write_all(&master, &mut rx, b"no reader").await.unwrap_err();
        assert_eq!(failure.raw_os_error(), Some(libc::EPIPE));
        assert!(!*tx.borrow());
        read_output(Arc::new(master), &state).await.unwrap();
    })
    .await
    .expect("kernel did not provide descriptor readiness");
}

#[test]
fn cancellation_after_reaping_publishes_immediately_unless_handed_off() {
    let home = tempfile::tempdir().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.inherit_env = false;
    options.args = vec!["-c".into(), "exit 0".into()];
    let spawned = native::spawn(&options).unwrap();
    let reaped = spawned.supervisor.completion.clone();
    let pid = spawned.supervisor.pid;
    drop(spawned);
    reaped.wait();
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}"))
            .try_exists()
            .unwrap()
    );
    for publication_handed_off in [false, true] {
        let state = state();
        let guard = RunGuard {
            state: state.clone(),
            reaped: reaped.clone(),
            publication_handed_off,
        };
        drop(guard);
        assert!(*state.stopping.borrow());
        if publication_handed_off {
            assert!(state.exit.borrow().is_none());
            state.finish(SessionExit::failed("reaper"));
            assert_eq!(
                state.exit.borrow().as_ref().unwrap().error.as_deref(),
                Some("reaper")
            );
        } else {
            assert_eq!(
                state.exit.borrow().as_ref().unwrap().error.as_deref(),
                Some("terminal task cancelled")
            );
        }
        assert!(state.output.lock().unwrap().sender.is_none());
    }
}

#[tokio::test]
async fn failed_write_acknowledges_only_the_first_input_and_closes_control() {
    use std::io::Read;
    let state = state();
    let (control, mut parent) = UnixStream::pair().unwrap();
    // A concurrent PTY fork can briefly inherit the control socket. Check
    // ownership immediately below, then require real EOF within a deadline.
    parent
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    *state.control.lock().unwrap() = Some(control.into());
    let (stream, peer) = UnixStream::pair().unwrap();
    stream.set_nonblocking(true).unwrap();
    // SAFETY: AsyncFd takes sole ownership of this nonblocking socket.
    let master = Arc::new(unsafe { AsyncFd::register(OwnedFd::from(stream)) }.unwrap());
    let (queue, input) = mpsc::channel(2);
    let send = |data: &[u8]| {
        let (ack, done) = oneshot::channel();
        queue
            .try_send(Input {
                data: data.to_vec(),
                ack,
            })
            .unwrap();
        done
    };
    let first = send(b"pending");
    let second = send(b"not delivered");
    // shutdown affects inherited copies too, making EPIPE deterministic.
    peer.shutdown(std::net::Shutdown::Both).unwrap();
    drop(peer);
    tokio::time::timeout(Duration::from_secs(5), write_input(master, &state, input))
        .await
        .unwrap();
    assert_eq!(
        first.await.unwrap().unwrap_err().raw_os_error(),
        Some(libc::EPIPE)
    );
    assert!(second.await.is_err());
    assert!(queue.is_closed());
    assert!(*state.stopping.borrow());
    assert!(state.control.lock().unwrap().is_none());
    assert_eq!(parent.read(&mut [0; 1]).unwrap(), 0);
    assert!(
        state.exit.borrow().is_none(),
        "only the reaper may publish exit"
    );
}
