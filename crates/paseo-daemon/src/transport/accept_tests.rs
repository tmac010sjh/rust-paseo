use super::accept::{AcceptorBackoff, MAX_RETRY_DELAY, MIN_RETRY_DELAY, RetryClass, retry_class};
use std::io;
use tokio::time::{Duration, Instant};

fn os_error(errno: i32) -> io::Error {
    io::Error::from_raw_os_error(errno)
}

#[test]
fn classifies_connection_errors_as_short_retries() {
    for error in [
        io::Error::from(io::ErrorKind::Interrupted),
        io::Error::from(io::ErrorKind::WouldBlock),
        io::Error::from(io::ErrorKind::ConnectionAborted),
        io::Error::from(io::ErrorKind::TimedOut),
        io::Error::from(io::ErrorKind::PermissionDenied),
        os_error(libc::ECONNRESET),
        os_error(libc::ENETUNREACH),
    ] {
        assert_eq!(retry_class(&error), Some(RetryClass::Connection));
    }
}

#[test]
fn classifies_descriptor_and_buffer_pressure_as_resource_retries() {
    for errno in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
        assert_eq!(retry_class(&os_error(errno)), Some(RetryClass::Resource));
    }
}

#[test]
fn unknown_errors_remain_fatal() {
    assert_eq!(retry_class(&io::Error::other("unexpected")), None);
    assert_eq!(retry_class(&os_error(libc::EBADF)), None);
}

#[tokio::test(start_paused = true)]
async fn resource_pressure_doubles_to_one_second_cap_and_success_resets_it() {
    let mut backoff = AcceptorBackoff::default();
    let mut delays = Vec::new();
    for _ in 0..9 {
        let before = Instant::now();
        assert!(backoff.on_error(&os_error(libc::EMFILE)));
        let retry_at = backoff.retry_at().unwrap();
        delays.push(retry_at.duration_since(before));
        tokio::time::advance(retry_at.duration_since(Instant::now())).await;
    }
    assert_eq!(
        delays,
        [
            Duration::from_millis(10),
            Duration::from_millis(20),
            Duration::from_millis(40),
            Duration::from_millis(80),
            Duration::from_millis(160),
            Duration::from_millis(320),
            Duration::from_millis(640),
            Duration::from_secs(1),
            Duration::from_secs(1),
        ]
    );

    backoff.on_success();
    let before = Instant::now();
    assert!(backoff.on_error(&os_error(libc::EMFILE)));
    assert_eq!(
        backoff.retry_at().unwrap().duration_since(before),
        MIN_RETRY_DELAY
    );
    assert_eq!(MAX_RETRY_DELAY, Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn transient_connection_errors_always_yield_before_retry() {
    let mut backoff = AcceptorBackoff::default();
    for _ in 0..100 {
        let before = Instant::now();
        assert!(backoff.on_error(&io::Error::from(io::ErrorKind::ConnectionAborted)));
        assert_eq!(
            backoff.retry_at().unwrap().duration_since(before),
            MIN_RETRY_DELAY
        );
        tokio::time::advance(MIN_RETRY_DELAY).await;
    }
}
