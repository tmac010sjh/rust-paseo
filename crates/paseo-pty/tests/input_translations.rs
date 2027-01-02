//! Linux N_TTY input translations observed through the public Session API.
#![cfg(target_os = "linux")]

#[path = "input_translations/fixture.rs"]
mod fixture;

use fixture::TRAILER;
use libc::{ICRNL, IGNCR, INLCR, ISTRIP};
use paseo_pty::Subscription;
use tokio::sync::{broadcast::error::RecvError, oneshot};

// Input flags, master sample, expected slave bytes (excluding the trailer).
type Stage = (libc::tcflag_t, &'static [u8], &'static [u8]);

async fn receive(sub: &mut Subscription, bytes: &mut Vec<u8>) {
    let chunk = sub.recv().await.expect("missing live PTY output");
    assert_eq!(chunk.offset, bytes.len() as u64);
    bytes.extend_from_slice(&chunk.data);
    assert_eq!(chunk.end_offset(), bytes.len() as u64);
}

async fn check(name: &str, stages: &'static [Stage]) {
    let modes = stages.iter().map(|stage| stage.0);
    let exit = fixture::run(name, modes, async move |session, events| {
        let mut sub = session.attach();
        let mut bytes = std::mem::take(&mut sub.replay.data);
        assert_eq!(sub.replay.start_offset, 0);
        assert_eq!(sub.replay.end_offset, bytes.len() as u64);

        let mut banner = 0;
        let mut expected = Vec::new();
        for (index, &(_, sample, translated)) in stages.iter().enumerate() {
            let stage = u8::try_from(index).unwrap();
            events.ready(stage).await;
            // Split CRLF and UTF-8 sequences across master writes. The final
            // printable data byte must remain distinct even after ISTRIP.
            assert!(!sample.iter().any(|b| b & 0x7f == TRAILER));
            for byte in sample.chunks(1) {
                session.write(byte).await.unwrap();
            }
            session.write(&[TRAILER]).await.unwrap();
            let start = expected.len();
            expected.extend_from_slice(translated);
            expected.push(TRAILER);
            events.done(stage, &expected[start..]).await;

            // The FIFO report can overtake the PTY read task. Drain this
            // stage before the next write, even while the child is live.
            if index == 0 {
                // Only the variable libtest banner precedes the first NUL.
                assert_eq!(translated.first(), Some(&0));
                while !bytes.contains(&0) {
                    receive(&mut sub, &mut bytes).await;
                }
                banner = bytes.iter().position(|&b| b == 0).unwrap();
            }
            while bytes.len() < banner + expected.len() {
                receive(&mut sub, &mut bytes).await;
            }
            assert_eq!(
                &bytes[banner + start..],
                &expected[start..],
                "stage {stage}"
            );
        }

        let waited = session.wait().await;
        assert!(waited.success(), "{waited:?}");
        assert_eq!(sub.recv().await, Err(RecvError::Closed));
        assert_eq!(session.replay().data, bytes);
        let replay = session.replay_from(banner as u64).unwrap();
        assert_eq!(replay.start_offset, banner as u64);
        assert_eq!(replay.end_offset, bytes.len() as u64);
        assert_eq!(replay.data, expected);
    })
    .await
    .expect("PTY interaction failed");
    assert!(exit.success(), "{exit:?}");
}

#[tokio::test]
async fn cr_lf_mappings_and_igncr_precedence() {
    const MIXED: &[u8] = b"\0a\rb\nc\r\n\r\rd";
    check(
        "cr_lf_mappings_and_igncr_precedence",
        &[
            (0, MIXED, MIXED),
            (ICRNL, MIXED, b"\0a\nb\nc\n\n\n\nd"),
            (INLCR, MIXED, b"\0a\rb\rc\r\r\r\rd"),
            (ICRNL | INLCR, MIXED, b"\0a\nb\rc\n\r\n\nd"),
            (IGNCR, MIXED, b"\0ab\nc\nd"),
            (IGNCR | ICRNL, MIXED, b"\0ab\nc\nd"),
            (IGNCR | INLCR, MIXED, b"\0ab\rc\rd"),
            (IGNCR | ICRNL | INLCR, MIXED, b"\0ab\rc\rd"),
            (IGNCR | ICRNL, b"\r\r\r", b""),
            (0, MIXED, MIXED),
        ],
    )
    .await;
}

#[tokio::test]
async fn istrip_precedes_cr_lf_translation() {
    // UTF-8 é becomes two independent bytes. 0x8d and 0x8a become CR and LF.
    const BINARY: &[u8] = b"\0\x03\x11\x13\x7f\x80\xff\xc3\xa9\x8d\x8a\r\n";
    check(
        "istrip_precedes_cr_lf_translation",
        &[
            (0, BINARY, BINARY),
            (ISTRIP, BINARY, b"\0\x03\x11\x13\x7f\0\x7fC)\r\n\r\n"),
            // With ISTRIP off, only the literal CR and LF may be translated.
            (
                ICRNL | INLCR,
                BINARY,
                b"\0\x03\x11\x13\x7f\x80\xff\xc3\xa9\x8d\x8a\n\r",
            ),
            (
                ISTRIP | ICRNL | INLCR,
                BINARY,
                b"\0\x03\x11\x13\x7f\0\x7fC)\n\r\n\r",
            ),
            (
                ISTRIP | IGNCR | ICRNL | INLCR,
                BINARY,
                b"\0\x03\x11\x13\x7f\0\x7fC)\r\r",
            ),
            (
                IGNCR | ICRNL | INLCR,
                BINARY,
                b"\0\x03\x11\x13\x7f\x80\xff\xc3\xa9\x8d\x8a\r",
            ),
            (0, BINARY, BINARY),
        ],
    )
    .await;
}

#[tokio::test]
async fn close_reaps_reader_without_trailer() {
    let exit = fixture::run(
        "close_reaps_reader_without_trailer",
        [IGNCR],
        async |session, events| {
            events.ready(0).await;
            session.write(b"\r\r").await.unwrap();
            // Leave this stage incomplete and take the same cleanup path as
            // a failed interaction, without waiting for a missing report.
        },
    )
    .await
    .expect("PTY interaction failed");
    assert_eq!(exit.error, None);
    assert_eq!(exit.signal, Some(libc::SIGTERM));
}

#[tokio::test]
async fn panic_is_reported_only_after_reaping() {
    const FAILURE: &str = "injected failure after changing input modes";
    let (tx, mut rx) = oneshot::channel();
    let failure = fixture::run(
        "panic_is_reported_only_after_reaping",
        [IGNCR, ICRNL],
        async move |session, events| {
            events.ready(0).await;
            session.write(b"\r").await.unwrap();
            session.write(&[TRAILER]).await.unwrap();
            events.done(0, &[TRAILER]).await;
            events.ready(1).await;
            // Keep a handle alive outside the failed task. Dropping the last
            // handle cannot be what triggered cleanup in this test.
            assert!(tx.send(session).is_ok());
            std::panic::panic_any(FAILURE);
        },
    )
    .await
    .expect_err("interaction unexpectedly completed");
    assert_eq!(failure.into_panic().downcast_ref::<&str>(), Some(&FAILURE));
    let session = rx.try_recv().unwrap();
    let exit = session.exit_status().expect("error preceded cleanup");
    assert_eq!(exit.error, None);
    assert_eq!(exit.signal, Some(libc::SIGTERM));
}
