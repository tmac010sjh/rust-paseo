//! Linux N_TTY canonical read boundaries on an independent PTY and a Session.
#![cfg(target_os = "linux")]

#[path = "canonical_delimiters/fixture.rs"]
mod fixture;

use std::{io, os::unix::fs::PermissionsExt, path::Path, time::Duration};

use fixture::{Backend, Fixture, Probe};
use tokio::{sync::oneshot, time::timeout};

#[derive(Clone, Copy, Debug)]
struct Mode {
    veol: Option<u8>,
    veol2: Option<u8>,
    iexten: bool,
}

const BOTH: Mode = Mode {
    veol: Some(b';'),
    veol2: Some(b':'),
    iexten: true,
};

struct Stage<'a> {
    mode: Mode,
    writes: &'a [&'a [u8]],
    reads: &'a [&'a [u8]],
}

async fn observe(mut probe: Probe, script: &[Stage<'_>]) -> io::Result<Vec<Vec<u8>>> {
    let mut transcript = Vec::new();
    for (step, stage) in script.iter().enumerate() {
        probe.configure(step as u8, stage.mode).await?;
        for (index, &expected) in stage.reads.iter().enumerate() {
            let id = [step as u8, index as u8];
            probe.enter(id).await?;
            // Submit the whole batch once. Further reads must obtain the
            // remaining queued lines without another write or a smaller buffer.
            if index == 0 {
                for part in stage.writes {
                    probe.write(part).await?;
                }
            }
            let bytes = probe.returned(id).await?;
            if bytes != expected {
                return Err(io::Error::other(format!(
                    "stage {step} {:?}, read {index}: expected {expected:?}, got {bytes:?}",
                    stage.mode
                )));
            }
            transcript.push(bytes);
        }
    }
    Ok(transcript)
}

async fn compare(name: &str, script: &'static [Stage<'static>]) {
    compare_readers(name, move |p| observe(p, script)).await;
}

async fn compare_readers<F>(name: &str, exercise: impl Fn(Probe) -> F + Copy + Send + 'static)
where
    F: Future<Output = io::Result<Vec<Vec<u8>>>> + Send + 'static,
{
    fixture::run_child_if_requested(name);
    let capture = async |backend| {
        let fixture = Fixture::spawn(name, backend).await.unwrap();
        let result = fixture.run(exercise).await;
        result.unwrap_or_else(|e| panic!("{backend:?}: {e}"))
    };
    let native = capture(Backend::Native).await;
    let session = capture(Backend::Session).await;
    assert_eq!(session, native);
}

#[tokio::test]
async fn iexten_gates_only_veol2_and_keeps_lf() {
    const INPUT: &[&[u8]] = &[b"one;two:three\n;:\n"];
    compare(
        "iexten_gates_only_veol2_and_keeps_lf",
        &[
            Stage {
                mode: Mode {
                    iexten: false,
                    ..BOTH
                },
                writes: INPUT,
                reads: &[b"one;", b"two:three\n", b";", b":\n"],
            },
            Stage {
                mode: BOTH,
                writes: INPUT,
                reads: &[b"one;", b"two:", b"three\n", b";", b":", b"\n"],
            },
        ],
    )
    .await;
}

#[tokio::test]
async fn disabled_delimiters_are_data_until_the_next_active_boundary() {
    const INPUT: &[&[u8]] = &[b"a;", b"b:", b"c\n"];
    compare(
        "disabled_delimiters_are_data_until_the_next_active_boundary",
        &[
            Stage {
                mode: BOTH,
                writes: INPUT,
                reads: &[b"a;", b"b:", b"c\n"],
            },
            Stage {
                mode: Mode { veol: None, ..BOTH },
                writes: INPUT,
                reads: &[b"a;b:", b"c\n"],
            },
            Stage {
                mode: Mode {
                    veol: None,
                    iexten: false,
                    ..BOTH
                },
                writes: INPUT,
                reads: &[b"a;b:c\n"],
            },
            Stage {
                mode: Mode {
                    veol2: None,
                    iexten: false,
                    ..BOTH
                },
                writes: INPUT,
                reads: &[b"a;", b"b:c\n"],
            },
            Stage {
                mode: Mode {
                    veol2: None,
                    ..BOTH
                },
                writes: INPUT,
                reads: &[b"a;", b"b:c\n"],
            },
            Stage {
                mode: Mode {
                    veol: None,
                    veol2: None,
                    ..BOTH
                },
                writes: INPUT,
                reads: &[b"a;b:c\n"],
            },
        ],
    )
    .await;
}

#[tokio::test]
async fn disabled_value_is_ordinary_input_with_or_without_iexten() {
    compare_readers(
        "disabled_value_is_ordinary_input_with_or_without_iexten",
        |p| async move {
            let line = [b'a', b';', p.disabled, b':', b'b', b'\n'];
            let mode = Mode {
                veol: None,
                veol2: None,
                iexten: false,
            };
            observe(
                p,
                &[
                    Stage {
                        mode,
                        writes: &[&line],
                        reads: &[&line],
                    },
                    Stage {
                        mode: Mode {
                            iexten: true,
                            ..mode
                        },
                        writes: &[&line],
                        reads: &[&line],
                    },
                ],
            )
            .await
        },
    )
    .await;
}

#[tokio::test]
async fn reassigned_delimiters_replace_the_old_pair_on_the_same_slave() {
    compare(
        "reassigned_delimiters_replace_the_old_pair_on_the_same_slave",
        &[
            Stage {
                mode: BOTH,
                writes: &[b"first", b";", b"second", b":"],
                reads: &[b"first;", b"second:"],
            },
            Stage {
                mode: Mode {
                    veol: Some(b'|'),
                    veol2: Some(b'!'),
                    ..BOTH
                },
                writes: &[b"a;b:c", b"|", b"d:e;f", b"!"],
                reads: &[b"a;b:c|", b"d:e;f!"],
            },
            Stage {
                mode: BOTH,
                writes: &[b"x|y!z", b":", b"\xff", b";"],
                reads: &[b"x|y!z:", b"\xff;"],
            },
        ],
    )
    .await;
}

#[tokio::test]
async fn reconfiguration_rejects_vdisable_as_an_active_delimiter() {
    const REJECTION: &str = "active delimiter equals _PC_VDISABLE";
    let name = "reconfiguration_rejects_vdisable_as_an_active_delimiter";
    fixture::run_child_if_requested(name);
    for backend in [Backend::Native, Backend::Session] {
        for field in ["VEOL", "VEOL2"] {
            let fixture = Fixture::spawn(name, backend).await.unwrap();
            let pid = fixture.pid();
            let home = fixture.home().to_owned();
            let error = fixture
                .run(async move |mut p| {
                    // A failure here must not satisfy the rejection assertion below.
                    p.configure(0, BOTH).await.expect("initial configuration");
                    let mut mode = BOTH;
                    let slot = if field == "VEOL" {
                        &mut mode.veol
                    } else {
                        &mut mode.veol2
                    };
                    let original = slot.replace(p.disabled).unwrap();
                    let rejected = p.configure(1, mode).await;
                    // Preserve unexpected control errors before attempting another read.
                    if !matches!(&rejected, Err(e) if e.to_string() == REJECTION) {
                        return rejected;
                    }

                    // Do not reapply BOTH. If the rejected change reached the
                    // slave, LF would complete a two-byte read instead.
                    p.enter([0, 0]).await?;
                    p.write(&[original, b'\n']).await?;
                    assert_eq!(p.returned([0, 0]).await?, [original], "{backend:?} {field}");
                    rejected
                })
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), REJECTION, "{backend:?} {field}");
            assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
            assert!(!home.try_exists().unwrap());
        }
    }
}

#[tokio::test]
async fn failed_interaction_preserves_first_error_and_reaps_both_readers() {
    let name = "failed_interaction_preserves_first_error_and_reaps_both_readers";
    fixture::run_child_if_requested(name);
    for backend in [Backend::Native, Backend::Session] {
        let probe = Fixture::spawn(name, backend).await.unwrap();
        let pid = probe.pid();
        let result: io::Result<()> = probe
            .run(async |mut p| {
                p.configure(0, BOTH).await?;
                p.enter([0, 0]).await?;
                p.write(b"unfinished").await?;
                Err(io::Error::other("interrupted before delimiter"))
            })
            .await;
        assert_eq!(
            result.unwrap_err().to_string(),
            "interrupted before delimiter"
        );
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "{backend:?} left pid {pid}"
        );
    }
}

#[tokio::test]
async fn panicking_driver_is_reported_after_reaping() {
    let name = "panicking_driver_is_reported_after_reaping";
    fixture::run_child_if_requested(name);
    for backend in [Backend::Native, Backend::Session] {
        let fixture = Fixture::spawn(name, backend).await.unwrap();
        let pid = fixture.pid();
        let result: io::Result<()> = fixture
            .run(async |p| {
                p.configure(0, BOTH).await?;
                p.enter([0, 0]).await?;
                panic!("interrupted in read")
            })
            .await;
        let error = result
            .unwrap_err()
            .into_inner()
            .unwrap()
            .downcast::<tokio::task::JoinError>()
            .unwrap();
        assert_eq!(
            error.into_panic().downcast_ref::<&str>(),
            Some(&"interrupted in read")
        );
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "{backend:?} left pid {pid}"
        );
    }
}

#[tokio::test]
async fn cancelling_run_releases_driver_and_reader() {
    let name = "cancelling_run_releases_driver_and_reader";
    fixture::run_child_if_requested(name);
    for backend in [Backend::Native, Backend::Session] {
        let fixture = Fixture::spawn(name, backend).await.unwrap();
        let home = fixture.home().to_owned();
        let pid = fixture.pid();
        // Keep a passive observer alive so last-handle drop cannot hide a
        // missing shutdown request from the cancelled owner.
        let session = fixture.session();
        assert_eq!(home.metadata().unwrap().permissions().mode() & 0o777, 0o700);
        let (entered, ready) = oneshot::channel();
        let (guard, released) = oneshot::channel::<()>();
        let run = tokio::spawn(fixture.run(async move |p| {
            p.configure(0, BOTH).await?;
            p.enter([0, 0]).await?;
            entered.send(()).unwrap();
            // Wait for the real slave read without writing its delimiter.
            let _guard = guard;
            p.returned([0, 0]).await.map(|_| ())
        }));
        ready.await.unwrap();
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
        // A detached task would retain its writer until the 15 s interaction
        // timeout. The sender dropping is the cancellation acknowledgement.
        timeout(Duration::from_secs(3), async {
            released.await.unwrap_err();
            if let Some(session) = session {
                let exit = session.wait().await;
                assert_eq!(exit.error, None);
                assert_eq!(exit.signal, Some(libc::SIGTERM));
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{backend:?} left a driver or reader running"));
        assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        assert!(!home.try_exists().unwrap());
    }
}
