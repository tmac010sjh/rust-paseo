use std::{
    env,
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use paseo_storage::{DaemonKeyPair, HomeStorage};

pub const SERVER_ID: &str = "server-id";
pub const KEYPAIR: &str = "keypair";
pub const HOLD_GENERATOR: &str = "hold-generator";
const ROLE: &str = "PASEO_TEST_IDENTITY_ROLE";
const SLOT: &str = "PASEO_TEST_IDENTITY_SLOT";

pub fn pair(slot: u8) -> DaemonKeyPair {
    DaemonKeyPair {
        v: 2,
        public_key_b64: STANDARD.encode([slot; 32]),
        secret_key_b64: STANDARD.encode([!slot; 32]),
        extra: Default::default(),
    }
}

fn signal(event: &str) {
    // Start on a new line even if libtest just printed the test name.
    println!("\nidentity:{event}");
    io::stdout().flush().unwrap();
}

fn checkpoint(event: &str) {
    signal(event);
    io::stdin().read_exact(&mut [0]).unwrap();
}

#[tokio::test]
#[ignore = "subprocess entry point for the identity races"]
async fn identity_child() {
    let Ok(role) = env::var(ROLE) else { return };
    let slot: u8 = env::var(SLOT).unwrap().parse().unwrap();
    assert_eq!(
        env::current_dir().unwrap(),
        Path::new(&env::var_os("HOME").unwrap())
            .canonicalize()
            .unwrap()
    );
    let home = HomeStorage::new(".");
    checkpoint("ready");
    if role == SERVER_ID {
        let id = home.get_or_create_server_id().await.unwrap();
        checkpoint("returned");
        assert!(HomeStorage::new(".").read_server_id().await.unwrap() == Some(id));
    } else {
        let result = home
            .get_or_create_daemon_keypair(move || {
                if role == HOLD_GENERATOR {
                    checkpoint("generating");
                    panic!("interrupted generator must never resume");
                }
                signal("generating");
                Ok(pair(slot))
            })
            .await
            .unwrap();
        checkpoint("returned");
        assert!(HomeStorage::new(".").read_daemon_keypair().await.unwrap() == Some(result));
    }
}

pub struct Worker {
    child: Child,
    events: Receiver<String>,
}

impl Worker {
    pub fn ready(home: &Path, role: &str, slot: u8) -> Self {
        let mut child = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "fixture::identity_child",
                "--ignored",
                "--nocapture",
            ])
            .env_clear()
            .current_dir(home)
            .env("HOME", home)
            .env(ROLE, role)
            .env(SLOT, slot.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (send, events) = mpsc::channel();
        let worker = Self { child, events };
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if let Some(event) = line.unwrap().strip_prefix("identity:") {
                    if send.send(event.to_owned()).is_err() {
                        return;
                    }
                }
            }
            let _ = send.send("exited".into());
        });
        worker.expect("ready");
        worker
    }

    fn event(&self) -> String {
        self.events
            .recv_timeout(Duration::from_secs(10))
            .expect("identity worker stalled or exited")
    }

    pub fn expect(&self, event: &str) {
        assert_eq!(self.event(), event);
    }

    pub fn release(&mut self) {
        self.child.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
    }

    pub fn kill_and_reap(mut self) {
        self.child.kill().unwrap();
        let status = self.child.wait().unwrap();
        assert!(!status.success());
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(libc::SIGKILL));
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Also clean up every paused child on timeout or assertion failure.
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub fn race_processes(home: &Path, role: &str, count: u8) {
    let mut workers: Vec<_> = (1..=count)
        .map(|slot| Worker::ready(home, role, slot))
        .collect();
    for worker in &mut workers {
        worker.release();
    }
    let mut generated = 0;
    for worker in &workers {
        match worker.event().as_str() {
            "generating" => {
                generated += 1;
                worker.expect("returned");
            }
            "returned" => {}
            _ => panic!("worker exited before returning an identity"),
        }
    }
    // Compare inside each child only once all possible writes have finished.
    // No identity fields are sent through the pipes or included in assertions.
    for worker in &mut workers {
        worker.release();
    }
    for mut worker in workers {
        worker.expect("exited");
        assert!(
            worker.child.wait().unwrap().success(),
            "worker failed disk comparison"
        );
    }
    assert_eq!(generated, usize::from(role == KEYPAIR));
}
