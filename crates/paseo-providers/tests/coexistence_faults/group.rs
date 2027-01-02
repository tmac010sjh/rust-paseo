use paseo_providers::startup::StartupCategory;
use rustix::{
    io::Errno,
    process::{
        Pid, Signal, WaitOptions, getpgid, kill_process_group, test_kill_process,
        test_kill_process_group, waitpgid,
    },
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    os::unix::net::UnixDatagram,
    path::Path,
    time::{Duration, Instant},
};
use tokio::sync::Barrier;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Exit,
    ZeroExit,
    Kill,
}

impl Fault {
    pub fn code(self) -> i32 {
        match self {
            Self::Exit => 31,
            Self::ZeroExit => 0,
            Self::Kill => 128 + libc::SIGKILL,
        }
    }

    pub fn category(self) -> StartupCategory {
        match self {
            Self::Exit | Self::ZeroExit => StartupCategory::Exited,
            Self::Kill => StartupCategory::Killed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Group {
    pub leader: Pid,
    child: Pid,
}

impl Group {
    fn parse(line: &str) -> Option<Self> {
        let [leader, child] = serde_json::from_str::<[i32; 2]>(line).ok()?;
        if leader <= 1 || child <= 1 || leader == child {
            return None;
        }
        Some(Self {
            leader: Pid::from_raw(leader)?,
            child: Pid::from_raw(child)?,
        })
    }

    fn live(self) {
        for pid in [self.leader, self.child] {
            assert_eq!(getpgid(Some(pid)), Ok(self.leader), "{self:?}");
            let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
            assert!(
                !stat.rsplit_once(") ").unwrap().1.starts_with('Z'),
                "{pid} is a zombie"
            );
        }
    }

    pub fn reaped(self) {
        // A zombie still responds to signal zero. Check the whole group too.
        for pid in [self.leader, self.child] {
            assert_eq!(
                test_kill_process(pid),
                Err(Errno::SRCH),
                "surviving PID {pid}"
            );
        }
        assert_eq!(
            test_kill_process_group(self.leader),
            Err(Errno::SRCH),
            "{self:?}"
        );
    }
}

pub struct Gate<'a> {
    pub home: &'a Path,
    pub barrier: &'a Barrier,
    pub faults: &'a [Option<Fault>],
}

impl Gate<'_> {
    pub fn configure(&self, env: &mut BTreeMap<String, String>, first_round: usize) {
        // Only the next fault belongs to this process. A replacement may
        // need ordinary EOF even if its predecessor held stdout open.
        let next = self.faults[first_round - 1..].iter().flatten().next();
        let hold = next == Some(&Fault::Kill);
        env.insert("COEX_HOLD_STDOUT".into(), u8::from(hold).to_string());
    }

    pub fn final_round(&self) -> usize {
        self.faults.len() + 1
    }

    pub fn current(&self, round: usize) -> Group {
        let log = fs::read_to_string(self.home.join("groups.jsonl")).unwrap();
        let groups: Vec<_> = log
            .lines()
            .map(|line| Group::parse(line).unwrap())
            .collect();
        let restarts = self.faults[..round - 1].iter().flatten().count();
        assert_eq!(
            groups.len(),
            restarts + 1,
            "unexpected launch in round {round}"
        );
        let (current, previous) = groups.split_last().unwrap();
        for old in previous {
            assert_ne!(old.leader, current.leader);
            old.reaped();
        }
        *current
    }

    // First rendezvous: all four requests are in flight. At the second,
    // failed peers join only after their reports and reaping have been checked.
    pub async fn release(&self, group: Group, round: usize) -> Option<Fault> {
        group.live();
        let fault = self.faults.get(round - 1).copied().flatten();
        if fault == Some(Fault::Kill) {
            let stdout = |pid| fs::read_link(format!("/proc/{pid}/fd/1")).unwrap();
            assert_eq!(stdout(group.leader), stdout(group.child));
        }
        self.barrier.wait().await;
        if round < self.final_round() && fault.is_none() {
            self.barrier.wait().await;
            group.live();
        }
        let action: &[u8] = match fault {
            Some(Fault::Exit) => b"exit",
            Some(Fault::ZeroExit) => b"zero",
            Some(Fault::Kill) => b"kill",
            None => b"continue",
        };
        let socket = UnixDatagram::unbound().unwrap();
        socket.set_nonblocking(true).unwrap();
        let path = self.home.join(format!("gate-{}", group.leader));
        assert_eq!(socket.send_to(action, path).unwrap(), action.len());
        fault
    }

    pub async fn after_failure(&self, group: Group) {
        group.reaped();
        self.barrier.wait().await;
    }
}

impl Drop for Gate<'_> {
    fn drop(&mut self) {
        // Also runs when timeout drops the scenario or a sibling panics.
        // Never let emergency cleanup satisfy the normal reap assertions.
        let Ok(log) = fs::read_to_string(self.home.join("groups.jsonl")) else {
            return;
        };
        for Group { leader, child } in log.lines().filter_map(Group::parse) {
            if test_kill_process_group(leader) == Err(Errno::SRCH) {
                continue;
            }
            // Restrict fallback signals to groups still in this private home.
            if [leader, child].iter().any(|&pid| {
                getpgid(Some(pid)) == Ok(leader)
                    && fs::read_link(format!("/proc/{pid}/cwd")).is_ok_and(|p| p == self.home)
            }) {
                let _ = kill_process_group(leader, Signal::KILL);
            }
            let deadline = Instant::now() + Duration::from_secs(1);
            while Instant::now() < deadline {
                match waitpgid(leader, WaitOptions::NOHANG) {
                    Ok(Some(_)) | Err(Errno::INTR) => continue,
                    Ok(None) => std::thread::yield_now(),
                    Err(_) => break,
                }
            }
        }
    }
}

// Read only the actual user frames, excluding handshakes and approvals.
pub fn prompts(home: &Path, file: &str) -> Vec<String> {
    fs::read_to_string(home.join(file))
        .unwrap()
        .lines()
        .filter_map(|line| {
            let v: Value = serde_json::from_str(line).unwrap();
            let text = if v["method"] == "turn/start" {
                &v["params"]["input"][0]["text"]
            } else if v["type"] == "user" || v["event"] == "user" {
                &v["message"]["content"]
            } else {
                &v // Pi logs the prompt as a JSON string.
            };
            text.as_str().map(str::to_owned)
        })
        .collect()
}
