#!/usr/bin/env python3
"""Black-box acceptance for check.py; no Cargo, live queue, or daemon required.

Git, unittest discovery, lock contention, termination and the diagnostic CLI are
real subprocesses. The Cargo transcript and report envelope are offline protocol
fixtures, not a replacement for running the workspace gate.
"""

from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import unittest


CHECK = Path(__file__).resolve().with_name("check.py")
CANARY = "PRIVATE_CANARY"
INSUFFICIENT = "insufficient_evidence"
WORKSPACE = "--locked --workspace --config scripts/integration-cargo.toml"
COMMANDS = [
    "cargo fmt --all -- --check",
    f"cargo test {WORKSPACE} --no-run",
    f"{sys.executable} -B -m unittest discover -s scripts/tests -v",
    f"cargo test {WORKSPACE}",
    f"cargo clippy {WORKSPACE} --all-targets -- -D warnings",
    "git diff --check HEAD",
]
WAIT = ("[compile-queue] 等待编译槽位（slots=1，优先级=normal，队位=1/1，原因=slot，"
        "已等=2s，当前占用: pid=123(PRIVATE_CANARY:test)）...")
GOT = "[compile-queue] 已获得编译槽位 slot-0（排队 2.1s，jobs=3，incremental=1）"
CHANGED = "worktree or commit candidate changed during gate; rerun against the final tree"


def now():
    return datetime.now(timezone.utc).isoformat()


class EvidenceTests(unittest.TestCase):
    @classmethod
    def run_child(cls, *argv, fail=False):
        env = dict(cls.env, FAIL_CASE="1") if fail else cls.env
        return subprocess.run(argv, cwd=cls.root, env=env, text=True, timeout=10,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=not fail)

    @classmethod
    def git(cls, *args):
        return cls.run_child("git", *args).stdout

    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(prefix=f"gate-{CANARY}-")
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name) / "repo"
        cls.art = cls.root / "target/integration"
        cls.art.mkdir(parents=True)
        home = Path(tmp.name) / "home"
        home.mkdir()
        cls.env = dict(HOME=str(home), PASEO_HOME=str(home / ".paseo"), PATH=os.environ["PATH"],
                       GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, LC_ALL="C.UTF-8")
        cls.git("init", "-q", "-b", "pi-dev/merge-integration-main")
        (cls.root / ".gitignore").write_text("/target/\n")
        tests = cls.root / "scripts/tests"
        tests.mkdir(parents=True)
        # Use the real candidate producer so a gate schema change breaks this check.
        gate = CHECK.parents[1] / "integration_gate.py"
        (tests.parent / gate.name).write_bytes(gate.read_bytes())
        (tests / "test_probe.py").write_text(
            "import os, unittest\n"
            "class Probe(unittest.TestCase):\n"
            "    def test_real_result(self):\n"
            "        print('Cookie: PRIVATE_CANARY')\n"
            "        self.assertIsNone(os.getenv('FAIL_CASE'))\n")
        cls.git("add", ".")
        cls.git("-c", "user.email=verify@example.invalid", "-c", "user.name=verify",
                "commit", "-qm", "fixture")
        cls.head = cls.git("rev-parse", "HEAD").strip()
        cls.git("update-ref", "refs/remotes/origin/main", cls.head)
        cls.candidate = json.loads(cls.run_child(
            sys.executable, "-B", "-c",
            "import json; from scripts.integration_gate import candidate; print(json.dumps(candidate()))"
        ).stdout)
        cls.tree_id = cls.git("write-tree").strip()
        cls.other_tree = cls.git("rev-parse", "HEAD:scripts").strip()
        before = (cls.git("rev-parse", "HEAD") + cls.git("diff", "--binary", "HEAD", "--")
                  + cls.git("status", "--porcelain=v1", "--untracked-files=all"))
        cls.fingerprint = hashlib.sha256(before.encode()).hexdigest()
        cls.ok = cls.run_child(*COMMANDS[2].split())
        cls.failed = cls.run_child(*COMMANDS[2].split(), fail=True)
        cls.diff = cls.run_child(*COMMANDS[-1].split())

    def interrupted_wait(self):
        # The parent holds a private file lock. Kill only the child that has
        # confirmed contention, never a PID taken from an evidence file.
        waiter = """
import fcntl, sys
with open('slot.lock', 'rb') as slot:
    try:
        fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(sys.argv[1], flush=True)
        fcntl.flock(slot, fcntl.LOCK_EX)
"""
        with (self.art / "slot.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with subprocess.Popen([sys.executable, "-B", "-c", waiter, WAIT], cwd=self.art,
                                  env=self.env, stdout=subprocess.PIPE, text=True) as child:
                try:
                    self.assertTrue(select.select([child.stdout], [], [], 5)[0])
                    line = child.stdout.readline()
                    self.assertEqual(line, WAIT + "\n")
                    child.terminate()
                    self.assertEqual(child.wait(timeout=5), -signal.SIGTERM)
                    return line, child.returncode
                finally:
                    if child.poll() is None:
                        child.kill()

    def setUp(self):
        self.case = self.art / self._testMethodName
        self.case.mkdir()
        self.paths = {key: self.case / ("r42" + suffix) for key, suffix in
                      [("report", ".json"), ("log", ".log"), ("tree", ".tree"), ("exit", ".exit")]}
        self.marker = f"Gate report: {self.paths['report']}\n"
        self.sample()

    def sample(self, failed=False, tree=None):
        # Model the archived queue timeline without sleeping or touching a live slot.
        start = datetime.now(timezone.utc) - timedelta(seconds=6)
        self.paths["tree"].write_text((tree or self.tree_id) + "\n")
        os.utime(self.paths["tree"], (start.timestamp(), start.timestamp()))
        discovery = self.failed if failed else self.ok
        self.code = discovery.returncode if failed else self.diff.returncode
        checks, lines = [], []
        for index, command in enumerate(COMMANDS):
            lines.append("+ " + command)
            if index == 1:
                lines.extend([WAIT, GOT])
            if index == 2:
                lines.append(discovery.stdout.rstrip())
            rc = {2: discovery.returncode, 5: self.diff.returncode}.get(index, 0)
            checks.append(dict(command=command.split(), returncode=rc,
                               duration_sec=2.2 if index in (1, 3) else 0.1))
            if rc:
                break
        self.log = "\n".join(lines) + "\n" + self.marker
        candidate = self.candidate.copy()
        self.report = dict(started_at=start.isoformat(), finished_at=now(), head=self.head, candidate=candidate,
                           target_dir=str(self.root / "target/shared-dev"), incremental="1",
                           before_fingerprint=self.fingerprint, checks=checks, passed=not failed,
                           cli_sha256=hashlib.sha256(b"fixture-cli").hexdigest())
        if not failed:
            self.report.update(after_fingerprint=self.fingerprint, after_candidate=candidate.copy())
        self.save()

    def save(self):
        self.paths["report"].write_text(json.dumps(self.report, indent=2) + "\n")
        self.paths["log"].write_text(self.log)
        self.paths["exit"].write_text(f"{self.code}\n")

    def expect(self, status, stage=None, *, paths=None, extra=()):
        args = [sys.executable, "-B", str(CHECK)]
        for key, path in (paths or self.paths).items():
            args.extend(["--" + key, str(path)])
        proc = subprocess.run([*args, *extra], cwd=self.root, env=self.env, capture_output=True,
                              text=True, timeout=10)
        self.assertNotIn(CANARY, proc.stdout + proc.stderr)
        self.assertEqual(proc.stderr, "")
        self.assertEqual(proc.returncode, 0 if status == "passed" else 1)
        self.assertEqual(len(proc.stdout.splitlines()), 1)
        answer = json.loads(proc.stdout)
        self.assertEqual(set(answer), {"status", "reason", "passed", "stage"})
        self.assertEqual(answer["status"], status, answer)
        self.assertEqual(answer["stage"], stage)
        self.assertIs(answer["passed"], status == "passed")
        self.assertRegex(answer["reason"], "^[a-z_]+$")
        return answer["reason"]

    def test_complete_and_read_only(self):
        self.assertIn("Ran 1 test", self.ok.stdout)
        self.assertEqual(self.ok.returncode, 0)

        def inventory():
            return {p.name: (p.read_bytes(), p.stat().st_ctime_ns) for p in self.case.iterdir()}

        before = inventory()
        self.expect("passed")
        self.assertEqual(inventory(), before)
        self.log = self.log.replace(WAIT + "\n" + GOT + "\n", "")  # immediate slot
        self.report["candidate"]["parents"] = [self.head, "b" * 40]
        self.report["after_candidate"] = self.report["candidate"].copy()
        self.save()
        self.expect("passed")

    def test_discovery_does_not_publish_nested_gate_transcripts(self):
        tests = CHECK.parents[1] / "tests"
        self.ok = self.run_child(sys.executable, "-B", "-m", "unittest", "discover",
                                 "-s", tests, "-p", "test_integration_gate.py", "-v")
        self.assertIn("test_success_requires_strict_clippy_and_stable_tree", self.ok.stdout)
        self.sample()
        self.expect("passed")
        self.log = self.log.replace(self.ok.stdout, self.ok.stdout + self.marker, 1)
        self.save()
        self.expect(INSUFFICIENT)

    def test_failed_after_acquiring_slot(self):
        self.assertEqual(self.failed.returncode, 1)
        self.assertIn("FAILED (failures=1)", self.failed.stdout)
        self.sample(failed=True)
        self.expect("test_failed", "discovery")
        self.paths["exit"].write_text("0\n")
        self.expect(INSUFFICIENT)

    def test_workspace_failure_not_shadowed_by_queue_history(self):
        self.report.update(passed=False, checks=self.report["checks"][:4])
        del self.report["after_candidate"], self.report["after_fingerprint"]
        self.code = self.report["checks"][-1]["returncode"] = 101
        self.log = (self.log.split("+ " + COMMANDS[4])[0] + WAIT + "\n" + GOT + "\n"
                    "[compile-queue] 运行已编译测试（已释放编译槽）: /tmp/PRIVATE_CANARY\n"
                    "test result: FAILED. 1 failed\nerror: test failed\n" + self.marker)
        self.save()
        self.expect("test_failed", "workspace")
        self.paths["log"].write_text(self.log.replace(GOT + "\n", ""))
        self.expect(INSUFFICIENT)

    def test_interrupted(self):
        wait, rc = self.interrupted_wait()
        prefix = self.log.split(WAIT)[0] + wait
        self.paths["report"].unlink()
        self.paths["log"].write_text(prefix)
        for code in (rc, 128 - rc, 124):
            self.paths["exit"].write_text(f"{code}\n")
            self.expect("queue_interrupted", "prebuild")
        for code in (0, 1):
            self.paths["exit"].write_text(f"{code}\n")
            self.expect(INSUFFICIENT)
        self.paths["exit"].write_text(f"{rc}\n")
        for tail in (GOT + "\n", self.marker, "+ " + COMMANDS[2] + "\n", "running 1 test\n"):
            self.paths["log"].write_text(prefix + tail)
            self.expect(INSUFFICIENT)
        # If only the queued subprocess died, integration_gate records -SIGTERM
        # and sys.exit(-SIGTERM) is observed by its caller modulo 256.
        self.sample(failed=True)
        self.report["checks"] = self.report["checks"][:2]
        self.report["checks"][-1]["returncode"] = rc
        del self.report["cli_sha256"]
        self.code, self.log = rc % 256, prefix + self.marker
        self.save()
        self.expect("queue_interrupted", "prebuild")
        self.log = prefix + GOT + "\n" + self.marker
        self.save()
        self.expect(INSUFFICIENT)

    def test_latest_wait_only(self):
        # Earlier prebuild contention was resolved. Only Clippy is still waiting.
        prefix = self.log.split("+ " + COMMANDS[-1])[0]
        self.paths["report"].unlink()
        self.paths["log"].write_text(prefix + (WAIT + "\n") * 2)
        self.paths["exit"].write_text("137\n")
        self.expect("queue_interrupted", "clippy")
        self.paths["log"].write_text(prefix)
        self.expect(INSUFFICIENT)

    def test_pinned_main_is_required_and_must_be_a_full_object_id(self):
        for value in (None, "", "0" * 40, "a" * 64, "G" * 40):
            with self.subTest(value=value):
                self.sample()
                for key in ("candidate", "after_candidate"):
                    if value is None:
                        del self.report[key]["origin_main"]
                    else:
                        self.report[key]["origin_main"] = value
                self.save()
                self.assertEqual(self.expect(INSUFFICIENT), "invalid_candidate")

    def test_tree_changes(self):
        self.sample(tree=self.other_tree)
        self.expect("tree_changed")
        for field in ("tree", "parents", "origin_main", "fingerprint"):
            self.sample()
            if field == "fingerprint":
                self.report["after_fingerprint"] = "b" * 64
            elif field == "parents":
                self.report["after_candidate"]["parents"] = [self.head, "c" * 40]
            elif field == "origin_main":
                self.report["after_candidate"]["origin_main"] = "d" * 40
            else:
                self.report["after_candidate"]["tree"] = self.other_tree
            self.save()
            self.expect(INSUFFICIENT)  # a claimed pass contradicts its own report
            self.report.update(passed=False, error=CHANGED)
            self.code = 1
            self.log += "Integration gate: " + CHANGED + "\n"
            self.save()
            self.expect("tree_changed")

    def test_missing_and_truncated(self):
        for path in self.paths.values():
            with self.subTest(suffix=path.suffix):
                self.sample()
                raw = path.read_bytes()
                path.unlink()
                self.expect(INSUFFICIENT)
                path.write_bytes(raw[:-1])
                self.expect(INSUFFICIENT)
                path.write_bytes(raw[:len(raw) // 2] + b"\n" if len(raw) > 2 else b"\n")
                self.expect(INSUFFICIENT)
        self.sample()
        self.paths["log"].write_text(self.log.removesuffix(self.marker))
        self.expect(INSUFFICIENT)

    def test_cross_round(self):
        for key, path in self.paths.items():
            other = path.with_name("other" + path.suffix)
            other.write_bytes(path.read_bytes())
            self.assertEqual(self.expect(INSUFFICIENT, paths={**self.paths, key: other}), "mixed_round")
        self.paths["log"].write_text(self.log.replace(self.paths["report"].name, "other.json"))
        self.assertEqual(self.expect(INSUFFICIENT), "wrong_report")
        self.paths["log"].write_text(self.log + self.log)
        self.expect(INSUFFICIENT)
        self.report.update(started_at="2001-01-01T00:00:00+00:00", finished_at="2001-01-01T00:00:01+00:00")
        self.save()
        self.assertEqual(self.expect(INSUFFICIENT), "mixed_time")

    def test_contradictions_and_redaction(self):
        for key, value in [("head", "f" * 40), ("passed", 1), ("passed", False),
                           ("cli_sha256", ""), ("error", CANARY), ("checks", []),
                           ("after_fingerprint", None), ("started_at", "bad-" + CANARY)]:
            with self.subTest(key=key):
                self.sample()
                self.report[key] = value
                self.save()
                self.expect(INSUFFICIENT)
        for rc in (False, "0", 1):
            self.sample()
            self.report["checks"][3]["returncode"] = rc
            self.save()
            self.expect(INSUFFICIENT)
        self.sample()
        self.log = self.log.replace("-D warnings", "-A warnings")
        self.report["checks"][4]["command"][-2] = "-A"
        self.save()
        self.expect(INSUFFICIENT)
        self.sample()
        self.report["checks"][3]["duration_sec"] = 600
        self.save()
        self.expect(INSUFFICIENT)

    def test_inconsistent_queue_timing(self):
        for bad in (GOT.replace("slot-0", "slot-1"), GOT.replace("2.1s", "0.2s"),
                    GOT.replace("2.1s", "72.1s"), WAIT.replace("2s", "1s") + "\n" + GOT):
            self.paths["log"].write_text(self.log.replace(GOT, bad))
            self.expect(INSUFFICIENT)

    def test_log_conflicts(self):
        for message in ("test result: FAILED", "test sample ... FAILED", "Killed", "error[E0123]: bad",
                        "[compile-queue] 等待编", "[compile-queue] unknown"):
            self.paths["log"].write_text(self.log.replace(GOT, GOT + "\n" + message))
            self.expect(INSUFFICIENT)
        self.paths["log"].write_text(self.log.replace(GOT + "\n", ""))
        self.expect(INSUFFICIENT)
        self.paths["log"].write_text(self.log + "Authorization: Bearer " + CANARY + "\n")
        self.expect(INSUFFICIENT)

    def test_bad_inputs(self):
        self.sample()
        for bad in ("1\n", "256\n", "00\n", "0\n1\n", CANARY + "\n"):
            self.paths["exit"].write_text(bad)
            self.expect(INSUFFICIENT)
        self.sample()
        self.paths["report"].write_text('{"passed":false,' + json.dumps(self.report)[1:] + "\n")
        self.assertEqual(self.expect(INSUFFICIENT), "duplicate_json_key")
        self.expect(INSUFFICIENT, extra=("--" + CANARY,))
        self.sample()
        target = self.case / "copy.tree"
        self.paths["tree"].rename(target)
        self.paths["tree"].symlink_to(target)
        self.expect(INSUFFICIENT)


if __name__ == "__main__":
    unittest.main(verbosity=2)
