"""Private, single-writer campaign storage. Only committed rows are resumable."""
from __future__ import annotations

from contextlib import closing, contextmanager
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import pwd
import sqlite3
import tempfile
import uuid


class CheckpointError(RuntimeError):
    """Only fixed diagnostic codes, never checkpoint contents."""


PHASES = ("agent_create_cancel_burst", "corrupt_timeline_recovery", "sigkill_restart",
          "slow_consumer_storm", "daemon_cleanup", "resource_leak_check")


def encode(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


@contextmanager
def locked_directory(path: Path, resume: bool):
    path = path.expanduser()
    # A service or test wrapper may override HOME without changing the login account.
    homes = {Path.home(), Path(pwd.getpwuid(os.getuid()).pw_dir)}
    resolved = path.resolve()
    if path.is_symlink() or any(resolved.is_relative_to((home / ".paseo").resolve()) for home in homes):
        raise CheckpointError("unsafe_checkpoint")
    path = resolved
    if not resume:
        try:
            path.mkdir(mode=0o700)
        except FileExistsError:
            raise CheckpointError("checkpoint_exists") from None
    fd = os.open(path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise CheckpointError("unsafe_checkpoint")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise CheckpointError("checkpoint_busy") from None
        if any(p.is_symlink() for p in path.iterdir()):
            raise CheckpointError("unsafe_checkpoint")
        yield path
    finally:
        os.close(fd)


@contextmanager
def open_campaign(directory: Path, plan: dict, resume: bool):
    path = directory / "state.sqlite3"
    if resume:
        info = path.stat()
        if not path.is_file() or info.st_uid != os.getuid() or info.st_nlink != 1 or info.st_mode & 0o077:
            raise CheckpointError("unsafe_database")
    else:
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0)) as db:
        db.execute("PRAGMA synchronous=FULL")
        yield Campaign(db, plan, resume)


class Campaign:
    def __init__(self, db: sqlite3.Connection, plan: dict, resume: bool):
        self.db = db
        self.plan = plan
        self.count = self.elapsed_ms = 0
        self.passed = True
        self.skipped = set()
        config = encode(plan)
        if resume:
            rows = db.execute("SELECT config, run_id, rounds, digest FROM campaign").fetchall()
            if len(rows) != 1:
                raise CheckpointError("invalid_campaign")
            saved, self.run_id, count, digest = rows[0]
            if saved != config:
                raise CheckpointError("plan_mismatch")
        else:
            self.run_id = uuid.uuid4().hex
        self.digest = hashlib.sha256(encode([self.run_id, plan]).encode())
        if not resume:
            with db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE campaign(config TEXT, run_id TEXT, rounds INTEGER, digest TEXT)")
                db.execute("CREATE TABLE rounds(number INTEGER PRIMARY KEY, report TEXT NOT NULL)")
                db.execute("INSERT INTO campaign VALUES(?, ?, 0, ?)",
                           (config, self.run_id, self.digest.hexdigest()))
            return
        # One linear scan on resume; neither the live runner nor export holds all rounds.
        for number, raw in self.records():
            report = json.loads(raw)
            self.validate(number, report)
            self.digest.update(raw.encode())
            self.observe(report)
        if self.count != count or self.digest.hexdigest() != digest:
            raise CheckpointError("checkpoint_corrupt")

    def records(self):
        return self.db.execute("SELECT number, report FROM rounds ORDER BY number")

    @property
    def complete(self) -> bool:
        return (self.count >= self.plan["iterations"] and
                self.elapsed_ms >= self.plan["duration_hours"] * 3_600_000)

    def validate(self, number, report):
        phases = report["scenarios"]
        elapsed = report["elapsed_seconds"]
        if (self.complete or number != self.count + 1 or report["round"] != number
                or report["seed"] != self.plan["seed"] or not math.isfinite(elapsed) or elapsed < 0
                or tuple(p["name"] for p in phases) != PHASES
                or phases[0]["requested"] != self.plan["burst_size"]
                or any(p["seed"] != report["seed"] or p["status"] not in ("passed", "failed", "skipped")
                       for p in phases)):
            raise CheckpointError("invalid_round")

    def observe(self, report):
        self.count += 1
        self.elapsed_ms += round(report["elapsed_seconds"] * 1000)
        for phase in report["scenarios"]:
            if phase["status"] != "passed" or phase["errors"]:
                self.passed = False
            if phase["status"] == "skipped":
                self.skipped.add(phase["name"])

    def commit(self, report: dict):
        number = self.count + 1
        self.validate(number, report)
        raw = encode(report)
        digest = self.digest.copy()
        digest.update(raw.encode())
        with self.db:
            self.db.execute("INSERT INTO rounds VALUES(?, ?)", (number, raw))
            changed = self.db.execute("UPDATE campaign SET rounds=?, digest=? WHERE rounds=?",
                                      (number, digest.hexdigest(), self.count))
            if changed.rowcount != 1:
                raise CheckpointError("progress_conflict")
        self.digest = digest
        self.observe(report)

    def publish(self, directory: Path):
        """Stream v1 for soak_audit; a crash here never invalidates the DB."""
        if not self.complete:
            raise CheckpointError("incomplete_campaign")
        summary = {"schema_version": 1, "run_id": self.run_id, "seed": self.plan["seed"],
                   "iterations": self.count, "duration_hours_requested": self.plan["duration_hours"],
                   "passed": self.passed, "acceptance_eligible": self.passed,
                   "skipped_scenarios": sorted(self.skipped),
                   "scenario_counts": dict.fromkeys(PHASES[:4], self.count)}
        with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as output:
            temp = Path(output.name)
            try:
                output.write(encode(summary)[:-1] + ',"reports":[')
                for number, raw in self.records():
                    if number > 1:
                        output.write(",")
                    output.write(raw)
                output.write("]}\n")
                output.flush()
                os.fsync(output.fileno())
                temp.replace(directory / "report.json")
            finally:
                temp.unlink(missing_ok=True)
