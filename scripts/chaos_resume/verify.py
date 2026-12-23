#!/usr/bin/env python3
"""Exercise a real two-round campaign and interruption, never the production home."""
from __future__ import annotations

from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile

from checkpoint import locked_directory, open_campaign

HERE = Path(__file__).resolve().parent


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


@contextmanager
def launch(command):
    with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, bufsize=0, start_new_session=True) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()  # let run_once finish its own cleanup
                try:
                    child.communicate(timeout=120)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.communicate()


def finish(child, expected=0):
    out, err = child.communicate(timeout=120)
    events = [json.loads(line) for line in out.splitlines()]
    for event in events:
        if event.get("event") == "committed" and event.get("failed"):
            raise RuntimeError(f'round_{event["number"]}_failed: {event["failed"]}')
    require(child.returncode == expected and not err, f"unexpected_exit_{child.returncode}")
    return events


def reject(command, code):
    with launch(command) as child:
        require(finish(child, 2) == [{"event": "error", "code": code}], f"expected_{code}")


def next_event(child):
    require(select.select([child.stdout], [], [], 120)[0], "round_timeout")
    return json.loads(child.stdout.readline())


def snapshot(directory):
    path = directory / "state.sqlite3"
    require(directory.stat().st_mode & 0o777 == 0o700 and path.stat().st_mode & 0o777 == 0o600,
            "checkpoint_permissions")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        config, count = db.execute("SELECT config, rounds FROM campaign").fetchone()
        records = db.execute("SELECT number, report FROM rounds ORDER BY number").fetchall()
    require([n for n, _ in records] == list(range(1, count + 1)), "round_sequence")
    return json.loads(config), [raw for _, raw in records]


def check_round(row, number):
    require(row["round"] == number and row["seed"] == 6106, "round_identity")
    phases = {p["name"]: p for p in row["scenarios"]}
    failed = [name for name, phase in phases.items() if phase["status"] != "passed"]
    require(len(phases) == 6 and not failed, f"round_{number}_failed: {failed}")
    require(phases["corrupt_timeline_recovery"]["offline_append_verified"], "no_recovery_append")
    burst = phases["agent_create_cancel_burst"]
    require(burst["created"] == burst["cancelled"] == 2, "burst_failed")
    require(phases["slow_consumer_storm"]["timeline_growth_bytes"] > 0, "no_stream")
    restart = phases["sigkill_restart"]["restart"]
    host, port = restart["listen"].rsplit(":", 1)
    require(host == "127.0.0.1" and 0 < int(port) <= 65535 and port != "6767", "bad_listener")
    require(restart["old_pid"] != restart["new_pid"] and all(
        not Path(f"/proc/{restart[key]}").exists() for key in ("old_pid", "new_pid")), "daemon_left")
    r = row["resources"]
    require(r["offline_peers"] > 0 and r["offline_prompts"] > 0 and r["cli_commands"] > 0,
            "no_offline_peer")
    require(r["active_cli_children_after"] == r["descendants_after"] == 0
            and r["reaped_children"] >= 2, "child_leak")


def interrupt(command, directory):
    with launch(command) as child:
        first = next_event(child)
        require(first == {"event": "started", "number": 1}, "first_start")
        event = next_event(child)
        require(event["event"] == "committed" and event["number"] == 1, "first_commit")
        plan, rows = snapshot(directory)
        require(len(rows) == 1 and not (directory / "report.json").exists(), "premature_completion")
        check_round(json.loads(rows[0]), 1)
        children = Path(f"/proc/{child.pid}/task/{child.pid}/children")
        require(not children.read_text().strip(), "children_at_boundary")
        reject(command + ["--resume"], "checkpoint_busy")
        child.send_signal(signal.SIGTERM)
        require(finish(child, 128 + signal.SIGTERM) == [{"event": "interrupted", "committed": 1}],
                "missed_boundary")
    require(snapshot(directory) == (plan, rows), "interruption_changed_state")
    return plan, rows, first["number"]


def check_rollback(directory, plan, second):
    """Replay a real result in a private copy; abort between INSERT and progress UPDATE."""
    before = snapshot(directory)
    with locked_directory(directory, True), open_campaign(directory, plan, True) as campaign:
        campaign.db.execute("""CREATE TRIGGER fail_progress BEFORE UPDATE ON campaign
                               BEGIN SELECT RAISE(ABORT, 'verify_rollback'); END""")
        try:
            campaign.commit(second)
        except sqlite3.IntegrityError as exc:
            require(str(exc) == "verify_rollback", "unexpected_database_error")
        else:
            raise RuntimeError("rollback_not_exercised")
    require(snapshot(directory) == before, "partial_commit")


def verify(binary, root):
    directory = root / "campaign"
    # Keep the test input stable even if another queued build replaces the shared path.
    require(binary.is_file() and os.access(binary, os.X_OK), "invalid_binary")
    cli = root / "rust-paseo"
    shutil.copyfile(binary, cli)
    cli.chmod(0o700)
    command = [sys.executable, "-B", str(HERE / "run.py"), "--binary", str(cli),
               "--checkpoint", str(directory), "--iterations", "2", "--seed", "6106",
               "--burst-size", "2", "--interval-seconds", "30"]
    resume = command + ["--resume"]
    protected = root / ".paseo"
    protected.mkdir(mode=0o700)
    alias = root / "alias"
    alias.symlink_to(protected)
    for parent in (protected, alias):
        reject(command + ["--checkpoint", str(parent / "forbidden")], "unsafe_checkpoint")
    require(not any(protected.iterdir()), "protected_home_changed")
    plan, prefix, first = interrupt(command, directory)
    with cli.open("rb") as stream:
        require(plan["binary_sha256"] == hashlib.file_digest(stream, "sha256").hexdigest(), "build_id")
    reject(command, "checkpoint_exists")
    for option, value in (("--seed", "6107"), ("--iterations", "3"), ("--burst-size", "1"),
                          ("--duration-hours", "1"), ("--interval-seconds", "0")):
        reject(resume + [option, value], "plan_mismatch")
    # Different bytes at the same path with unchanged size and mtime must be rejected.
    metadata = cli.stat()
    with cli.open("r+b") as stream:
        stream.seek(-1, os.SEEK_END)
        last = stream.read(1)
        stream.seek(-1, os.SEEK_END)
        stream.write(bytes([last[0] ^ 1]))
    os.utime(cli, ns=(metadata.st_atime_ns, metadata.st_mtime_ns))
    reject(resume, "plan_mismatch")
    with cli.open("r+b") as stream:
        stream.seek(-1, os.SEEK_END)
        stream.write(last)
    require(snapshot(directory) == (plan, prefix), "rejected_writer_changed_state")

    damaged = shutil.copytree(directory, root / "damaged")
    with closing(sqlite3.connect(damaged / "state.sqlite3")) as db, db:
        db.execute("UPDATE rounds SET report=report || ' '")  # still valid JSON
    reject(resume + ["--checkpoint", str(damaged)], "checkpoint_corrupt")
    rollback = shutil.copytree(directory, root / "rollback")
    with launch(resume) as child:
        events = finish(child)
    require([e["event"] for e in events] == ["started", "committed", "finished"]
            and events[0]["number"] == events[1]["number"] == 2, "replayed_round")
    saved, rows = snapshot(directory)
    require(saved == plan and len(rows) == 2 and rows[:1] == prefix, "lost_prefix")
    reports = list(map(json.loads, rows))
    check_round(reports[1], 2)
    check_rollback(rollback, plan, reports[1])
    report = directory / "report.json"
    content = report.read_bytes()
    require(report.stat().st_mode & 0o777 == 0o600 and json.loads(content)["reports"] == reports,
            "bad_export")
    with launch(resume) as child:
        require(finish(child) == [{"event": "finished", "committed": 2, "passed": True}],
                "completed_run_restarted")
    require(snapshot(directory) == (plan, rows) and report.read_bytes() == content, "changed_on_resume")
    with launch([sys.executable, "-B", str(HERE.parent / "soak_audit/audit.py"),
                 "--expect-rounds", "2", str(report)]) as child:
        require(finish(child)[0]["ok"], "audit_failed")
    return {"ok": True, "started": [first, events[0]["number"]], "resumed_at": events[0]["number"],
            "rounds": len(rows),
            "elapsed_seconds": [row["elapsed_seconds"] for row in reports],
            "offline_peers": [row["resources"]["offline_peers"] for row in reports],
            "descendants_after": [row["resources"]["descendants_after"] for row in reports]}


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: verify.py /path/to/rust-paseo")
    with tempfile.TemporaryDirectory(prefix="rp6r-verify-", dir="/tmp") as temp:
        os.environ.clear()
        os.environ.update(PATH=os.defpath, HOME=temp, TMPDIR=temp, LANG="C.UTF-8")
        print(json.dumps(verify(Path(sys.argv[1]), Path(temp)), sort_keys=True))
