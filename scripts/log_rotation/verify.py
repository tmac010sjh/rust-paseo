#!/usr/bin/env python3
"""Serial Linux integration checks for rp-7u; no daemon, network or production inputs."""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import resource
import select
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
MIB = 1024 * 1024
ADDRESS_LIMIT = 64 * MIB
RSS_KIB = 35 * 1024
DB = "collection.sqlite3"


def require(ok, code):
    if not ok:
        raise RuntimeError(code)


def limit_memory():
    resource.setrlimit(resource.RLIMIT_AS, (ADDRESS_LIMIT, ADDRESS_LIMIT))


@contextmanager
def child(home, *args, writer=False):
    cmd = [sys.executable, "-B", str(HERE / ("writer.py" if writer else "collect.py"))]
    if not writer:
        cmd.extend(["--home", str(home), *args])
    env = dict(PATH=os.defpath, HOME=str(home), TMPDIR=str(home), LANG="C.UTF-8")
    with subprocess.Popen(cmd, cwd=home, env=env, text=True, stdout=subprocess.PIPE,
                          stdin=subprocess.PIPE if writer else subprocess.DEVNULL,
                          stderr=subprocess.PIPE, preexec_fn=None if writer else limit_memory) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)


def finish(proc, expected):
    out, err = proc.communicate(timeout=90)
    require(proc.returncode == expected and not err, f"exit_{proc.returncode}_expected_{expected}")
    return [json.loads(line) for line in out.splitlines()]


@contextmanager
def writing(home):
    with child(home, writer=True) as proc:
        def send(op, *args):
            msg = [op, *(a.hex() if isinstance(a, bytes) else a for a in args)]
            proc.stdin.write(json.dumps(msg) + "\n")
            proc.stdin.flush()
            require(select.select([proc.stdout], [], [], 30)[0] and proc.stdout.readline() == "ok\n",
                    f"writer_{op}")
        yield send
        require(not finish(proc, 0), "writer_output")


def collect(home, *args, rc=0):
    with child(home, *args) as proc:
        result, = finish(proc, rc)
    return result


def gaps(home):
    with child(home, "--gaps") as proc:
        *rows, result = finish(proc, 1)
    require(not result["ok"] and not result["complete"], "gaps_hidden")
    return rows


def database(home):
    return closing(sqlite3.connect((home / DB).as_uri() + "?mode=ro", uri=True, timeout=1))


def wait_for(proc, condition):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        require(proc.poll() is None, "premature_exit")
        if condition():
            return
        time.sleep(0.02)
    raise RuntimeError("checkpoint_timeout")


def checkpoint(home, proc, events, controls, holes, pending):
    def ready():
        if not (home / DB).exists():
            return False
        with database(home) as db:
            db.execute("BEGIN")
            if not db.execute("PRAGMA user_version").fetchone()[0]:
                return False
            return (db.execute("SELECT events,controls FROM totals").fetchone() == (events, controls)
                    and db.execute("SELECT * FROM holes ORDER BY lo").fetchall() == holes
                    and sorted(row[0] for row in db.execute("SELECT pending FROM cursors")) == sorted(pending))
    wait_for(proc, ready)


def pair(n):
    return [{"event": "started", "number": n},
            {"event": "committed", "number": n, "elapsed_ms": n, "failed": []}]


def line(obj):
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode()


def reconcile(home, expected, controls):
    with database(home) as db:
        saved = [(s, json.loads(p)) for s, p in db.execute("SELECT * FROM events ORDER BY seq")]
        require(saved == expected, "event_mismatch")
        require([json.loads(p) for p, in db.execute("SELECT payload FROM controls ORDER BY rowid")]
                == controls, "control_mismatch")
        require(db.execute("PRAGMA integrity_check").fetchone() == ("ok",), "sqlite_integrity")


def rotate_and_restart(home):
    events = pair(1) + pair(2) + pair(3) + pair(4)
    events[5]["failed"] = ["慢消费者"]
    before = {"event": "interrupted", "committed": 1}
    after = {"event": "finished", "committed": 4, "passed": False}
    old, new = line(events[2]), line(events[5])
    split = new.index("慢".encode()) + 1  # split inside a UTF-8 character
    with writing(home) as send:
        send("emit", *events[:2], before)
        send("raw", old[:9])
        with child(home, "--init", "--follow") as first:
            checkpoint(home, first, 2, 1, [], [old[:9]])
            require(collect(home, rc=2)["error"] == "collector_busy", "double_owner")
            send("rotate")
            send("emit", events[4])
            send("raw", new[:split])
            checkpoint(home, first, 3, 1, [(3, 4)], [old[:9], new[:split]])
            first.kill()
            finish(first, -signal.SIGKILL)
        send("old", old[9:])
        send("raw", new[split:])
        with child(home, "--follow") as second:
            checkpoint(home, second, 5, 1, [(4, 4)], [b"", b""])
            send("old", line(events[3]))
            send("emit", *events[6:], after)
            checkpoint(home, second, 8, 2, [], [b"", b""])
            second.terminate()
            summary, = finish(second, 0)
            require(not summary["complete"], "premature_completion")
    for _ in range(2):
        result = collect(home, "--seal", "4")
        require(result["complete"] and result["replays"] == 0, "resume_duplicates")
    require(collect(home, "--seal", "3", rc=2)["error"] == "already_sealed", "reseal")
    reconcile(home, list(enumerate(events, 1)), [before, after])
    return {"events": result["events"], "controls": result["controls"], "replays": result["replays"]}


def truncate_and_replace(home):
    path = home / "events.jsonl"
    error = {"event": "error", "code": "invalid_parameters"}
    end = {"event": "finished", "committed": 6, "passed": True}
    with writing(home) as send:
        send("emit", *pair(1))
        boundary = path.stat().st_size
        send("raw", line(pair(2)[0])[:6])
        collect(home, "--init")
        send("truncate")
        send("emit", pair(3)[0])
        small = path.stat()
        short = collect(home, rc=1)
        require(short["gaps"] == 1 and short["missing"] == 2, "short_truncate")
        send("truncate")
        send("emit", pair(3)[1], *pair(4))
        large = path.stat()
        require(large.st_ino == small.st_ino and large.st_size > small.st_size, "not_regrown")
        require(collect(home, rc=1)["gaps"] == 2, "regrowth_not_detected")
        send("replace")
        send("emit", *pair(5), pair(5)[0], dict(pair(5)[1], elapsed_ms=99), error, end)
        send("raw", b'\xff\n{"event":"started","number":true}\n'
                    b'{"event":"started","number":4,"number":6}\n')
        send("raw", line(pair(6)[0])[:-1])
    result = collect(home, "--seal", "7", rc=1)
    require(result["replays"] == 1 and result["missing"] == 6 and result["gaps"] == 8, "gap_totals")
    rows = gaps(home)
    require([(g["seq_from"], g["seq_to"]) for g in rows[:2]] == [(3, 4), (11, 14)], "missing_ranges")
    require([g["reason"] for g in rows[2:]] == ["truncated", "rewritten", "source_lost",
            "conflicting_replay", "invalid_line", "invalid_line", "invalid_line", "unfinished_line"],
            "sticky_gaps")
    require([g["byte_from"] for g in rows[2:5]] == [boundary, small.st_size, large.st_size]
            and all(g["byte_to"] is None and g["source"] for g in rows[2:5]), "unknown_bytes")
    require(rows[5]["seq_from"] == rows[5]["seq_to"] == 10, "conflict_number")
    reconcile(home, list(enumerate(pair(1), 1)) + list(enumerate(pair(3) + pair(4) + pair(5), 5)),
              [error, end])
    return {"missing": result["missing"], "permanent_gaps": result["gaps"]}


def sparse_and_partial(home):
    control = {"event": "interrupted", "committed": 0}
    distant = 10**12
    with writing(home) as send:
        send("emit", control)
        start = (home / "events.jsonl").stat().st_size
        # An exact-limit partial crosses the head/tail witness boundary. Corrupt
        # only the checkpoint to another valid round, keeping its length intact.
        partial = line(pair(1)[0])[:-1].ljust(16 * 1024)
        send("raw", partial)
        collect(home, "--init")
        with closing(sqlite3.connect(home / DB)) as db, db:
            db.execute("UPDATE cursors SET pending=?", (partial.replace(b"1", b"2"),))
        send("raw", b"\n")
        send("emit", pair(1)[1], *pair(distant), *pair(4))
    summary = collect(home, "--seal", str(distant - 1), rc=1)
    require(summary["missing"] == 2 * distant - 6 and summary["gaps"] == 2, "sparse_totals")
    left, right, mismatch, extra = gaps(home)
    require([(g["seq_from"], g["seq_to"]) for g in (left, right)] == [(3, 6), (9, 2 * distant - 2)],
            "sparse_intervals")
    require(mismatch["reason"] == "partial_mismatch" and mismatch["byte_from"] == start
            and mismatch["byte_to"] == start + len(partial), "untrusted_partial")
    require(extra["reason"] == "above_expected" and extra["seq_from"] == 2 * distant - 1
            and extra["seq_to"] == 2 * distant, "excess_events")
    reconcile(home, list(enumerate(pair(1), 1)) + list(enumerate(pair(4), 7))
              + list(enumerate(pair(distant), 2 * distant - 1)), [control])
    return {"missing": summary["missing"], "intervals": 2, "partial_recovered": True}


def stress(home):
    rounds = 65536
    with writing(home) as send:
        send("oversize", 72)
        first = collect(home, "--init", rc=1)
        with database(home) as db:
            require(db.execute("SELECT offset,line_at,pending FROM cursors").fetchone()
                    == (72 * MIB, 0, None), "unbounded_partial")
        send("raw", line(pair(1)[0]))  # still part of the discarded line, even after restart
        send("rounds", rounds)
    # Hold a real SQLite read lock. Kill a writer with a rollback journal before COMMIT.
    with database(home) as db:
        db.execute("BEGIN")
        db.execute("SELECT * FROM totals").fetchall()
        with child(home) as interrupted:
            wait_for(interrupted, lambda: (home / (DB + "-journal")).exists())
            interrupted.kill()
            finish(interrupted, -signal.SIGKILL)
    result = collect(home, "--seal", str(rounds), rc=1)
    require(result["events"] == rounds * 2 and not result["missing"] and not result["replays"],
            "stress_reconciliation")
    rows = gaps(home)
    require(len(rows) == 1 and rows[0]["reason"] == "oversized_line", "oversize_resync")
    size = (home / "events.jsonl").stat().st_size
    with database(home) as db:
        require(db.execute("SELECT offset,line_at,length(pending) FROM cursors").fetchone()
                == (size, size, 0), "stress_offset")
        for expected, (seq, raw) in enumerate(db.execute("SELECT * FROM events ORDER BY seq"), 1):
            require(expected == seq and json.loads(raw) == pair((seq + 1) // 2)[(seq - 1) % 2],
                    "stress_row_mismatch")
        require(expected == rounds * 2, "stress_count")
    peak = max(first["peak_rss_kib"], result["peak_rss_kib"])
    require(size > ADDRESS_LIMIT and 0 < peak < RSS_KIB, "rss_limit")
    return {"bytes": size, "events": result["events"], "address_limit_mib": ADDRESS_LIMIT // MIB,
            "peak_rss_kib": peak, "rss_limit_kib": RSS_KIB}


def failures(home):
    require(collect(home, rc=2)["error"] == "missing_checkpoint", "auto_created")
    path = home / "events.jsonl"
    decoy = home / "decoy"
    decoy.write_bytes(line(pair(1)[0]))
    path.symlink_to(decoy)
    collect(home, "--init", rc=2)
    path.unlink()
    os.mkfifo(path)
    require(collect(home, rc=2)["error"] == "unsafe_file", "fifo")
    path.unlink()
    require(collect(home, "--init", rc=2)["error"] == "checkpoint_exists", "overwritten")
    require(collect(home)["events"] == 0, "symlink_ingested")
    require((home / DB).stat().st_mode & 0o777 == 0o600, "public_database")
    # Exercise the verifier's exception path with both subprocesses alive.
    try:
        with child(home, writer=True) as writer, child(home, "--follow") as follower:
            wait_for(follower, path.exists)
            checkpoint(home, follower, 0, 0, [], [b""])
            raise InterruptedError
    except InterruptedError:
        require(writer.returncode == follower.returncode == -signal.SIGKILL, "unreaped")
    require(collect(home, "--seal", "0")["complete"], "lock_leaked")
    return True


def main():
    def terminate(signum, _frame):
        # Unwind the child and directory contexts even on an external timeout.
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    os.umask(0o077)
    report = {}
    with tempfile.TemporaryDirectory(prefix="rp7u-", dir="/tmp") as directory:
        root = Path(directory)
        for test in (rotate_and_restart, truncate_and_replace, sparse_and_partial, failures, stress):
            home = root / test.__name__
            home.mkdir(mode=0o700)
            report[test.__name__] = test(home)
    require(not root.exists(), "temporary_directory_leak")
    print(json.dumps({"ok": True, **report, "cleanup": True}))


if __name__ == "__main__":
    main()
