"""Durable chaos JSONL sink. Event rows and reader positions share one transaction."""
from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3


DB_NAME = "collection.sqlite3"
MAX_ROUND = (2**63 - 1) // 2  # both events must fit a SQLite integer
SCHEMA = """
BEGIN;
PRAGMA user_version = 1;
CREATE TABLE cursors (
    source TEXT PRIMARY KEY, offset INTEGER, line_at INTEGER, pending BLOB, witness BLOB
);
CREATE TABLE events (seq INTEGER PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE controls (payload TEXT NOT NULL);
CREATE TABLE holes (lo INTEGER PRIMARY KEY, hi INTEGER NOT NULL);
CREATE TABLE gaps (
    reason TEXT, source TEXT, byte_from INTEGER, byte_to INTEGER,
    seq_from INTEGER, seq_to INTEGER
);
CREATE TABLE totals (
    id INTEGER PRIMARY KEY CHECK (id = 1), high INTEGER, events INTEGER,
    controls INTEGER, replays INTEGER, gaps INTEGER, sealed_rounds INTEGER
);
INSERT INTO totals VALUES (1, 0, 0, 0, 0, 0, NULL);
COMMIT;
"""


class CollectionError(RuntimeError):
    """Fixed diagnostic codes only. Never include input text in CLI errors."""


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate_key")
    return obj


def count(n):
    return type(n) is int and 0 <= n <= MAX_ROUND


def decode(line: bytes):
    """Validate the five shapes emitted by scripts/chaos_resume/run.py."""
    obj = json.loads(line.decode("utf-8"), object_pairs_hook=unique_keys)
    if not isinstance(obj, dict):
        raise ValueError("invalid_event")
    kind = obj.get("event")
    seq = None
    if kind in ("started", "committed"):
        n = obj.get("number")
        if not count(n) or not n:
            raise ValueError("invalid_number")
        if kind == "started":
            valid = len(obj) == 2
            seq = 2 * n - 1
        else:
            failed = obj.get("failed")
            valid = (len(obj) == 4 and count(obj.get("elapsed_ms"))
                     and isinstance(failed, list) and all(isinstance(s, str) for s in failed))
            seq = 2 * n
    elif kind in ("interrupted", "finished"):
        valid = (count(obj.get("committed")) and
                 (len(obj) == 2 if kind == "interrupted" else
                  len(obj) == 3 and type(obj.get("passed")) is bool))
    else:
        valid = kind == "error" and len(obj) == 2 and isinstance(obj.get("code"), str)
    if not valid:
        raise ValueError("invalid_event")
    return seq, obj


@contextmanager
def open_ledger(home: Path, init: bool):
    path = home / DB_NAME
    if init:
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    # A read-only observer may hold a short snapshot while a batch commits.
    db = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=3)
    try:
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 256 * 1024)
        db.execute("PRAGMA cache_size = -1024")
        db.execute("PRAGMA mmap_size = 0")
        db.execute("PRAGMA synchronous = FULL")
        if init:
            db.executescript(SCHEMA)
        if db.execute("PRAGMA user_version").fetchone() != (1,):
            raise CollectionError("unknown_checkpoint")
        yield Ledger(db)
    finally:
        db.close()


class Ledger:
    def __init__(self, db):
        self.db = db
        row = db.execute("SELECT high,events,controls,replays,gaps,sealed_rounds FROM totals").fetchone()
        if not row:
            raise CollectionError("missing_totals")
        self.high, self.events, self.controls, self.replays, self.gaps, self.sealed = row

    @contextmanager
    def batch(self):
        # Any failure aborts the session; the next opener reloads the committed totals.
        with self.db:
            yield
            self.db.execute("UPDATE totals SET high=?,events=?,controls=?,replays=?,gaps=?,sealed_rounds=?",
                            (self.high, self.events, self.controls, self.replays, self.gaps, self.sealed))

    def gap(self, reason, source=None, start=None, end=None, lo=None, hi=None):
        self.db.execute("INSERT INTO gaps VALUES (?,?,?,?,?,?)", (reason, source, start, end, lo, hi))
        self.gaps += 1

    def expect(self, last):
        """Extend the sequence frontier without enumerating even a very large jump."""
        if last <= self.high:
            return
        tail = self.db.execute("SELECT lo,hi FROM holes ORDER BY lo DESC LIMIT 1").fetchone()
        if tail and tail[1] == self.high:
            self.db.execute("UPDATE holes SET hi=? WHERE lo=?", (last, tail[0]))
        else:
            self.db.execute("INSERT INTO holes VALUES (?,?)", (self.high + 1, last))
        self.high = last

    def fill(self, seq):
        if seq > self.high:
            self.expect(seq - 1)
            self.high = seq
            return
        # Old and new descriptors can be written in either order. Split just one interval.
        row = self.db.execute("SELECT lo,hi FROM holes WHERE lo<=? ORDER BY lo DESC LIMIT 1",
                              (seq,)).fetchone()
        if not row or row[1] < seq:
            raise CollectionError("inconsistent_holes")
        lo, hi = row
        self.db.execute("DELETE FROM holes WHERE lo=?", (lo,))
        if lo < seq:
            self.db.execute("INSERT INTO holes VALUES (?,?)", (lo, seq - 1))
        if seq < hi:
            self.db.execute("INSERT INTO holes VALUES (?,?)", (seq + 1, hi))

    def ingest(self, line, source, start, end):
        try:
            seq, event = decode(line)
        except (ValueError, RecursionError):
            self.gap("invalid_line", source, start, end)
            return
        payload = json.dumps(event, sort_keys=True, separators=(",", ":"))
        if seq is None:
            self.db.execute("INSERT INTO controls VALUES (?)", (payload,))
            self.controls += 1
            self.expect(2 * event.get("committed", 0))
            return
        if seq <= self.high:
            row = self.db.execute("SELECT payload FROM events WHERE seq=?", (seq,)).fetchone()
            if row:
                if row[0] == payload:
                    self.replays += 1
                else:
                    self.gap("conflicting_replay", source, start, end, seq, seq)
                return
        self.db.execute("INSERT INTO events VALUES (?,?)", (seq, payload))
        self.events += 1
        self.fill(seq)

    def seal(self, rounds):
        with self.batch():
            for source, start, pos in self.db.execute(
                    "SELECT source,line_at,offset FROM cursors WHERE line_at < offset AND pending IS NOT NULL"):
                self.gap("unfinished_line", source, start, pos)
            if 2 * rounds < self.high:
                self.gap("above_expected", lo=2 * rounds + 1, hi=self.high)
            self.expect(2 * rounds)
            self.sealed = rounds

    def report_gaps(self):
        for lo, hi in self.db.execute("SELECT lo,hi FROM holes ORDER BY lo"):
            yield {"reason": "missing_sequence", "seq_from": lo, "seq_to": hi}
        for row in self.db.execute("SELECT * FROM gaps ORDER BY rowid"):
            yield dict(zip(("reason", "source", "byte_from", "byte_to", "seq_from", "seq_to"), row))

    def summary(self):
        missing = self.high - self.events
        ok = self.gaps == 0 and missing == 0
        return {"ok": ok, "complete": self.sealed is not None and ok, "sealed_rounds": self.sealed,
                "through": self.high, "events": self.events, "controls": self.controls,
                "replays": self.replays, "missing": missing, "gaps": self.gaps}
