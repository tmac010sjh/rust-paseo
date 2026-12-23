#!/usr/bin/env python3
"""Collect one temporary chaos campaign. The SQLite ledger is also its checkpoint."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import stat
import time

from ledger import CollectionError, DB_NAME, MAX_ROUND, open_ledger


ACTIVE = "events.jsonl"
ROTATED = ACTIVE + ".1"
CHUNK = 64 * 1024
MAX_LINE = 16 * 1024


def check_file(info, private=False):
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1
            or (private and info.st_mode & 0o077)):
        raise CollectionError("unsafe_file")


@contextmanager
def locked_home(path, init):
    home = path.absolute()
    if (not home.is_relative_to("/tmp") or home == Path("/tmp") or ".paseo" in home.parts
            or home != home.resolve(strict=True)):
        raise CollectionError("unsafe_home")
    fd = os.open(home, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise CollectionError("unsafe_home")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise CollectionError("collector_busy") from None
        for suffix in ("", "-journal", "-wal", "-shm"):
            try:
                info = (home / (DB_NAME + suffix)).lstat()
            except FileNotFoundError:
                if not init and not suffix:
                    raise CollectionError("missing_checkpoint") from None
                continue
            if init:
                raise CollectionError("checkpoint_exists")
            check_file(info, private=True)
        yield home
    finally:
        os.close(fd)


def witness(fd, end, data=b""):
    """Check bounded head and tail windows. Verify overlaps with the just-read chunk."""
    head = min(256, end)
    tail = min(MAX_LINE, end - head)
    digest = hashlib.sha256()
    for at, size in ((0, head), (end - tail, tail)):
        if not size:
            continue
        part = os.pread(fd, size, at)
        if len(part) != size:
            return None
        start = end - len(data)
        overlap = max(at, start)
        if overlap < at + size and part[overlap - at:] != data[overlap - start:at + size - start]:
            return None
        digest.update(part)
    return digest.digest()


@dataclass
class Cursor:
    source: str
    offset: int = 0
    line_at: int = 0
    pending: bytes | None = b""  # NULL: skip the rest of an already reported oversized line
    witness: bytes = hashlib.sha256().digest()

    def validate(self):
        length = self.offset - self.line_at
        if (not 0 <= self.line_at <= self.offset or len(self.witness) != 32
                or (length > MAX_LINE and self.pending is not None)
                or (length <= MAX_LINE and (self.pending is None or len(self.pending) != length))):
            raise CollectionError("invalid_cursor")

    def save(self, ledger):
        ledger.db.execute("INSERT OR REPLACE INTO cursors VALUES (?,?,?,?,?)",
                          (self.source, self.offset, self.line_at, self.pending, self.witness))

    def abandon(self, ledger, reason):
        # The number of unread/lost bytes is unknown. Do not join a prefix to another generation.
        with ledger.batch():
            ledger.gap(reason, self.source, self.line_at)
            ledger.db.execute("DELETE FROM cursors WHERE source=?", (self.source,))

    def resume(self, ledger, fd, size):
        # The two witness windows cover the whole pending line, including one
        # spanning the boundary between head and tail. Check both in one read pass.
        if size < self.offset:
            self.abandon(ledger, "truncated")
            return None
        if witness(fd, self.offset, self.pending or b"") == self.witness:
            return self
        if self.pending:
            prefix = witness(fd, self.line_at)
            if prefix is not None and witness(fd, self.offset) == self.witness:
                # File still agrees with the saved digest. Only re-read this line;
                # replaying the whole prefix would duplicate unnumbered controls.
                cursor = Cursor(self.source, self.line_at, self.line_at, witness=prefix)
                with ledger.batch():
                    ledger.gap("partial_mismatch", self.source, self.line_at, self.offset)
                    cursor.save(ledger)
                return cursor
        self.abandon(ledger, "rewritten")
        return None

    def feed(self, ledger, data):
        i = 0
        while i < len(data):
            nl = data.find(b"\n", i)
            stop = nl if nl >= 0 else len(data)
            if self.pending is not None:
                if len(self.pending) + stop - i > MAX_LINE:
                    ledger.gap("oversized_line", self.source, self.line_at,
                               self.offset + nl + 1 if nl >= 0 else None)
                    self.pending = None
                else:
                    self.pending += data[i:stop]
            if nl < 0:
                break
            i = nl + 1
            end = self.offset + i
            if self.pending is not None:
                ledger.ingest(self.pending, self.source, self.line_at, end)
            self.pending = b""
            self.line_at = end
        self.offset += len(data)


def drain(ledger, fd, size, source, old, follow):
    if old:
        old = old.resume(ledger, fd, size)
    cursor = old or Cursor(source)
    if not old and size == 0:
        with ledger.batch():
            cursor.save(ledger)
    while cursor.offset < size:
        length = min(CHUNK, size - cursor.offset)
        chunk = os.pread(fd, length, cursor.offset)
        mark = witness(fd, cursor.offset + length, chunk)
        if len(chunk) != length or mark is None or witness(fd, cursor.offset) != cursor.witness:
            cursor.abandon(ledger, "changed_during_read")
            if not follow:
                raise CollectionError("unstable_snapshot_retry")
            return False
        with ledger.batch():
            cursor.feed(ledger, chunk)
            cursor.witness = mark
            cursor.save(ledger)
        if follow:  # Fairness: at most one batch per descriptor per pass.
            break
    return cursor.offset < size


def snapshot(home, ledger, follow):
    cursors = {}
    for row in ledger.db.execute("SELECT * FROM cursors LIMIT 3"):
        cursor = Cursor(*row)
        cursor.validate()
        cursors[cursor.source] = cursor
    if len(cursors) > 2:
        raise CollectionError("too_many_cursors")
    with ExitStack() as stack:
        files = {}
        # Open active first so rename-to-.1 mid-scan cannot hide the old inode.
        for name in (ACTIVE, ROTATED):
            try:
                fd = os.open(home / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except FileNotFoundError:
                continue
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            check_file(info)
            files[f"{info.st_dev}:{info.st_ino}"] = (fd, info.st_size)
        for lost in cursors.keys() - files.keys():
            cursors[lost].abandon(ledger, "source_lost")
        backlog = False
        for source, (fd, size) in reversed(files.items()):
            backlog |= drain(ledger, fd, size, source, cursors.get(source), follow)
        return backlog


def run(args):
    if args.seal is not None and not 0 <= args.seal <= MAX_ROUND:
        raise CollectionError("invalid_rounds")
    if args.gaps and args.init:
        raise CollectionError("unexpected_init")
    stop = False

    def request_stop(_signum, _frame):
        nonlocal stop
        stop = True

    if args.follow:
        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)
    with locked_home(args.home, args.init) as home, open_ledger(home, args.init) as ledger:
        if args.gaps:
            for gap in ledger.report_gaps():
                print(json.dumps(gap))
        elif ledger.sealed is not None:
            if args.seal != ledger.sealed:
                raise CollectionError("already_sealed")
        else:
            while not stop:
                backlog = snapshot(home, ledger, args.follow)
                if not args.follow:
                    break
                if not backlog:
                    time.sleep(0.05)
            if args.seal is not None:
                ledger.seal(args.seal)
        return ledger.summary()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, required=True, help="private campaign directory under /tmp")
    parser.add_argument("--init", action="store_true", help="require a new ledger")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--follow", action="store_true", help="poll until SIGTERM or SIGINT")
    mode.add_argument("--seal", type=int, metavar="N", help="final snapshot, expect N rounds")
    mode.add_argument("--gaps", action="store_true", help="only report saved gaps and totals as JSONL")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        result = run(args)
    except (CollectionError, OSError, sqlite3.Error, ValueError, TypeError, OverflowError) as exc:
        print(json.dumps({"ok": False, "error": str(exc) if isinstance(exc, CollectionError)
                          else type(exc).__name__}))
        return 2
    result["peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps(result))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
