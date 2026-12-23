"""Pin one trusted local CLI for a run. The digest identifies bytes, not source code."""

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import stat
import tempfile
from typing import BinaryIO, Iterator


BLOCK_SIZE = 1024 * 1024


class PinError(RuntimeError):
    """No complete, stable executable could be pinned."""


@dataclass(frozen=True)
class PinnedCli:
    path: Path
    size: int
    sha256: str


def _stamp(info: os.stat_result) -> tuple[int, ...]:
    # Reading can change atime. ctime also catches writes followed by restoring mtime.
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns)


def _blocks(reader: BinaryIO, size: int) -> Iterator[bytes]:
    # Never chase an append-only writer or accept a truncated binary.
    reader.seek(0)
    remaining = size
    while remaining:
        block = reader.read(min(BLOCK_SIZE, remaining))
        if not block:
            raise PinError("unexpected EOF while pinning CLI")
        remaining -= len(block)
        yield block
    if reader.read(1):
        raise PinError("file grew while pinning CLI")


def _digest(reader: BinaryIO, size: int) -> str:
    digest = hashlib.sha256()
    for block in _blocks(reader, size):
        digest.update(block)
    return digest.hexdigest()


def _open_source(path: str, flags: int) -> int:
    # A FIFO or symlink swapped in after lstat must not block or redirect the open.
    return os.open(path, flags | os.O_NONBLOCK | os.O_NOFOLLOW)


def _snapshot(source: Path, target: Path) -> PinnedCli:
    info = source.lstat()
    if not stat.S_ISREG(info.st_mode) or not info.st_size or not os.access(source, os.X_OK):
        raise PinError("expected a nonempty executable regular file")
    size = info.st_size
    initial = _stamp(info)
    with open(source, "rb", opener=_open_source) as reader:
        if _stamp(os.fstat(reader.fileno())) != initial:
            raise PinError("CLI changed during open")
        # A write ahead of the copy cursor could affect both the copy and a
        # subsequent source read. Establish the expected digest before writing.
        expected = _digest(reader, size)
        with target.open("xb") as writer:
            for block in _blocks(reader, size):
                writer.write(block)
        with target.open("rb") as replica:
            if _digest(replica, size) != expected:
                raise PinError("CLI copy fingerprint mismatch")
        if _digest(reader, size) != expected:
            raise PinError("CLI content changed during copy")
        # A rename leaves the open descriptor readable, but changes the path.
        if _stamp(os.fstat(reader.fileno())) != initial or _stamp(source.lstat()) != initial:
            raise PinError("CLI identity or metadata changed during copy")
    target.chmod(0o500)
    return PinnedCli(target, size, expected)


@contextmanager
def pinned_cli(source: str | Path, *, parent: Path | None = None) -> Iterator[PinnedCli]:
    """Use only the yielded path until context exit. No retry or shared-path fallback."""
    with tempfile.TemporaryDirectory(prefix="paseo-pin-", dir=parent) as directory:
        target = Path(directory).absolute() / "rust-paseo"
        yield _snapshot(Path(source).absolute(), target)
