#!/usr/bin/env python3
"""Serial offline regression against an already built paseo_tui. Never build it."""

import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import chdir
from pathlib import Path

sys.dont_write_bytecode = True  # keep the shared scripts/tui directory read-only
HERE = Path(__file__).resolve().parent
TUI = HERE.parent / "tui"
sys.path.insert(0, str(TUI))
from offline import SAMPLE, plain
from replay import LONG_COUNT, LONG_QUERY, QUERY, compare, replay
from terminal import check_pty


def pin_binary(tmp):
    # scripts/tui/verify.py:programs() can trigger a build. Use only its known
    # outputs and keep one private copy across all subprocesses in this run.
    common = subprocess.check_output(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=HERE, text=True)
    shared = Path(common.strip()).parent / "target/shared-dev/debug/examples"
    for directory in (TUI / ".cache", shared):
        binary = directory / "paseo_tui"
        if binary.is_file() and os.access(binary, os.X_OK):
            print(f"Using {binary} (no build)", flush=True)
            return shutil.copy2(binary, tmp / binary.name)
    raise FileNotFoundError(f"no prebuilt paseo_tui in {TUI / '.cache'} or {shared}")


def check_plain(tui, env, path, payload, window, count):
    queries = ("", QUERY, LONG_QUERY) if count == 33 else ("", QUERY)
    for query in queries:
        try:
            if query:
                actual = plain(tui, env, payload, "--replay", "--filter", query, "-")
            else:
                actual = plain(tui, env, b"", "--replay", path)
            compare(window.plain(query), actual)
        except AssertionError as exc:
            raise AssertionError(f"plain filter={query!r}: {exc}") from exc
    if count == 33:
        try:
            plain(tui, env, b"", "--replay", "--filter", LONG_QUERY + "x", path, error="invalid filter")
        except AssertionError as exc:
            raise AssertionError("expected invalid filter (65 characters) and exit 2") from exc
    if count == LONG_COUNT:
        try:
            plain(tui, env, payload + b" ", "--replay", error="input limit exceeded")
        except AssertionError as exc:
            raise AssertionError("expected input limit exceeded (8 MiB + 1 byte) and exit 2") from exc


def main():
    if not __debug__:
        raise SystemExit("assertions required; do not run with -O")
    sample = SAMPLE.read_bytes().splitlines()
    with tempfile.TemporaryDirectory(dir=HERE) as directory, chdir(directory):
        tmp = Path(directory)
        tui = pin_binary(tmp)
        home = tmp / "user"
        home.mkdir(mode=0o700)
        env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "TERM": "xterm-256color"}
        path = tmp / "replay.jsonl"
        for count in (31, 32, 33, LONG_COUNT):
            try:
                payload, window = replay(count, sample)
                path.write_bytes(payload)
                check_plain(tui, env, path, payload, window, count)
                screens, code = check_pty(tui, env, path, window, count)
                assert path.read_bytes() == payload and not any(home.iterdir()), "input or HOME changed"
            except (AssertionError, OSError, subprocess.SubprocessError) as exc:
                raise SystemExit(f"FAIL valid={count}: {exc}") from exc
            print(f"PASS valid={count} bytes={len(payload)} kept={len(window.frames)} {window.totals} "
                  f"plain+PTY screens={screens} exit={code} restored", flush=True)


if __name__ == "__main__":
    main()
