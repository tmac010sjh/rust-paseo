#!/usr/bin/env python3
"""Real CLI/daemon restart regression; uses isolated homes and loopback :0 only.

Run with --binary <rust-paseo>. The same test fails with the pre-fix 76fe03f
binary because ls exits before the replacement daemon starts. No provider or
external model is invoked, and no existing daemon is signalled.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import socket


def ready(process: subprocess.Popen, home: Path) -> dict:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError("isolated foreground daemon exited before readiness")
        try:
            record = json.loads((home / "paseo.pid").read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            record = {}
        if record.get("pid") == process.pid and isinstance(record.get("listen"), str):
            host, port = record["listen"].rsplit(":", 1)
            assert host == "127.0.0.1" and int(port) not in (0, 6767)
            return record
        time.sleep(0.01)
    raise AssertionError("isolated foreground daemon did not publish its endpoint")


def command(binary: Path, home: Path, *args: str) -> list[str]:
    return [str(binary), "--home", str(home), *args]


def failure_code(output: bytes) -> str:
    try:
        return json.loads(output)["error"]["code"]
    except (ValueError, KeyError, TypeError):
        return "invalid_error_output"


def scenario(binary: Path, root: Path, expected_failure_code: str | None) -> None:
    with tempfile.TemporaryDirectory(prefix="restart-", dir=root) as directory:
        home = Path(directory)
        # Exclude the user's provider binaries, credentials and Paseo selectors.
        env = {"HOME": str(home), "TMPDIR": str(home), "PATH": "/usr/bin:/bin"}
        children: list[subprocess.Popen] = []

        def start_daemon() -> subprocess.Popen:
            daemon = subprocess.Popen(
                command(binary, home, "daemon", "start", "--foreground", "--listen", "127.0.0.1:0", "--json"),
                cwd=home, env=env, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            children.append(daemon)
            return daemon

        try:
            original = start_daemon()
            old_record = ready(original, home)
            # Only kill the child created above. SIGKILL leaves the real stale
            # ownership record behind, as in an unexpected daemon exit.
            original.kill()
            original.wait(timeout=5)
            assert json.loads((home / "paseo.pid").read_text()) == old_record
            listing = subprocess.Popen(
                command(binary, home, "ls", "-g", "--json"), cwd=home, env=env,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            children.append(listing)
            time.sleep(0.25)
            if listing.poll() is not None:
                _, error = listing.communicate(timeout=5)
                code = failure_code(error)
                if expected_failure_code == code and listing.returncode == 1:
                    return
                raise AssertionError(
                    f"ls exited before daemon restart: rc={listing.returncode}, code={code}"
                )
            reservation = socket.socket()
            try:
                reservation.bind(("127.0.0.1", int(old_record["listen"].rsplit(":", 1)[1])))
                replacement = start_daemon()
                new_record = ready(replacement, home)
            finally:
                reservation.close()
            assert old_record["listen"] != new_record["listen"], "replacement must use a new endpoint"
            output, error = listing.communicate(timeout=10)
            if expected_failure_code is not None:
                raise AssertionError(
                    f"expected old behavior {expected_failure_code}, but ls recovered successfully"
                )
            assert listing.returncode == 0, f"ls failed after restart: {failure_code(error)}"
            assert json.loads(output) == [], "ls did not return the isolated daemon's empty directory"
        finally:
            # Never use a PID from the filesystem for cleanup.
            for process in reversed(children):
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
                if process.stdout is not None:
                    process.stdout.close()
                if process.stderr is not None:
                    process.stderr.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--expect-failure-code")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be positive")
    binary = args.binary.resolve(strict=True)
    root = Path(__file__).resolve().parents[1] / "target" / "startup-recovery-e2e"
    root.mkdir(parents=True, exist_ok=True)
    for _ in range(args.repeat):
        scenario(binary, root, args.expect_failure_code)
    print(json.dumps({
        "case": "real_cli_daemon_restart",
        "status": "passed",
        "iterations": args.repeat,
        "expected_failure_code": args.expect_failure_code,
    }))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (AssertionError, subprocess.TimeoutExpired) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
