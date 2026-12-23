#!/usr/bin/env python3
"""Verify a caller-supplied rust-paseo without building it or contacting a daemon."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest

if __package__:
    from .pin import PinError, pinned_cli
    from .test_pin import PinTests
else:
    from pin import PinError, pinned_cli
    from test_pin import PinTests


def probe(binary: Path, home: Path, flag: str) -> str:
    paseo_home = home / ".paseo"
    env = {"HOME": str(home), "PASEO_HOME": str(paseo_home), "TMPDIR": str(home),
           "PATH": os.defpath, "LC_ALL": "C", "NO_COLOR": "1"}
    result = subprocess.run(
        [binary, "--home", paseo_home, flag], env=env, cwd=home, timeout=15,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    )
    if result.returncode:
        raise PinError(f"{flag} failed (exit={result.returncode})")
    return result.stdout.decode("utf-8", errors="replace").strip()


def verify_cli(source: Path) -> dict:
    with tempfile.TemporaryDirectory(prefix="paseo-pin-check-") as directory:
        root = Path(directory).absolute()
        home = root / "home"
        (home / ".paseo").mkdir(mode=0o700, parents=True)
        with pinned_cli(source, parent=root) as cli:
            version = probe(cli.path, home, "--version")
            if not re.fullmatch(r"rust-paseo \d+\.\d+\.\d+(?:[-+][\w.+-]+)?", version):
                raise PinError("unexpected rust-paseo --version output")
            help_text = probe(cli.path, home, "--help")
            if not all(marker in help_text for marker in ("Usage: rust-paseo", "--home", "--version")):
                raise PinError("unexpected rust-paseo --help output")
            # Only this disposable build output will be replaced, never the input.
            build = root / "build-output"
            shutil.copy(cli.path, build)

        with pinned_cli(build, parent=root) as fixed:
            if (fixed.size, fixed.sha256) != (cli.size, cli.sha256):
                raise PinError("temporary build did not match the verified binary")
            replacement = root / "replacement"
            replacement.write_bytes(b"not an executable")
            os.replace(replacement, build)
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = pool.map(lambda flag: probe(fixed.path, home, flag), ("--version", "--help"))
                if list(results) != [version, help_text]:
                    raise PinError("pinned CLI output changed after atomic replacement")
        build.unlink()
        if set(root.iterdir()) != {home}:
            raise PinError("private CLI directory was not removed")
    return {"version": version, "help": "ok", "parallel_after_replace": "ok",
            "bytes": cli.size, "sha256": cli.sha256,
            "scope": "binary bytes only; source revision not verified"}


def terminate(signum, _frame):
    # Let the active context managers remove the pin and the temporary HOME.
    raise SystemExit(128 + signum)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, terminate)
    try:
        report = verify_cli(args.cli)
    except (OSError, PinError, subprocess.TimeoutExpired) as error:
        print(f"artifact pin failed: {error}", file=sys.stderr)
        return 1
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(PinTests)
    result = unittest.TextTestRunner().run(suite)
    if not result.wasSuccessful() or not result.testsRun or result.skipped:
        return 1
    report["regression_tests"] = result.testsRun
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
