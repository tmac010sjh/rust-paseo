#!/usr/bin/env python3
"""Run isolated acceptance for bug-20261216-f17465 through the global Cargo queue."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
QUEUE = Path("/home/ubuntu/ws/project/rust-paseo/scripts/cargo-queued")
TARGET = Path("/home/ubuntu/ws/project/rust-paseo/target/wt-bug-20261216-f17465")
RESULTS = TARGET / "acceptance-results.json"
COMMANDS = [
    ("provider_startup_guardian", ["test", "-p", "paseo-daemon", "--test", "provider_startup", "--", "--nocapture"]),
    ("workspace_lib", ["test", "--workspace", "--lib"]),
    ("strict_clippy", ["clippy", "--workspace", "--all-targets", "--", "-D", "warnings"]),
    ("release_workspace", ["build", "--workspace", "--release"]),
]


def main() -> int:
    TARGET.mkdir(parents=True, exist_ok=True)
    results = []
    with tempfile.TemporaryDirectory(prefix="paseo-bug-f17465-home-") as temporary_home:
        env = os.environ.copy()
        rust_home = Path.home()
        env.setdefault("CARGO_HOME", str(rust_home / ".cargo"))
        env.setdefault("RUSTUP_HOME", str(rust_home / ".rustup"))
        env.update(
            HOME=temporary_home,
            PASEO_HOME=str(Path(temporary_home) / ".paseo"),
            CARGO_INCREMENTAL="0",
            CARGO_TARGET_DIR=str(TARGET),
        )
        for name, args in COMMANDS:
            started = datetime.now(timezone.utc).isoformat()
            log = TARGET / f"{name}.log"
            entry = {
                "name": name,
                "state": "running_or_queued",
                "started_at": started,
                "log": str(log),
            }
            results.append(entry)
            RESULTS.write_text(json.dumps({"results": results}, ensure_ascii=False, indent=2) + "\n")
            with log.open("w") as output:
                result = subprocess.run([str(QUEUE), *args], cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT)
            entry.update(
                state="passed" if result.returncode == 0 else "failed",
                exit_code=result.returncode,
                finished_at=datetime.now(timezone.utc).isoformat(),
            )
            RESULTS.write_text(json.dumps({"results": results}, ensure_ascii=False, indent=2) + "\n")
            if result.returncode:
                return result.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
