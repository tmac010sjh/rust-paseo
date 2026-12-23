#!/usr/bin/env python3
"""Build once through the shared queue; run all checks outside the compile slot."""

import json
import os
import platform
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path

from interaction import exercise
from offline import SAMPLE, offline, plain

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


PROGRAMS = {"rust-paseo": "src/main.rs", "paseo_tui": "examples/paseo_tui/main.rs"}


def current(binary):
    """Reject stale .d files (e.g. a sibling cargo test replaced only the binary)."""
    try:
        built = binary.stat().st_mtime_ns
        dep = binary.with_suffix(".d")
        if dep.stat().st_mtime_ns < built:
            return False
        sources = [Path(s) for s in shlex.split(dep.read_text())[1:]]
        if ROOT / "crates/paseo-cli" / PROGRAMS[binary.name] not in sources:
            return False
        inputs = [*sources, ROOT / "Cargo.toml", ROOT / "Cargo.lock",
                  *(ROOT / "crates").glob("*/Cargo.toml"), *(ROOT / "vendor").glob("*/Cargo.toml")]
        return all(p.is_relative_to(ROOT) and p.stat().st_mtime_ns <= built for p in inputs)
    except FileNotFoundError:
        return False


def programs():
    cache = HERE / ".cache"
    pinned = tuple(cache / name for name in PROGRAMS)
    if all(map(current, pinned)):
        return pinned
    # The wrapper is host infrastructure, not tracked in isolated worktrees.
    common = subprocess.check_output(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=ROOT, text=True)
    shared = Path(common.strip()).parent
    target = shared / "target/shared-dev"
    debug = target / "debug"
    built = (debug / "rust-paseo", debug / "examples/paseo_tui")
    if not all(map(current, built)):
        env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL="1",
                   RUST_PASEO_ISOLATE_HEAVY_WORKTREES="0")
        subprocess.run([shared / "scripts/cargo-queued", "build", "--locked", "--offline", "-p",
                        "paseo-cli", "--bin", "rust-paseo", "--example", "paseo_tui"],
                       cwd=ROOT, env=env, check=True)

    # Subsequent queue users can replace debug/* while these tests are running.
    # Pin complete copies in the worktree. Never cache help or snapshot output.
    cache.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache) as directory:
        for binary, dest in zip(built, pinned):
            before = binary.stat()
            copy = Path(directory) / binary.name
            shutil.copy2(binary, copy)
            shutil.copy2(binary.with_suffix(".d"), copy.with_suffix(".d"))
            if not os.path.samestat(before, binary.stat()) or not current(copy):
                raise RuntimeError(f"shared {binary.name} does not match this worktree; retry")
            copy.replace(dest)
            copy.with_suffix(".d").replace(dest.with_suffix(".d"))
    return pinned


def real_reports(cli, tui, tmp, env):
    home = tmp / "isolated"
    home.mkdir(mode=0o700)

    def run(path, *args, code=0):
        p = subprocess.run([cli, "--home", path, *args, "--json"], env=env, cwd=tmp,
                           stdin=subprocess.DEVNULL, capture_output=True, timeout=8)
        assert p.returncode == code and not p.stderr, f"CLI {args} exit {p.returncode}"
        return p.stdout

    # Empty local home => no instance, so status takes the stopped/not_probed path.
    status = run(home, "status")
    assert json.loads(status)["connectedDaemon"] == "not_probed"
    assert plain(tui, env, status)[1:] == ["1/1 status", "localDaemon stopped", "connectedDaemon not_probed"]
    reports = []
    expected = ["Paseo frames=2 bad=0 dropped=0"]
    missing = tmp / "missing"
    for index, (path, code, result) in enumerate([(missing, 1, "error"), (home, 0, "ok")], 1):
        raw = run(path, "doctor", "--offline", code=code)
        report = json.loads(raw)
        assert report["ok"] == (code == 0)
        checks = {v["name"]: v["status"] for v in report["checks"]}
        assert checks["home"] == result and checks["daemon"] == checks["relay"] == "skipped"
        assert set(checks) == {"home", "processes", "disk", "providers", "daemon", "relay"}
        rows = [f"{name} {state}" for name, state in checks.items()]
        assert plain(tui, env, raw) == ["Paseo frames=1 bad=0 dropped=0", f"1/1 doctor {result}", *rows]
        reports.append(json.dumps(report).encode())
        expected.extend([f"{index}/2 doctor {result}", *rows])
    assert not missing.exists() and not list(home.iterdir())
    replay = b"\n".join(reports)
    assert plain(tui, env, replay, "--replay") == expected
    # Feed the real reports to the PTY too, following the session/status snapshots.
    sessions = json.loads(SAMPLE.read_bytes().splitlines()[0])
    sessions[-1].update(provider="\x1b[2JCANARY", token="CANARY")
    path = tmp / "session.jsonl"
    path.write_bytes(b"\n".join([json.dumps(sessions).encode(), json.dumps(json.loads(status)).encode(), replay]))
    return path


def main():
    if not __debug__:
        raise SystemExit("assertions required; do not run with -O")
    with tempfile.TemporaryDirectory(dir=HERE) as directory:
        tmp = Path(directory)
        cli, tui = programs()
        user = tmp / "user"
        user.mkdir(mode=0o700)
        env = {"HOME": str(user), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "TERM": "xterm-256color"}
        offline(tui, env)
        print("PASS offline snapshots, filters, replay, malformed input, bounds and redaction", flush=True)
        replay = real_reports(cli, tui, tmp, env)
        print("PASS worktree CLI status and doctor --offline --json (error -> ok)", flush=True)
        exercise(tui, replay, env)
        assert not list(user.iterdir())
        print(f"PASS PTY input, resize, exit and restoration ({platform.system()} {platform.machine()})")


if __name__ == "__main__":
    main()
