#!/usr/bin/env python3
"""Portable FIFO and split-test driver for offline qualification.

Always isolate the fixture queue. Host cleanup, offload, and service
configuration are deliberately absent from this driver.
"""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

if __package__:
    from .cargo_daily import MANUAL_TEST, daily_args
else:
    from cargo_daily import MANUAL_TEST, daily_args

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_QUEUE_DIR = REPO_ROOT / "target" / ".compile-queue"
DEFAULT_SHARED_DEV_TARGET = REPO_ROOT / "target" / "shared-dev"
DEFAULT_SHARED_RELEASE_TARGET = REPO_ROOT / "target" / "shared-release"

PASSTHROUGH_SUBCOMMANDS = frozenset(
    {
        "fmt",
        "metadata",
        "tree",
        "locate-project",
        "pkgid",
        "read-manifest",
        "verify-project",
        "version",
        "help",
        "login",
        "logout",
        "search",
        "info",
        "owner",
        "yank",
        "fetch",
        "update",
        "generate-lockfile",
        "vendor",
    }
)

# Only subcommands that compile/link/run heavy Rust targets should contend for a compile slot.
# Unknown or lightweight subcommands (e.g. accidental `cargo status`) pass straight through.
QUEUED_SUBCOMMANDS = frozenset(
    {
        "build",
        "b",
        "check",
        "c",
        "test",
        "t",
        "clippy",
        "bench",
        "doc",
        "run",
        "r",
        "rustc",
        "rustdoc",
        "install",
        "tarpaulin",
        "llvm-cov",
        "nextest",
        "miri",
        "expand",
    }
)


def _now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        raw = stat_path.read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        # On Linux with /proc mounted, missing /proc/<pid>/stat means the process vanished.
        return not Path("/proc/self/stat").exists()
    except OSError:
        return True
    rparen = raw.rfind(")")
    if rparen >= 0:
        rest = raw[rparen + 1 :].lstrip()
        if rest and rest[0] in ("Z", "X", "x"):
            return False
    return True


def _path_is_within(child: Path, parent: Path) -> bool:
    try:
        c = child.resolve(strict=False)
        p = parent.resolve(strict=False)
        return c == p or p in c.parents
    except OSError:
        return False


def _is_dev_shm(path_str: str) -> bool:
    if not path_str:
        return False
    raw = os.path.normpath(os.path.abspath(os.path.expanduser(path_str)))
    return raw == "/dev/shm" or raw.startswith("/dev/shm/")


def _extract_cargo_subcommand(args: Sequence[str]) -> str:
    idx = 0
    while idx < len(args):
        tok = args[idx]
        if tok in ("-V", "--version", "-h", "--help"):
            return "help"
        if tok.startswith("+"):
            idx += 1
            continue
        if tok in ("-C", "--manifest-path", "--target-dir", "--config", "--color"):
            idx += 2
            continue
        if tok.startswith("-"):
            idx += 1
            continue
        return tok
    return ""


def _cargo_option(args: Sequence[str], name: str) -> str:
    for idx, tok in enumerate(args):
        if tok == "--":
            break
        if tok == name and idx + 1 < len(args):
            return args[idx + 1]
        if tok.startswith(name + "="):
            return tok.split("=", 1)[1]
    return ""


def _profile_dir(args: Sequence[str]) -> str:
    profile = _cargo_option(args, "--profile")
    if not profile:
        flags = args[:args.index("--")] if "--" in args else args
        if "--release" in flags or "-r" in flags or _extract_cargo_subcommand(flags) == "bench":
            return "release"
        return "debug"
    return {"dev": "debug", "test": "debug", "bench": "release"}.get(profile, profile)


def _is_release_invocation(args: Sequence[str]) -> bool:
    return _profile_dir(args) == "release"


def _has_explicit_jobs(args: Sequence[str]) -> bool:
    for tok in args:
        if tok in ("-j", "--jobs") or tok.startswith("--jobs="):
            return True
        if tok.startswith("-j") and len(tok) > 2 and tok[2:].isdigit():
            return True
    return False


def _has_explicit_target_flag(args: Sequence[str]) -> bool:
    for tok in args:
        if tok == "--target" or tok.startswith("--target="):
            return True
    return False


def _extract_manifest_path(args: Sequence[str]) -> Path | None:
    for idx, tok in enumerate(args):
        if tok == "--manifest-path" and idx + 1 < len(args):
            return Path(args[idx + 1]).expanduser()
        if tok.startswith("--manifest-path="):
            return Path(tok.split("=", 1)[1]).expanduser()
    return None


def is_in_managed_repo(cwd: Path, args: Sequence[str], repo_root: Path = REPO_ROOT) -> bool:
    if _path_is_within(cwd, repo_root):
        return True
    manifest = _extract_manifest_path(args)
    if manifest is not None:
        mpath = manifest if manifest.is_absolute() else (cwd / manifest)
        if _path_is_within(mpath, repo_root):
            return True
    return False


def _is_isolated_swarm_target(env: dict[str, str], cwd: Path) -> bool:
    """Allow an explicitly isolated swarm cache to compile outside the global queue."""
    marker = " ".join((env.get("SWARM_WORKTREE") or "", str(cwd)))
    if "__swarm_" not in marker and "-swarm-" not in marker:
        return False

    target = (env.get("CARGO_TARGET_DIR") or "").strip()
    slot_target = (env.get("SWARM_SLOT_TARGET_DIR") or "").strip()
    if not target or not slot_target or _is_dev_shm(target) or _is_dev_shm(slot_target):
        return False
    try:
        return Path(target).resolve(strict=False) == Path(slot_target).resolve(strict=False)
    except OSError:
        return False


def resolve_real_cargo(env: dict[str, str], self_paths: set[Path] | None = None) -> str:
    explicit = (env.get("RUST_PASEO_REAL_CARGO") or "").strip()
    if explicit and os.path.isfile(explicit) and os.access(explicit, os.X_OK):
        return explicit

    excluded = {Path(__file__).resolve()}
    if self_paths:
        for p in self_paths:
            try:
                excluded.add(p.resolve())
            except OSError:
                excluded.add(p)

    # Search PATH skipping any shim pointing back to cargo_queue.py
    for entry in (env.get("PATH") or "").split(os.pathsep):
        if not entry:
            continue
        cand = Path(entry) / "cargo"
        if not (cand.is_file() and os.access(cand, os.X_OK)):
            continue
        try:
            resolved = cand.resolve()
        except OSError:
            resolved = cand
        if resolved in excluded:
            continue
        # Skip shim directory by name/marker to be doubly safe.
        if "build-queue" in str(cand.parent):
            continue
        return str(cand)

    for fallback in (
        Path.home() / ".cargo" / "bin" / "cargo",
        Path("/usr/bin/cargo"),
    ):
        if fallback.is_file() and os.access(fallback, os.X_OK):
            return str(fallback)

    raise FileNotFoundError("Unable to locate real cargo binary")


HEAVY_WORKTREE_PREFIXES = ("rp-", "feat-", "cov-", "perf-", "merge-")


def _is_heavy_worktree(worktree: str) -> bool:
    wt = (worktree or "").strip()
    if not wt or "__swarm_" in wt or "-swarm-" in wt:
        return False
    return wt.startswith(HEAVY_WORKTREE_PREFIXES)


def build_child_env(
    base_env: dict[str, str],
    args: Sequence[str],
    *,
    repo_root: Path = REPO_ROOT,
    nproc: int | None = None,
    mold_path: str | None = None,
    worktree: str = "",
) -> dict[str, str]:
    env = dict(base_env)
    env["RUST_PASEO_QUEUE_ACTIVE"] = "1"
    is_release = _is_release_invocation(args)

    # Guard against /dev/shm target directories.
    existing_target = (env.get("CARGO_TARGET_DIR") or "").strip()
    if existing_target and _is_dev_shm(existing_target):
        raise ValueError(f"CARGO_TARGET_DIR must not point to /dev/shm: {existing_target}")

    # Tiered incremental & debuginfo policy:
    # - dev/check/test -> incremental=1, default line-tables-only debuginfo
    #   (keeps file:line backtraces while cutting target bloat by 60-85% even in
    #   older worktrees that have not yet rebased Cargo.toml);
    # - release -> incremental=0.
    if is_release:
        if "CARGO_INCREMENTAL" not in env:
            env["CARGO_INCREMENTAL"] = "0"
    else:
        if "CARGO_INCREMENTAL" not in env:
            env["CARGO_INCREMENTAL"] = "1"
        if "CARGO_PROFILE_DEV_DEBUG" not in env:
            env["CARGO_PROFILE_DEV_DEBUG"] = "line-tables-only"
        if "CARGO_PROFILE_TEST_DEBUG" not in env:
            env["CARGO_PROFILE_TEST_DEBUG"] = "line-tables-only"

    # Target directory routing:
    # - Long-lived heavy worktrees (rp-/feat-/cov-/perf-/merge-, excluding ephemeral swarm)
    #   get an isolated incremental disk cache (`target/wt-<worktree>`) when caller leaves
    #   CARGO_TARGET_DIR unset or points to shared-dev, eliminating cross-branch fingerprint
    #   thrashing (PRD §25). Short-lived `bug-*` and swarm workers keep `target/shared-dev`.
    shared_dev_dir = (
        Path(env["RUST_PASEO_SHARED_DEV_TARGET"])
        if env.get("RUST_PASEO_SHARED_DEV_TARGET")
        else (repo_root / "target" / "shared-dev")
    )
    isolate_heavy = (env.get("RUST_PASEO_ISOLATE_HEAVY_WORKTREES") or "1").strip().lower() not in (
        "0",
        "false",
        "no",
    )
    existing_is_shared_dev = False
    if existing_target:
        try:
            existing_is_shared_dev = Path(existing_target).resolve(strict=False) == shared_dev_dir.resolve(
                strict=False
            )
        except OSError:
            existing_is_shared_dev = False

    if not _cargo_option(args, "--target-dir"):
        if (
            not is_release
            and isolate_heavy
            and _is_heavy_worktree(worktree)
            and (not existing_target or existing_is_shared_dev)
        ):
            isolated_dir = repo_root / "target" / f"wt-{worktree}"
            if _is_dev_shm(str(isolated_dir)):
                raise ValueError(f"Isolated target dir must not point to /dev/shm: {isolated_dir}")
            env["CARGO_TARGET_DIR"] = str(isolated_dir)
        elif not existing_target:
            shared_dir = (
                Path(env["RUST_PASEO_SHARED_RELEASE_TARGET"])
                if is_release and env.get("RUST_PASEO_SHARED_RELEASE_TARGET")
                else ((repo_root / "target" / "shared-release") if is_release else shared_dev_dir)
            )
            if _is_dev_shm(str(shared_dir)):
                raise ValueError(f"Shared target dir must not point to /dev/shm: {shared_dir}")
            env["CARGO_TARGET_DIR"] = str(shared_dir)

    # Cap parallel rustc jobs so 1 core remains responsive for daemon/SSH/Web.
    if not _has_explicit_jobs(args):
        cpus = nproc if nproc is not None else (os.cpu_count() or 4)
        default_jobs = max(1, min(3, cpus - 1)) if cpus > 1 else 1
        raw_cap = (env.get("RUST_PASEO_BUILD_JOBS") or "").strip()
        try:
            cap = max(1, int(raw_cap)) if raw_cap else default_jobs
        except ValueError:
            cap = default_jobs
        cur_jobs = (env.get("CARGO_BUILD_JOBS") or "").strip()
        if not cur_jobs:
            env["CARGO_BUILD_JOBS"] = str(cap)
        else:
            try:
                if int(cur_jobs) > cap:
                    env["CARGO_BUILD_JOBS"] = str(cap)
            except ValueError:
                env["CARGO_BUILD_JOBS"] = str(cap)

    # Optional mold linker acceleration for native dev/test builds.
    use_mold = (env.get("RUST_PASEO_USE_MOLD") or "1").strip().lower() not in ("0", "false", "no")
    if (
        use_mold
        and not is_release
        and not _has_explicit_target_flag(args)
        and not (env.get("RUSTFLAGS") or "").strip()
    ):
        found_mold = mold_path if mold_path is not None else shutil.which("mold")
        if found_mold:
            env["RUSTFLAGS"] = "-C link-arg=-fuse-ld=mold"

    return env


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _read_records(directory: Path) -> list[dict[str, Any]]:
    if not directory.is_dir():
        return []
    out: list[dict[str, Any]] = []
    for p in sorted(directory.glob("*.json")):
        try:
            rec = json.loads(p.read_text(encoding="utf-8"))
            if not isinstance(rec, dict):
                continue
            pid = int(rec.get("pid") or 0)
            rec["pid"] = pid
            for key in ("priority", "slot", "slots"):
                if key in rec:
                    rec[key] = int(rec[key])
            for key in ("enqueued_ts", "started_ts", "waited_sec"):
                if key in rec:
                    rec[key] = float(rec[key])
        except (OSError, ValueError, TypeError, OverflowError):
            continue
        if not _pid_alive(pid):
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass
            continue
        out.append(rec)
    return out


def _resolve_priority(env: dict[str, str], worktree: str = "") -> tuple[int, str]:
    raw = (env.get("CARGO_QUEUE_PRIORITY") or "").strip().lower()
    if raw in ("verify", "high", "urgent", "0"):
        return 0, "verify"
    if raw in ("low", "swarm", "background", "2"):
        return 2, "low"
    if raw in ("normal", "1"):
        return 1, "normal"
    if (env.get("AGENT_SWARM_VERIFY") or "").strip() == "1":
        return 0, "verify"
    if "__swarm_" in worktree or "-swarm-" in worktree:
        return 2, "low"
    return 1, "normal"


AGING_SEC = 300
PRIORITIES = ("verify", "normal", "low")


def _queue_slots(queue_dir: Path, env: dict[str, str]) -> int:
    try:
        return max(1, int(env.get("RUST_PASEO_COMPILE_SLOTS") or "1"))
    except ValueError:
        return 1


@contextmanager
def _dispatch_lock(queue_dir: Path) -> Iterator[None]:
    # Unlike slot locks, this lock covers ONLY metadata and non-blocking admission.
    with (queue_dir / "dispatch.lock").open("a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        yield


def _blocked_by(rec: dict[str, Any], active: list[dict[str, Any]]) -> str:
    for holder in active:
        if rec.get("worktree") and rec["worktree"] == holder.get("worktree"):
            return "worktree"
        if rec.get("release") and holder.get("release"):
            return "release"
        if rec.get("target_dir") and rec["target_dir"] == holder.get("target_dir"):
            profile = holder.get("profile_dir", "release" if holder.get("release") else "debug")
            if rec.get("profile_dir", "release" if rec.get("release") else "debug") == profile:
                return "target"
    return ""


def _queue_state(queue_dir: Path, slots: int, *, publish: bool = False) -> dict[str, Any]:
    """Build one scheduling view under dispatch.lock. Each worktree gets one ticket."""
    now = time.time()
    active = _read_records(queue_dir / "active")
    active_pids = {r["pid"] for r in active}
    for rec in active:
        rec["legacy"] = "slots" not in rec
        rec["running_sec"] = round(max(0, now - rec.get("started_ts", now)), 2)
        slots = max(slots, rec.get("slot", 0) + 1, rec.get("slots", 1))

    queued = _read_records(queue_dir / "waiters")
    local = _read_records(queue_dir / "pending")
    local_pids = {r["pid"] for r in local}
    requests = [r for r in queued + local if r["pid"] not in active_pids]
    # Old wrappers sort waiters/*.json without aging. Let those already queued
    # drain before exposing new tickets to them; otherwise both can wait for each other.
    draining = any("slots" not in r for r in queued)
    for rec in requests:
        slots = max(slots, rec.get("slots", 1))
        age = max(0, now - rec.get("enqueued_ts", now))
        rec["waiting_sec"] = round(age, 2)
        rec["legacy"] = "slots" not in rec
        steps = 0 if rec["legacy"] else int(age // AGING_SEC)
        level = max(0, min(2, rec.get("priority", 1)) - steps)
        rec["effective_priority"] = level
        rec["effective_priority_label"] = PRIORITIES[level]
        rec["blocked_by"] = "" if rec["legacy"] else _blocked_by(rec, active)

    # An unavailable Release or a Cargo target lock must not block unrelated work,
    # including a different command from that same worktree.
    requests.sort(key=lambda r: (
        bool(r["blocked_by"]), r["effective_priority"], r.get("enqueued_ts", 0), r["pid"]
    ))
    waiters, pending = [], []
    seen = set()
    for rec in requests:
        task = rec.get("worktree")
        if draining and "slots" in rec:
            rec["blocked_by"] = "legacy"
            pending.append(rec)
        elif not rec["legacy"] and task and task in seen:
            rec["blocked_by"] = "pending"
            pending.append(rec)
        else:
            seen.add(task)
            waiters.append(rec)

    if publish:
        # Pre-upgrade processes only understand waiters/<pid>.json. Never move theirs.
        for group, src, dst in ((pending, "waiters", "pending"), (waiters, "pending", "waiters")):
            for rec in group:
                if "slots" not in rec or (rec["pid"] in local_pids) != (src == "pending"):
                    continue
                name = f"{rec['pid']}.json"
                (queue_dir / dst).mkdir(exist_ok=True)
                os.replace(queue_dir / src / name, queue_dir / dst / name)

    return {
        "queue_dir": str(queue_dir),
        "slots": max(1, slots),
        "active_count": len(active),
        "waiting_count": len(waiters),
        "pending_count": len(pending),
        "active": active,
        "waiters": waiters,
        "pending": pending,
    }


def get_queue_status(queue_dir: Path = DEFAULT_QUEUE_DIR, slots: int | None = None) -> dict[str, Any]:
    if slots is None:
        slots = _queue_slots(queue_dir, dict(os.environ))
    if not queue_dir.is_dir():
        return _queue_state(queue_dir, slots)
    with _dispatch_lock(queue_dir):
        return _queue_state(queue_dir, slots)


def _second_pool(
    shared: Path, meta: dict[str, Any], args: list[str], slots: int, env: dict[str, str],
) -> Path | None:
    # Only redirect ordinary checks/tests. Path-sensitive builds and --no-run
    # callers may open artifacts directly using the original CARGO_TARGET_DIR.
    if (
        slots < 2 or env.get("RUST_PASEO_DEV_POOLS", "2") != "2"
        or not meta["worktree"].startswith("bug-")
        or "__swarm_" in meta["worktree"] or "-swarm-" in meta["worktree"]
        or meta["profile_dir"] != "debug" or meta["subcommand"] not in ("test", "t", "check", "c", "clippy")
        or _cargo_option(args, "--target-dir") or _cargo_option(args, "--message-format")
        or "--no-run" in args or env.get("CARGO_BUILD_BUILD_DIR") or _extract_manifest_path(args)
        or shared.name != "shared-dev" or str(shared) != meta["target_dir"]
    ):
        return None
    other = shared.with_name("shared-dev-b")
    try:
        # Never follow a redirected pool or create extra caches under disk pressure.
        if other.is_symlink() or other.resolve() != other:
            return None
        if other.exists() and not other.is_dir():
            return None
        disk = shutil.disk_usage(shared.parent if shared.parent.exists() else shared.parent.parent)
        if disk.free < 20 * 2**30 or disk.used >= 0.75 * (disk.used + disk.free):
            return None
    except (OSError, RuntimeError):
        return None
    return other


def _assign_pool(queue_dir: Path, meta: dict[str, Any], second: Path) -> None:
    """Under dispatch.lock: pin a task to the less busy cache on first use."""
    pools = [meta["target_dir"], str(second)]
    path = queue_dir / "pool-affinity.json"
    try:
        affinity = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(affinity, dict):
            affinity = {}
    except (OSError, ValueError):
        affinity = {}
    task = meta["worktree"]
    target = affinity.pop(task, None)
    if target not in pools:
        load = dict.fromkeys(pools, 0)
        for group in ("active", "waiters", "pending"):
            for record in _read_records(queue_dir / group):
                current = record.get("target_dir")
                if current in load and not record.get("release"):
                    load[current] += 1
        target = min(pools, key=load.get)
    affinity[task] = target
    _write_json_atomic(path, dict(list(affinity.items())[-256:]))
    meta["target_dir"] = target
    meta["pool"] = "A" if target == pools[0] else "B"


def _acquire_slot(
    queue_dir: Path,
    slots: int,
    quiet: bool,
    meta: dict[str, Any],
    *,
    second_pool: Path | None = None,
    first_notice_sec: float = 2.0,
    heartbeat_sec: float = 60.0,
) -> tuple[int, Any, float]:
    queue_dir.mkdir(parents=True, exist_ok=True)
    my_pid = os.getpid()
    waiter_file = queue_dir / "waiters" / f"{my_pid}.json"
    pending_file = queue_dir / "pending" / waiter_file.name
    t0 = time.monotonic()
    next_notice_at = max(0.05, float(first_notice_sec))
    hb_interval = max(0.1, float(heartbeat_sec))
    with _dispatch_lock(queue_dir):
        if second_pool is not None:
            _assign_pool(queue_dir, meta, second_pool)
        _write_json_atomic(pending_file, {**meta, "slots": slots})
    try:
        while True:
            with _dispatch_lock(queue_dir):
                st = _queue_state(queue_dir, slots, publish=True)
                waiters = st["waiters"]
                first = waiters[0] if waiters else None
                # Only the first eligible PID may take a slot, even on multi-slot hosts.
                # Publish active before the next contender can inspect the queue.
                if first and first["pid"] == my_pid and not first["blocked_by"]:
                    for slot in range(slots):
                        fh = (queue_dir / f"slot-{slot}.lock").open("a")
                        try:
                            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            fh.close()
                            continue
                        try:
                            waited = time.monotonic() - t0
                            record = dict(
                                first, slot=slot, waited_sec=round(waited, 2),
                                started_at=_now_iso(), started_ts=time.time(),
                            )
                            waiter_file.unlink(missing_ok=True)
                            _write_json_atomic(queue_dir / "active" / f"slot-{slot}.json", record)
                            return slot, fh, waited
                        except BaseException:
                            fh.close()
                            raise

            elapsed = time.monotonic() - t0
            if not quiet and elapsed >= next_notice_at:
                next_notice_at = elapsed + hb_interval
                holders = ", ".join(
                    f"pid={a.get('pid')}({a.get('worktree')}:{a.get('subcommand')})"
                    for a in st["active"]
                ) or "busy"
                rank = next((i for i, r in enumerate(waiters, 1) if r["pid"] == my_pid), None)
                pos = f"{rank}/{len(waiters)}" if rank else "任务内等待"
                mine = next(r for r in waiters + st["pending"] if r["pid"] == my_pid)
                print(
                    f"[compile-queue] 等待编译槽位（slots={st['slots']}，优先级={mine['effective_priority_label']}，"
                    f"队位={pos}，原因={mine['blocked_by'] or 'slot'}，已等={elapsed:.0f}s，当前占用: {holders}）...",
                    file=sys.stderr,
                    flush=True,
                )
            time.sleep(0.08 if first and first["pid"] == my_pid else 0.2)
    except BaseException:
        with _dispatch_lock(queue_dir):
            waiter_file.unlink(missing_ok=True)
            pending_file.unlink(missing_ok=True)
        raise


CARGO_VALUE_FLAGS = frozenset(
    {
        "-C",
        "--manifest-path",
        "--target-dir",
        "--config",
        "--color",
        "-p",
        "--package",
        "--exclude",
        "--bin",
        "--example",
        "--test",
        "--bench",
        "-j",
        "--jobs",
        "--features",
        "-F",
        "--target",
        "--profile",
        "--timings",
        "--lockfile-path",
    }
)

SPLIT_TEST_TARGET_FLAGS = frozenset(
    {"--lib", "--tests", "--test", "--bins", "--bin", "--examples", "--example"}
)


def _has_rust_doctests(run_cwd: Path, build_args: Sequence[str]) -> bool:
    """Return True if targeted Rust source files appear to contain doc-test code fences."""
    pkgs: list[str] = []
    idx = 0
    while idx < len(build_args):
        tok = build_args[idx]
        if tok in ("-p", "--package") and idx + 1 < len(build_args):
            pkgs.append(build_args[idx + 1])
            idx += 2
            continue
        if tok.startswith("--package="):
            pkgs.append(tok.split("=", 1)[1])
        idx += 1

    search_roots: list[Path] = []
    crates_dir = run_cwd / "crates"
    if pkgs and crates_dir.is_dir():
        for pkg in pkgs:
            cand = crates_dir / pkg / "src"
            if cand.is_dir():
                search_roots.append(cand)
            else:
                # Package directory name might differ from crate name; fall back to scanning all crates.
                search_roots = [crates_dir]
                break
    else:
        if crates_dir.is_dir():
            search_roots.append(crates_dir)
        if (run_cwd / "src").is_dir():
            search_roots.append(run_cwd / "src")

    for root in search_roots:
        try:
            for rs_file in root.rglob("*.rs"):
                # Only library/source trees have rustdoc doctests (skip tests/ examples/ benches/).
                if "src" not in rs_file.relative_to(run_cwd).parts:
                    continue
                text = rs_file.read_text(encoding="utf-8", errors="ignore")
                if "```" not in text:
                    continue
                for line in text.splitlines():
                    stripped = line.lstrip()
                    if (stripped.startswith("///") or stripped.startswith("//!")) and "```" in stripped:
                        return True
        except OSError:
            return True
    return False


def _parse_splittable_cargo_test(
    cargo_args: Sequence[str],
    subcmd: str,
    env: dict[str, str],
) -> tuple[list[str], list[str], list[str], bool, bool] | None:
    """If `cargo test` can be split into queued `--no-run` compilation and unlocked
    test-binary execution, return (build_args, test_filters, test_binary_args,
    no_fail_fast, has_explicit_target)."""
    if subcmd not in ("test", "t"):
        return None
    if (env.get("RUST_PASEO_SPLIT_TEST") or "1").strip().lower() in ("0", "false", "no"):
        return None

    try:
        sep_idx = list(cargo_args).index("--")
        before_sep = list(cargo_args[:sep_idx])
        after_sep = list(cargo_args[sep_idx + 1 :])
    except ValueError:
        before_sep = list(cargo_args)
        after_sep = []

    has_explicit_target = False
    no_fail_fast = False
    build_args: list[str] = []
    test_filters: list[str] = []
    seen_subcmd = False
    idx = 0
    while idx < len(before_sep):
        tok = before_sep[idx]
        if tok in ("--no-run", "--doc", "--list", "-h", "--help", "--message-format") or tok.startswith(
            "--message-format="
        ):
            return None
        if tok == "--no-fail-fast":
            no_fail_fast = True
        if tok in SPLIT_TEST_TARGET_FLAGS or tok.startswith(("--test=", "--bin=", "--example=")):
            has_explicit_target = True

        if not seen_subcmd:
            build_args.append(tok)
            if tok in ("-C", "--manifest-path", "--target-dir", "--config", "--color") and idx + 1 < len(before_sep):
                idx += 1
                build_args.append(before_sep[idx])
            elif not tok.startswith("-") and not tok.startswith("+"):
                seen_subcmd = True
            idx += 1
            continue

        if tok in CARGO_VALUE_FLAGS:
            build_args.append(tok)
            if idx + 1 < len(before_sep):
                idx += 1
                build_args.append(before_sep[idx])
        elif tok.startswith("-"):
            build_args.append(tok)
        else:
            test_filters.append(tok)
        idx += 1

    return build_args, test_filters, after_sep, no_fail_fast, has_explicit_target


def _acquire_test_slot(queue_dir: Path, test_slots: int) -> tuple[int, Any]:
    """Acquire one of `test_slots` lightweight test-execution locks (separate from compile slot)."""
    queue_dir.mkdir(parents=True, exist_ok=True)
    slots = max(1, int(test_slots))
    slot_files: list[Any] = []
    try:
        for slot in range(slots):
            fh = open(queue_dir / f"test-slot-{slot}.lock", "a+", encoding="utf-8")
            slot_files.append(fh)
        while True:
            for slot, fh in enumerate(slot_files):
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    for other_idx, other_fh in enumerate(slot_files):
                        if other_idx != slot:
                            other_fh.close()
                    return slot, fh
                except BlockingIOError:
                    continue
            time.sleep(0.1)
    except BaseException:
        for fh in slot_files:
            try:
                fh.close()
            except OSError:
                pass
        raise


def _stop_child_group(child: subprocess.Popen[Any] | None) -> None:
    """An interrupted wait must not leave Cargo, rustc or test descendants running."""
    if child is None:
        return
    if child.stdout is not None:
        child.stdout.close()
    if child.returncode is None:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait()


def _run_test_binaries(
    executables: list[tuple[str, str]],
    test_filters: list[str],
    after_sep: list[str],
    *,
    no_fail_fast: bool,
    run_cwd: Path,
    child_env: dict[str, str],
    queue_dir: Path,
    test_slots: int,
    quiet: bool,
    supervised: bool = False,
) -> int:
    """Run compiled test binaries outside the compile slot under a separate test slot."""
    if not executables:
        return 0
    _tslot, test_lock_fh = _acquire_test_slot(queue_dir, test_slots)
    cur_child: subprocess.Popen[bytes] | None = None

    def _forward_test_sig(signum: int, _frame: Any) -> None:
        if cur_child is not None and cur_child.poll() is None:
            try:
                os.killpg(cur_child.pid, signum)
            except OSError:
                try:
                    cur_child.send_signal(signum)
                except OSError:
                    pass

    is_main_thread = not supervised and threading.current_thread() is threading.main_thread()
    prev_sigint = signal.getsignal(signal.SIGINT) if is_main_thread else None
    prev_sigterm = signal.getsignal(signal.SIGTERM) if is_main_thread else None
    first_fail = 0
    target_dir_fd: int | None = None
    target_dir_str = (child_env.get("CARGO_TARGET_DIR") or "").strip()
    if target_dir_str:
        try:
            if Path(target_dir_str).is_dir():
                target_dir_fd = os.open(target_dir_str, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except OSError:
            target_dir_fd = None
    try:
        if is_main_thread:
            signal.signal(signal.SIGINT, _forward_test_sig)
            signal.signal(signal.SIGTERM, _forward_test_sig)
        for exe_path, manifest_path in executables:
            if not quiet:
                print(f"[compile-queue] 运行已编译测试（已释放编译槽）: {exe_path}", file=sys.stderr, flush=True)
            tenv = dict(child_env)
            test_cwd = run_cwd
            if manifest_path:
                tenv["CARGO_MANIFEST_DIR"] = str(Path(manifest_path).parent)
                if supervised:
                    test_cwd = Path(manifest_path).parent
            cmd = [exe_path, *test_filters, *after_sep]
            cur_child = subprocess.Popen(
                cmd,
                cwd=str(test_cwd),
                env=tenv,
                start_new_session=True,
            )
            rc = cur_child.wait()
            cur_child = None
            if rc != 0:
                if first_fail == 0:
                    first_fail = rc
                if not no_fail_fast:
                    return first_fail
        return first_fail
    finally:
        if target_dir_fd is not None:
            try:
                os.close(target_dir_fd)
            except OSError:
                pass
        if is_main_thread and prev_sigint is not None and prev_sigterm is not None:
            signal.signal(signal.SIGINT, prev_sigint)
            signal.signal(signal.SIGTERM, prev_sigterm)
        _stop_child_group(cur_child)
        try:
            fcntl.flock(test_lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            test_lock_fh.close()
        except OSError:
            pass


def _worktree_label(cwd: Path) -> str:
    parts = cwd.parts
    if "worktrees" in parts:
        idx = parts.index("worktrees")
        if idx + 1 < len(parts):
            return parts[idx + 1]
    return cwd.name or "root"


def run_queued_cargo(
    cargo_args: list[str],
    *,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    repo_root: Path = REPO_ROOT,
    queue_dir: Path | None = None,
    shim_mode: bool = False,
    changed: bool = False,
    on_tests: Callable[[], None] | None = None,
) -> int:
    run_env = dict(os.environ if env is None else env)
    run_cwd = (Path.cwd() if cwd is None else cwd).resolve(strict=False)
    real_cargo = resolve_real_cargo(run_env)

    # Normalize optional leading "cargo" token when called as `cargo-queued cargo test ...`
    if cargo_args and cargo_args[0] == "cargo":
        cargo_args = cargo_args[1:]

    subcmd = _extract_cargo_subcommand(cargo_args)
    bypass = (run_env.get("RUST_PASEO_QUEUE_BYPASS") or "").strip() == "1"
    already_active = (run_env.get("RUST_PASEO_QUEUE_ACTIVE") or "").strip() == "1"
    isolated_swarm_target = _is_isolated_swarm_target(run_env, run_cwd)
    if on_tests is not None and (bypass or already_active or isolated_swarm_target):
        raise ValueError("Workspace verification requires a top-level queued build")
    in_repo = is_in_managed_repo(run_cwd, cargo_args, repo_root=repo_root)

    # Direct passthrough: outside repo (shim mode), nested call, explicit bypass,
    # an explicitly isolated swarm target, or a non-compile subcommand.
    if (
        bypass
        or already_active
        or isolated_swarm_target
        or (shim_mode and not in_repo)
        or (subcmd in PASSTHROUGH_SUBCOMMANDS)
        or (subcmd not in QUEUED_SUBCOMMANDS)
        or not subcmd
    ):
        proc = subprocess.run([real_cargo, *cargo_args], cwd=str(run_cwd), env=run_env)
        return proc.returncode

    if not queue_dir and not run_env.get("RUST_PASEO_COMPILE_QUEUE_DIR"):
        raise RuntimeError("an isolated queue directory is required")
    qdir = queue_dir or Path(run_env["RUST_PASEO_COMPILE_QUEUE_DIR"])
    slots = _queue_slots(qdir, run_env)
    quiet = (run_env.get("RUST_PASEO_QUEUE_QUIET") or "").strip() == "1"

    wt_label = _worktree_label(run_cwd)
    if "worktrees" not in run_cwd.parts and run_cwd.is_relative_to(repo_root):
        wt_label = repo_root.name
    try:
        child_env = build_child_env(run_env, cargo_args, repo_root=repo_root, worktree=wt_label)
        target = _cargo_option(cargo_args, "--target-dir") or child_env["CARGO_TARGET_DIR"]
        target_dir = str((run_cwd / target).resolve())
        if _is_dev_shm(target_dir):
            raise ValueError("Target directory must not point to /dev/shm")
        child_env["CARGO_TARGET_DIR"] = target_dir
    except ValueError as exc:
        print(f"[compile-queue] error: {exc}", file=sys.stderr, flush=True)
        return 2

    prio_num, prio_label = _resolve_priority(run_env, wt_label)
    try:
        first_notice_sec = float(run_env.get("RUST_PASEO_QUEUE_FIRST_NOTICE_SEC") or "2.0")
    except ValueError:
        first_notice_sec = 2.0
    try:
        heartbeat_sec = float(run_env.get("RUST_PASEO_QUEUE_HEARTBEAT_SEC") or "60.0")
    except ValueError:
        heartbeat_sec = 60.0

    meta = {
        "pid": os.getpid(),
        "cwd": str(run_cwd),
        "worktree": wt_label,
        "subcommand": subcmd,
        "release": _is_release_invocation(cargo_args),
        "args": cargo_args[:16],
        "priority": prio_num,
        "priority_label": prio_label,
        "target_dir": target_dir,
        "profile_dir": _profile_dir(cargo_args),
        "incremental": child_env.get("CARGO_INCREMENTAL", ""),
        "jobs": child_env.get("CARGO_BUILD_JOBS", ""),
        "enqueued_at": _now_iso(),
        "enqueued_ts": time.time(),
    }

    split_plan = _parse_splittable_cargo_test(cargo_args, subcmd, run_env)
    if split_plan is not None:
        meta["split_phase"] = "compile_no_run"
    split_executables: list[tuple[str, str]] = []
    saw_build_finished = False
    try:
        test_slots = max(1, int(run_env.get("RUST_PASEO_TEST_SLOTS") or "2"))
    except ValueError:
        test_slots = 2

    if on_tests is not None and split_plan is None:
        raise ValueError("Workspace verification requires a splittable test command")
    second_pool = _second_pool(repo_root / "target" / "shared-dev", meta, cargo_args, slots, run_env)
    slot, lock_fh, waited = _acquire_slot(
        qdir,
        slots,
        quiet,
        meta,
        second_pool=second_pool,
        first_notice_sec=first_notice_sec,
        heartbeat_sec=heartbeat_sec,
    )
    target_dir = meta["target_dir"]
    child_env["CARGO_TARGET_DIR"] = target_dir
    active_file = qdir / "active" / f"slot-{slot}.json"
    child: subprocess.Popen[Any] | None = None

    def _forward_signal(signum: int, _frame: Any) -> None:
        if child is not None and child.poll() is None:
            try:
                os.killpg(child.pid, signum)
            except OSError:
                try:
                    child.send_signal(signum)
                except OSError:
                    pass

    # The in-process workspace supervisor owns SIGTERM/SIGINT and phase timers.
    is_main_thread = on_tests is None and threading.current_thread() is threading.main_thread()
    prev_sigint = signal.getsignal(signal.SIGINT) if is_main_thread else None
    prev_sigterm = signal.getsignal(signal.SIGTERM) if is_main_thread else None
    build_rc = 0
    try:
        if not quiet and waited >= 2.0:
            print(
                f"[compile-queue] 已获得编译槽位 slot-{slot}（排队 {waited:.1f}s，jobs={child_env.get('CARGO_BUILD_JOBS')}，incremental={child_env.get('CARGO_INCREMENTAL')}）",
                file=sys.stderr,
                flush=True,
            )

        if is_main_thread:
            signal.signal(signal.SIGINT, _forward_signal)
            signal.signal(signal.SIGTERM, _forward_signal)

        # Inspect Git only after waiting, outside dispatch.lock. Never use a stale
        # enqueue-time plan or narrow a full integration gate.
        if on_tests is None and (changed or shim_mode):
            selected = daily_args(run_cwd, cargo_args, run_env, wt_label, manual=changed)
            if changed or selected != cargo_args:
                print(f"[compile-queue] 日常验证: cargo {' '.join(selected)}", file=sys.stderr, flush=True)
            if selected != cargo_args:
                cargo_args = selected
                split_plan = _parse_splittable_cargo_test(cargo_args, subcmd, run_env)
                with _dispatch_lock(qdir):
                    active = json.loads(active_file.read_text(encoding="utf-8"))
                    _write_json_atomic(active_file, {**active, "args": selected[:16]})

        if split_plan is not None:
            build_args, tfilters, after_sep_args, _nff, has_explicit_target = split_plan
            child = subprocess.Popen(
                [real_cargo, *build_args, "--no-run", "--message-format=json-render-diagnostics"],
                cwd=str(run_cwd),
                env=child_env,
                stdout=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                start_new_session=True,
            )
            seen_exes: set[str] = set()
            assert child.stdout is not None
            for raw_line in child.stdout:
                stripped = raw_line.strip()
                if not stripped:
                    continue
                try:
                    msg = json.loads(stripped)
                except json.JSONDecodeError:
                    sys.stdout.write(raw_line)
                    sys.stdout.flush()
                    continue
                if not isinstance(msg, dict):
                    continue
                reason = msg.get("reason")
                if reason == "compiler-artifact":
                    exe = msg.get("executable")
                    prof = msg.get("profile") or {}
                    if isinstance(exe, str) and exe and prof.get("test") is True and exe not in seen_exes:
                        seen_exes.add(exe)
                        split_executables.append((exe, str(msg.get("manifest_path") or "")))
                elif reason == "build-finished":
                    saw_build_finished = msg.get("success") is True
            build_rc = child.wait()
            if build_rc == 0 and on_tests is not None:
                if not saw_build_finished or not split_executables:
                    print("[compile-queue] 未收到完整的工作区测试产物，验收失败", file=sys.stderr)
                    return 101
                on_tests()
            # Always include rustdoc for the workspace gate (macro/include docs can
            # escape a source scan). Keep the fast path only for ordinary tests.
            if (build_rc == 0 and saw_build_finished and not has_explicit_target
                    and (on_tests is not None or _has_rust_doctests(run_cwd, build_args))):
                doc_cmd = [real_cargo, *build_args, "--doc", *tfilters]
                if after_sep_args:
                    doc_cmd.extend(["--", *after_sep_args])
                child = subprocess.Popen(
                    doc_cmd,
                    cwd=str(run_cwd),
                    env=child_env,
                    start_new_session=True,
                )
                build_rc = child.wait()
        else:
            child = subprocess.Popen(
                [real_cargo, *cargo_args],
                cwd=str(run_cwd),
                env=child_env,
                start_new_session=True,
            )
            build_rc = child.wait()
    finally:
        if is_main_thread and prev_sigint is not None and prev_sigterm is not None:
            signal.signal(signal.SIGINT, prev_sigint)
            signal.signal(signal.SIGTERM, prev_sigterm)
        _stop_child_group(child)
        with lock_fh:
            try:
                with _dispatch_lock(qdir):
                    active_file.unlink(missing_ok=True)
                    fcntl.flock(lock_fh, fcntl.LOCK_UN)
            except OSError:
                pass

    if split_plan is None or build_rc != 0 or not saw_build_finished:
        return build_rc

    _build_args, test_filters, after_sep, no_fail_fast, _has_explicit_target = split_plan
    return _run_test_binaries(
        split_executables,
        test_filters,
        after_sep,
        no_fail_fast=no_fail_fast,
        run_cwd=run_cwd,
        child_env=child_env,
        queue_dir=qdir,
        test_slots=test_slots,
        quiet=quiet,
        supervised=on_tests is not None,
    )


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    shim_mode = False
    if raw and raw[0] == "--shim":
        shim_mode = True
        raw = raw[1:]

    if not shim_mode and raw and raw[0] == "--changed":
        if raw == ["--changed", "--plan"]:
            args = daily_args(Path.cwd(), MANUAL_TEST, dict(os.environ), "", manual=True)
            print("cargo", *args)
            return 0
        if len(raw) != 1:
            print("usage: cargo-queued --changed [--plan]", file=sys.stderr)
            return 2
        return run_queued_cargo(MANUAL_TEST, changed=True)

    if not shim_mode and raw and raw[0] == "--status":
        as_json = "--json" in raw[1:]
        qdir = Path(os.environ.get("RUST_PASEO_COMPILE_QUEUE_DIR") or str(DEFAULT_QUEUE_DIR))
        st = get_queue_status(qdir)
        if as_json:
            print(json.dumps(st, ensure_ascii=False, indent=2))
        else:
            print(
                f"compile-queue slots={st['slots']} active={st['active_count']} waiting={st['waiting_count']} "
                f"pending={st['pending_count']} dir={st['queue_dir']}"
            )
            for group in ("active", "waiters", "pending"):
                for item in st[group]:
                    if group == "active":
                        tag = (
                            f"ACTIVE slot-{item.get('slot', 0)} run={item['running_sec']:.0f}s "
                            f"wait={item.get('waited_sec', 0):.0f}s"
                        )
                    else:
                        name = "WAITING" if group == "waiters" else "PENDING"
                        tag = f"{name} wait={item['waiting_sec']:.0f}s"
                    prio = item.get("priority_label", "normal")
                    effective = item.get("effective_priority_label", prio)
                    if effective != prio:
                        tag += f" prio={prio}->{effective}"
                    elif prio != "normal":
                        tag += f" prio={prio}"
                    if item.get("pool"):
                        tag += f" pool={item['pool']}"
                    if item.get("legacy"):
                        tag += " legacy"
                    if item.get("blocked_by"):
                        tag += f" blocked={item['blocked_by']}"
                    print(
                        f"  [{tag}] pid={item['pid']} wt={item.get('worktree')} "
                        f"cmd=cargo {' '.join(item.get('args') or [])}"
                    )
        return 0

    return run_queued_cargo(raw, shim_mode=shim_mode)


if __name__ == "__main__":
    raise SystemExit(main())
