"""Offline preview transaction logic with explicit paths and injected service adapters.

There is no deployment CLI or host configuration in this module.
"""
from __future__ import annotations
import datetime as dt
import fcntl
import hashlib
import http.client
import json
import logging
import os
import platform
import re
import shutil
import socket
import struct
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

LOG = logging.getLogger("rust-paseo-auto-deploy")

PREVIEW_SERVICE = "rust-paseo-preview.service"
CONTROL_SERVICE = "rust-paseo-control.service"
CONTROL_PORT = 8812
CONTROL_STATUS = "/api/status?view=dashboard"
DEFAULT_INTERVAL_SEC = 3600
DEFAULT_GRACEFUL_TIMEOUT_SEC = 1800.0
GRACEFUL_POLL_INTERVAL_SEC = 3.0


# Strict runtime-only clear list per oracle-db/AGENTS.md (never delete config/identity/provider-home/terminal-home)
PREVIEW_CLEAR_ITEMS = (
    "agents",
    "projects",
    "timelines",
    "provider-sessions",
    "agent-queues",
    "creations",
    "agent-requests",
    "worktrees",
    "uploads",
    "paseo-attachments",
    "finish-subscriptions.json",
    "daemon-execution.json",
    "paseo.pid",
    "daemon.log",
)

ELF_ARCH_MAP = {
    "aarch64": (183, "rust-paseo-linux-aarch64.tar.gz"),
    "arm64": (183, "rust-paseo-linux-aarch64.tar.gz"),
    "x86_64": (62, "rust-paseo-linux-x86_64.tar.gz"),
    "amd64": (62, "rust-paseo-linux-x86_64.tar.gz"),
}


class DeferDeployment(Exception):
    """Retry at the next poll; no version was activated or quarantined."""


class DeployError(RuntimeError):
    """Raised when staging, switching, or health verification fails."""


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_elf64_machine(bin_path: Path, expected_machine: int) -> None:
    with bin_path.open("rb") as fh:
        hdr = fh.read(20)
    if len(hdr) < 20 or hdr[:4] != b"\x7fELF":
        raise DeployError(f"not an ELF binary: {bin_path}")
    if hdr[4] != 2 or hdr[5] != 1:
        raise DeployError(f"expected 64-bit little-endian ELF: {bin_path}")
    e_machine = struct.unpack("<H", hdr[18:20])[0]
    if e_machine != expected_machine:
        raise DeployError(f"ELF machine mismatch: got {e_machine}, expected {expected_machine}")


def parse_sha256sums(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        m = re.match(r"^([0-9a-fA-F]{64})\s+\*?([^\s/]+)$", line)
        if m:
            out[m.group(2)] = m.group(1).lower()
    return out


def atomic_switch_symlink(link_path: Path, target_dir: Path) -> None:
    tmp_link = link_path.parent / f".{link_path.name}.new.{os.getpid()}"
    if tmp_link.exists() or tmp_link.is_symlink():
        tmp_link.unlink()
    os.symlink(str(target_dir), str(tmp_link))
    os.replace(tmp_link, link_path)


def clear_preview_runtime_state(preview_home: Path) -> list[str]:
    """Clear only runtime/session state in preview_home; strictly preserve config/identity/provider-home."""
    resolved = preview_home.resolve()
    if resolved.name == ".paseo":
        raise DeployError("Refusing to touch Node Paseo ~/.paseo directory")
    if not resolved.exists():
        raise DeployError(f"Preview home does not exist: {resolved}")
    removed: list[str] = []
    for name in PREVIEW_CLEAR_ITEMS:
        target = resolved / name
        if target.is_symlink() or target.is_file():
            target.unlink()
            removed.append(name)
        elif target.is_dir():
            shutil.rmtree(target)
            removed.append(name)
    dp = resolved / "daemon-processes"
    if dp.is_dir():
        for child in dp.iterdir():
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()
        removed.append("daemon-processes/*")
    return removed


def clear_stale_control_session_ids(status_json: Path) -> int:
    if not status_json.exists():
        return 0
    try:
        data = json.loads(status_json.read_text(encoding="utf-8"))
    except Exception:
        return 0
    cleared = 0
    for sp in data.get("subprojects", []):
        if isinstance(sp, dict) and sp.get("paseo_agent_id"):
            sp["paseo_agent_id"] = ""
            sp["paseo_status"] = ""
            sp["paseo_session_rounds"] = 0
            cleared += 1
    if cleared:
        atomic_write_json(status_json, data)
    return cleared


def extract_json_object(raw: str) -> Any:
    raw = (raw or "").strip()
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        pass
    for idx, ch in enumerate(raw):
        if ch in "{[":
            try:
                return json.loads(raw[idx:])
            except Exception:
                continue
    return None


class PreviewAutoDeployer:
    def __init__(
        self,
        *,
        repo_dir: Path,
        gh_repo: str = "offline",
        opt_root: Path,
        preview_home: Path,
        state_file: Path,
        lock_file: Path,
        spool_dir: Path,
        status_json: Path,
        control_pw_file: Path,
        proxy_secret_file: Path | None = None,
        control_port: int = CONTROL_PORT,
        min_interval_sec: int = DEFAULT_INTERVAL_SEC,
        graceful_timeout_sec: float = DEFAULT_GRACEFUL_TIMEOUT_SEC,
        graceful_poll_sec: float = GRACEFUL_POLL_INTERVAL_SEC,
        max_disk_pct: float = 85.0,
        keep_versions: int = 3,
        arch: str | None = None,
        dry_run: bool = False,
    ) -> None:
        paths = (opt_root, preview_home, state_file, lock_file, spool_dir, status_json)
        if not all(p.resolve().is_relative_to(repo_dir.resolve()) for p in paths):
            raise DeployError("all offline paths must be within the fixture")
        self.repo_dir = repo_dir
        self.gh_repo = gh_repo
        self.opt_root = opt_root
        self.current_link = opt_root / "current"
        self.preview_home = preview_home
        self.state_file = state_file
        self.lock_file = lock_file
        self.spool_dir = spool_dir
        self.status_json = status_json
        self.control_pw_file = control_pw_file
        self.proxy_secret_file = (
            proxy_secret_file
            if proxy_secret_file is not None
            else None
        )
        self.control_port = control_port
        self.min_interval_sec = min_interval_sec
        self.graceful_timeout_sec = max(1.0, float(graceful_timeout_sec))
        self.graceful_poll_sec = max(0.01, float(graceful_poll_sec))
        self.max_disk_pct = max_disk_pct
        self.keep_versions = max(1, keep_versions)
        self.arch = (arch or platform.machine()).lower()
        if self.arch not in ELF_ARCH_MAP:
            raise DeployError(f"Unsupported architecture: {self.arch}")
        self.elf_machine, self.asset_name = ELF_ARCH_MAP[self.arch]
        self.dry_run = dry_run

    def load_state(self) -> dict[str, Any]:
        if self.state_file.exists():
            try:
                d = json.loads(self.state_file.read_text(encoding="utf-8"))
                if isinstance(d, dict):
                    return d
            except Exception:
                pass
        return {
            "paused": False,
            "current_tag": "",
            "current_sha": "",
            "current_target": "",
            "last_good_tag": "",
            "last_good_sha": "",
            "last_good_target": "",
            "last_deploy_epoch": 0.0,
            "failed_tags": {},
            "history": [],
        }

    def save_state(self, state: dict[str, Any]) -> None:
        state["updated_at"] = utc_now_iso()
        atomic_write_json(self.state_file, state)

    def _acquire_lock(self):
        self.lock_file.parent.mkdir(parents=True, exist_ok=True)
        fh = self.lock_file.open("w", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            fh.close()
            raise DeployError("another auto-deploy process holds the lock") from exc
        fh.write(f"{os.getpid()}\n")
        fh.flush()
        return fh

    def _run(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _run adapter")

    def _disk_used_pct(self) -> float:
        usage = shutil.disk_usage(self.opt_root if self.opt_root.exists() else Path("/"))
        return round((usage.used / usage.total) * 100.0, 1) if usage.total else 0.0

    def _systemctl_is_active(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _systemctl_is_active adapter")

    def _systemctl_stop(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _systemctl_stop adapter")

    def _systemctl_start(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _systemctl_start adapter")

    def _control_was_running_jobs(self) -> bool:
        if not self._systemctl_is_active(CONTROL_SERVICE):
            return False
        if not self.status_json.exists():
            return True
        try:
            d = json.loads(self.status_json.read_text(encoding="utf-8"))
            counts = d.get("counts") or {}
            return int(counts.get("running") or 0) > 0 or int(counts.get("pending") or 0) > 0
        except Exception:
            return True


    def _control_json(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _control_json adapter")

    def _control_api_enabled(self) -> bool:
        if self.control_port > 0:
            return True
        # Offline unit tests may pass control_port=0 while patching _control_json.
        return "_control_json" in self.__dict__

    def _inspect_control_status(self, status: dict[str, Any]) -> tuple[bool, bool, bool]:
        """Validate live /api/status payload. Returns (is_idle, is_running_state, drain_active)."""
        run_state = status["global_run_state"]
        counts, tasks = status["counts"], status["subprojects"]
        if (
            run_state not in ("running", "manual_paused", "auto_paused", "draining")
            or Path(status["log_dir"]).resolve() != self.status_json.parent.resolve()
            or not isinstance(tasks, list)
            or not tasks
            or len(tasks) != counts["total"]
        ):
            raise ValueError("invalid control status payload")
        gd = status.get("graceful_drain") or {}
        drain_active = bool(gd.get("active"))
        gd_active_tasks = gd.get("active_tasks") or []
        busy = bool(counts["running"] != 0 or drain_active or gd_active_tasks)
        pool = status["model_pool"]
        local_slots = pool["local_active"] if pool["managed_externally"] else pool["total_active"]
        if local_slots != 0:
            busy = True
        idle_statuses = ("pending", "waiting_deps", "waiting_device", "paused", "stopped", "done", "blocked", "pre_research")
        active_swarm_tasks = 0
        for task in tasks:
            tstatus = task["status"]
            swarm_active = bool((task.get("swarm") or {}).get("active"))
            if tstatus in ("running", "verifying") or task["elapsed_running"] is not False:
                busy = True
            elif tstatus not in idle_statuses:
                raise ValueError(f"unexpected task status: {tstatus}")
            elif swarm_active and tstatus not in ("done", "stopped", "blocked"):
                busy = True
                active_swarm_tasks += 1
        if counts["swarm_active"] != 0 and active_swarm_tasks == 0 and not any(
            (t.get("swarm") or {}).get("active") and t.get("status") in ("done", "stopped", "blocked")
            for t in tasks
        ):
            busy = True
        return (not busy), (run_state == "running"), drain_active

    def _idle_control(self) -> bool:
        """Require live evidence of idleness. Return whether scheduling should resume."""
        try:
            if not self._systemctl_is_active(CONTROL_SERVICE):
                raise DeferDeployment("control_unavailable")
            status = self._control_json(CONTROL_STATUS)
            is_idle, is_running, _ = self._inspect_control_status(status)
            if not is_idle:
                raise DeferDeployment("workers_busy")
            return is_running
        except DeferDeployment:
            raise
        except (OSError, http.client.HTTPException, subprocess.SubprocessError,
                ValueError, TypeError, AttributeError, KeyError) as exc:
            raise DeferDeployment("control_unavailable") from exc

    def _graceful_drain_control(self, *, reason: str, automatic: bool) -> tuple[bool, bool]:
        """Always drain active sessions via /api/control/graceful-pause before stopping control.

        Never hard-stop a running control service with active or session_policy-protected tasks.
        Returns (control_active, restore_resume).
        """
        if not self._systemctl_is_active(CONTROL_SERVICE):
            return False, False
        if not self._control_api_enabled():
            return True, self._control_was_running_jobs()

        def _abort(msg: str) -> None:
            if automatic:
                raise DeferDeployment(msg)
            raise DeployError(f"{msg}: refusing to hard-stop active control service")

        try:
            status = self._control_json(CONTROL_STATUS)
            is_idle, is_running, drain_active = self._inspect_control_status(status)
        except (OSError, http.client.HTTPException, subprocess.SubprocessError,
                ValueError, TypeError, AttributeError, KeyError) as exc:
            _abort(f"control_unavailable ({type(exc).__name__})")
            raise AssertionError("unreachable")

        # Already completely idle with no active drain: safe to proceed without triggering a pause.
        if is_idle and not drain_active:
            return True, is_running

        restore_resume = is_running
        if not drain_active:
            try:
                resp = self._control_json(
                    "/api/control/graceful-pause",
                    body={"reason": reason, "timeout_sec": self.graceful_timeout_sec},
                )
                if resp.get("ok") is False:
                    _abort(f"graceful_pause_rejected ({resp.get('message') or 'rejected'})")
                LOG.info("Triggered graceful-pause on %s: %s", CONTROL_SERVICE, resp.get("message") or reason)
            except (OSError, http.client.HTTPException, subprocess.SubprocessError,
                    ValueError, TypeError, AttributeError, KeyError) as exc:
                _abort(f"graceful_pause_failed ({type(exc).__name__})")

        grace = 30.0 if self.graceful_timeout_sec >= 60.0 else 0.0
        deadline = time.monotonic() + self.graceful_timeout_sec + grace
        while time.monotonic() < deadline:
            time.sleep(self.graceful_poll_sec)
            try:
                cur = self._control_json(CONTROL_STATUS)
                cur_idle, _, cur_drain_active = self._inspect_control_status(cur)
                gstate = cur.get("global_run_state")
            except (OSError, http.client.HTTPException, subprocess.SubprocessError,
                    ValueError, TypeError, AttributeError, KeyError) as exc:
                _abort(f"control_unavailable_during_drain ({type(exc).__name__})")
                raise AssertionError("unreachable")
            if cur_idle and not cur_drain_active and gstate in ("manual_paused", "auto_paused"):
                LOG.info("Graceful drain completed cleanly on %s (state=%s)", CONTROL_SERVICE, gstate)
                return True, restore_resume

        _abort("graceful_drain_timeout")
        raise AssertionError("unreachable")

    @contextmanager
    def _cutover_window(self, automatic: bool, *, reason: str = "rust-paseo 升级优雅排空") -> Iterator[tuple[bool, bool]]:
        # Always drain via /api/control/graceful-pause BEFORE acquiring .maintenance.lock so
        # session_policy-protected turns can complete their minimum rounds and hand off cleanly.
        control_active, restore_resume = self._graceful_drain_control(reason=reason, automatic=automatic)
        if not control_active:
            yield False, False
            return
        if not self._control_api_enabled():
            yield True, restore_resume
            return

        # Workers take shared locks for whole rounds (including manual verification).
        # Wait briefly after graceful drain finishes for any final lock release; never unlink this file.
        try:
            guard = self.status_json.with_name(".maintenance.lock").open("ab")
        except OSError as exc:
            if automatic:
                raise DeferDeployment("control_unavailable") from exc
            raise DeployError("maintenance lock unavailable") from exc
        with guard:
            lock_deadline = time.monotonic() + 15.0
            locked = False
            while True:
                try:
                    fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                    break
                except BlockingIOError:
                    if time.monotonic() >= lock_deadline:
                        break
                    time.sleep(0.5)
            if not locked:
                if automatic:
                    raise DeferDeployment("workers_busy")
                raise DeployError("workers_busy: maintenance lock still held after graceful drain")
            # Final confirmation under the exclusive lock that 0 tasks are active.
            try:
                final_running = self._idle_control()
            except DeferDeployment as exc:
                if automatic:
                    raise
                raise DeployError(f"{exc}: refusing hard stop after graceful drain") from exc
            restore_resume = restore_resume or final_running
            yield True, restore_resume

    def _resume_control_api(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _resume_control_api adapter")

    def _spool_bug(self, *, source: str, command: str, summary: str, reason: str,
                   target_bin: Path, fingerprint: str) -> Path | None:
        try:
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(self.spool_dir, 0o700)
            ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            event_id = f"{ts}-{uuid.uuid4().hex[:8]}"
            payload = {
                "event_id": event_id,
                "timestamp_utc": utc_now_iso(),
                "host": socket.gethostname(),
                "source": source,
                "project": "rust-paseo",
                "workspace": str(self.repo_dir),
                "subproject_id": "",
                "role": "auto-deploy",
                "agent_id": "",
                "command": command,
                "returncode": 1,
                "error_summary": summary[:1000],
                "stdout_tail": "",
                "stderr_tail": reason[-4000:],
                "paseo_bin": str(target_bin),
                "paseo_home": str(self.preview_home),
                "fingerprint_hint": fingerprint,
            }
            out = self.spool_dir / f"{event_id}.json"
            atomic_write_json(out, payload)
            return out
        except Exception as exc:
            LOG.warning("failed to spool %s event: %s", source, exc)
            return None

    def _check_release_runs(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected _check_release_runs adapter")


    def fetch_release_metadata(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected fetch_release_metadata adapter")

    def download_and_verify_release(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected download_and_verify_release adapter")

    def install_binary(self, staged_bin: Path, version_dir_name: str) -> Path:
        dest_dir = self.opt_root / version_dir_name
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest_bin = dest_dir / "rust-paseo"
        tmp_bin = dest_dir / f"rust-paseo.tmp.{os.getpid()}"
        shutil.copy2(staged_bin, tmp_bin)
        os.chmod(tmp_bin, 0o755)
        if sha256_file(tmp_bin) != sha256_file(staged_bin):
            tmp_bin.unlink(missing_ok=True)
            raise DeployError("copied binary sha256 verification failed")
        os.replace(tmp_bin, dest_bin)
        return dest_dir

    def run_live_health_gate(self, *args, **kwargs):
        raise DeployError("offline qualification requires an injected run_live_health_gate adapter")

    def prune_old_versions(self, keep_dirs: set[Path]) -> list[str]:
        pruned: list[str] = []
        if not self.opt_root.exists():
            return pruned
        candidates = []
        for entry in self.opt_root.iterdir():
            if not entry.is_dir() or entry.is_symlink():
                continue
            if entry.name in ("build-queue", "current"):
                continue
            if not (entry / "rust-paseo").is_file():
                continue
            candidates.append(entry)
        candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
        keep_resolved = {p.resolve() for p in keep_dirs if p and p.exists()}
        for idx, entry in enumerate(candidates):
            if idx < self.keep_versions or entry.resolve() in keep_resolved:
                continue
            shutil.rmtree(entry, ignore_errors=True)
            pruned.append(entry.name)
        return pruned

    def _activate_and_verify(
        self,
        *,
        target_dir: Path,
        tag: str,
        sha: str,
        rollback_target: Path | None,
        rollback_tag: str,
        restore_control: bool,
        restore_resume: bool,
        state: dict[str, Any],
    ) -> dict[str, Any]:
        # Control was stopped under the cutover lock before leaving staging.
        if self._systemctl_is_active(PREVIEW_SERVICE):
            self._systemctl_stop(PREVIEW_SERVICE)

        # Flip symlink, clear runtime state, clear stale control session IDs
        atomic_switch_symlink(self.current_link, target_dir)
        clear_preview_runtime_state(self.preview_home)
        clear_stale_control_session_ids(self.status_json)

        try:
            self._systemctl_start(PREVIEW_SERVICE)
            gate = self.run_live_health_gate(target_dir)
        except Exception as exc:
            err_msg = str(exc)
            LOG.error("Health gate FAILED for %s (%s): %s", tag, target_dir, err_msg)
            rollback_ok = False
            rollback_err = ""
            if rollback_target and (rollback_target / "rust-paseo").is_file():
                try:
                    LOG.warning("Rolling back current -> %s (%s)", rollback_target, rollback_tag)
                    if self._systemctl_is_active(PREVIEW_SERVICE):
                        self._systemctl_stop(PREVIEW_SERVICE)
                    atomic_switch_symlink(self.current_link, rollback_target)
                    clear_preview_runtime_state(self.preview_home)
                    clear_stale_control_session_ids(self.status_json)
                    self._systemctl_start(PREVIEW_SERVICE)
                    self.run_live_health_gate(rollback_target)
                    rollback_ok = True
                except Exception as rb_exc:
                    rollback_err = str(rb_exc)
                    LOG.critical("Rollback verification also failed: %s", rb_exc)
            else:
                rollback_err = "no valid rollback target"

            # Quarantine failed tag & spool bug report so agent-swarm fixes it automatically
            failed = state.setdefault("failed_tags", {})
            failed[tag] = {
                "sha": sha,
                "failed_at": utc_now_iso(),
                "reason": err_msg[:400],
                "rolled_back": rollback_ok,
                "rollback_target": str(rollback_target or ""),
                "rollback_error": rollback_err[:300],
            }
            spool_path = self._spool_bug(
                source="auto-deploy:rollback",
                command=f"auto_deploy_preview.py deploy --tag {tag}",
                summary=f"auto-deploy {tag} ({sha[:7]}) health gate failed and rolled back: {err_msg}",
                fingerprint=f"auto-deploy-rollback-{tag}",
                reason=err_msg,
                target_bin=target_dir / "rust-paseo",
            )
            hist = state.setdefault("history", [])
            hist.append({
                "at": utc_now_iso(),
                "action": "deploy_failed_rolled_back" if rollback_ok else "deploy_failed",
                "tag": tag,
                "sha": sha[:12],
                "target": str(target_dir),
                "rollback_target": str(rollback_target or ""),
                "reason": err_msg[:300],
                "spool": str(spool_path or ""),
            })
            state["history"] = hist[-20:]
            self.save_state(state)

            if rollback_ok and restore_control:
                self._systemctl_start(CONTROL_SERVICE)
                if restore_resume:
                    self._resume_control_api()

            return {
                "ok": False,
                "action": "rolled_back" if rollback_ok else "rollback_failed",
                "tag": tag,
                "sha": sha,
                "error": err_msg,
                "rolled_back_to": str(rollback_target) if rollback_ok else "",
                "rollback_error": rollback_err,
                "spooled_bug": str(spool_path or ""),
            }

        # Health gate passed!
        prev_target = rollback_target
        state["last_good_target"] = str(target_dir)
        state["last_good_tag"] = tag
        state["last_good_sha"] = sha
        state["current_target"] = str(target_dir)
        state["current_tag"] = tag
        state["current_sha"] = sha
        state["last_deploy_epoch"] = time.time()
        if prev_target and str(prev_target) != str(target_dir):
            state["previous_good_target"] = str(prev_target)
            state["previous_good_tag"] = rollback_tag
        hist = state.setdefault("history", [])
        hist.append({
            "at": utc_now_iso(),
            "action": "deployed",
            "tag": tag,
            "sha": sha[:12],
            "target": str(target_dir),
            "gate": gate,
        })
        state["history"] = hist[-20:]
        self.save_state(state)

        keep = {target_dir}
        if prev_target:
            keep.add(prev_target)
        pruned = self.prune_old_versions(keep)

        if restore_control:
            self._systemctl_start(CONTROL_SERVICE)
            if restore_resume:
                self._resume_control_api()

        return {
            "ok": True,
            "action": "deployed",
            "tag": tag,
            "sha": sha,
            "target": str(target_dir),
            "previous_good": str(prev_target or ""),
            "gate": gate,
            "pruned": pruned,
        }

    def deploy_release(self, *, tag: str | None = None, force: bool = False,
                       monitor: bool = False) -> dict[str, Any]:
        lock = self._acquire_lock()
        try:
            state = self.load_state()
            if state.get("paused") and not force:
                return {"ok": True, "action": "skipped", "reason": "paused"}

            disk_pct = self._disk_used_pct()
            if disk_pct >= self.max_disk_pct:
                return {"ok": False, "action": "skipped", "reason": f"disk_usage_high ({disk_pct}% >= {self.max_disk_pct}%)"}

            if monitor and not tag and not self.dry_run:
                try:
                    self._check_release_runs(state)
                except (DeployError, OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
                    LOG.warning("Release monitoring unavailable (%s); continuing deployment", type(exc).__name__)

            meta = self.fetch_release_metadata(tag=tag)
            rel_tag = str(meta["tagName"])
            rel_sha = str(meta.get("targetCommitish") or "")

            cur_resolved = self.current_link.resolve() if self.current_link.exists() else None
            cur_dir_name = cur_resolved.name if cur_resolved else ""

            if not force:
                if rel_tag == state.get("current_tag"):
                    return {"ok": True, "action": "noop", "reason": "already_deployed_tag", "tag": rel_tag}
                if rel_tag in (state.get("failed_tags") or {}):
                    return {"ok": True, "action": "skipped", "reason": "quarantined_failed_tag", "tag": rel_tag}
                since_last = time.time() - float(state.get("last_deploy_epoch") or 0.0)
                if since_last < self.min_interval_sec:
                    return {
                        "ok": True,
                        "action": "skipped",
                        "reason": "cooldown",
                        "tag": rel_tag,
                        "retry_in_sec": int(self.min_interval_sec - since_last),
                    }

            # Safety must not depend on the independent CI monitoring switch.
            # Download and verify the artifact first; graceful drain happens inside
            # _cutover_window right before stopping services so staging failures never
            # pause the scheduler unnecessarily.
            automatic = not force and not self.dry_run

            with tempfile.TemporaryDirectory(prefix="rp-autodeploy-") as td:
                staged_bin, build_sha = self.download_and_verify_release(rel_tag, Path(td))
                effective_sha = build_sha or rel_sha or rel_tag
                short_sha = effective_sha[:7]

                # Skip if exact same commit SHA is already running (e.g., manual deploy before release tag landed)
                if not force and short_sha and (cur_dir_name == short_sha or cur_dir_name.endswith(f"-{short_sha}")):
                    state["current_tag"] = rel_tag
                    state["current_sha"] = effective_sha
                    state["current_target"] = str(cur_resolved)
                    if not state.get("last_good_target") and cur_resolved:
                        state["last_good_target"] = str(cur_resolved)
                        state["last_good_tag"] = rel_tag
                        state["last_good_sha"] = effective_sha
                    self.save_state(state)
                    return {
                        "ok": True,
                        "action": "adopted_existing_sha",
                        "tag": rel_tag,
                        "sha": effective_sha,
                        "target": str(cur_resolved),
                    }

                version_dir_name = f"{rel_tag}-{short_sha}" if short_sha and short_sha != rel_tag else rel_tag
                if self.dry_run:
                    return {
                        "ok": True,
                        "action": "dry_run_ready",
                        "tag": rel_tag,
                        "sha": effective_sha,
                        "version_dir": str(self.opt_root / version_dir_name),
                        "rollback_target": str(cur_resolved or ""),
                    }

                if automatic and not tag and self.fetch_release_metadata()["tagName"] != rel_tag:
                    raise DeferDeployment("latest_changed")
                installed_dir = self.install_binary(staged_bin, version_dir_name)
                drain_reason = f"rust-paseo 升级至 {rel_tag} 优雅排空"
                with self._cutover_window(automatic, reason=drain_reason) as (restore_control, restore_resume):
                    if restore_control:
                        self._systemctl_stop(CONTROL_SERVICE)

            rollback_target = cur_resolved if (cur_resolved and (cur_resolved / "rust-paseo").is_file()) else None
            rollback_tag = str(state.get("current_tag") or (cur_resolved.name if cur_resolved else ""))

            return self._activate_and_verify(
                target_dir=installed_dir,
                tag=rel_tag,
                sha=effective_sha,
                rollback_target=rollback_target,
                rollback_tag=rollback_tag,
                restore_control=restore_control,
                restore_resume=restore_resume,
                state=state,
            )
        except DeferDeployment as exc:
            return {"ok": True, "action": "skipped", "reason": str(exc), "tag": rel_tag}
        finally:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            lock.close()

    def manual_rollback(self, *, to_dir: Path | None = None) -> dict[str, Any]:
        lock = self._acquire_lock()
        try:
            state = self.load_state()
            cur_resolved = self.current_link.resolve() if self.current_link.exists() else None
            target = to_dir
            if target is None:
                prev = state.get("previous_good_target") or state.get("last_good_target") or ""
                if prev:
                    target = Path(prev)
            if target is None or not (target / "rust-paseo").is_file():
                raise DeployError(f"No valid rollback target found (candidate={target})")

            drain_reason = f"rust-paseo 手动回滚至 {target.name} 优雅排空"
            with self._cutover_window(False, reason=drain_reason) as (restore_control, restore_resume):
                if restore_control:
                    self._systemctl_stop(CONTROL_SERVICE)
            if self._systemctl_is_active(PREVIEW_SERVICE):
                self._systemctl_stop(PREVIEW_SERVICE)

            atomic_switch_symlink(self.current_link, target)
            clear_preview_runtime_state(self.preview_home)
            clear_stale_control_session_ids(self.status_json)
            self._systemctl_start(PREVIEW_SERVICE)
            gate = self.run_live_health_gate(target)

            state["current_target"] = str(target)
            state["current_tag"] = state.get("previous_good_tag") or target.name
            state["last_good_target"] = str(target)
            state.setdefault("history", []).append({
                "at": utc_now_iso(),
                "action": "manual_rollback",
                "from": str(cur_resolved or ""),
                "to": str(target),
                "gate": gate,
            })
            state["history"] = state["history"][-20:]
            self.save_state(state)

            if restore_control:
                self._systemctl_start(CONTROL_SERVICE)
                if restore_resume:
                    self._resume_control_api()

            return {"ok": True, "action": "manual_rollback", "to": str(target), "gate": gate}
        finally:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            lock.close()
