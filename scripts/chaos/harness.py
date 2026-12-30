#!/usr/bin/env python3
"""Isolated daemon chaos runner. Never targets the user's default Paseo home."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import random
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable

PRODUCTION_PORT = 6767
PRODUCTION_HOME = Path.home() / ".paseo"
REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
from benchlib.integrity import atomic_epoch

PI_PEER = REPO_ROOT / "scripts" / "fixtures" / "bench_pi_peer.py"


class ChaosError(RuntimeError):
    pass


def reserve_loopback_port() -> int:
    """Ask the kernel for an available ephemeral loopback port."""
    for _ in range(10):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        if 1 <= port <= 65535 and port != PRODUCTION_PORT:
            return port
    raise ChaosError("kernel repeatedly returned a forbidden port")


def _proc_identity(pid: int) -> tuple[int, str] | None:
    """Return uid and Linux start ticks without reading cmdline or environ."""
    proc = Path(f"/proc/{pid}")
    try:
        stat = (proc / "stat").read_text()
        fields = stat.rsplit(") ", 1)[1].split()
        if fields[0] in {"Z", "X"}:
            return None
        # /proc/PID/stat field 22; after removing pid and comm this is index 19.
        return proc.stat().st_uid, fields[19]
    except (OSError, IndexError, ValueError):
        return None


def read_owned_daemon(home: Path, expected_port: int) -> dict[str, Any]:
    """Validate private PID metadata before a signal or daemon-FD inspection."""
    try:
        info = json.loads((home / "paseo.pid").read_text())
        pid = int(info["pid"])
        listen = str(info["listen"])
        address, raw_port = listen.rsplit(":", 1)
        port = int(raw_port)
        identity = _proc_identity(pid)
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
        raise ChaosError("daemon ownership metadata is missing or invalid") from exc
    expected_ticks = info.get("processStartTicks")
    if (pid <= 1 or pid == os.getpid() or address not in {"127.0.0.1", "::1"}
            or not 1 <= port <= 65535 or port != expected_port or port == PRODUCTION_PORT or identity is None
            or type(info.get("uid")) is not int or info["uid"] != os.getuid()
            or identity[0] != os.getuid() or not isinstance(expected_ticks, (str, int))
            or str(expected_ticks) != identity[1] or info.get("bootId") != boot_id):
        raise ChaosError("refusing to signal daemon with unverified identity or endpoint")
    return info


def fd_count(pid: int | None = None) -> int | None:
    path = Path(f"/proc/{pid}/fd" if pid is not None else "/proc/self/fd")
    try:
        return len(list(path.iterdir()))
    except OSError:
        return None


def child_process_count(pid: int) -> int | None:
    """Count direct daemon children only; do not sample unrelated host processes."""
    tasks = Path(f"/proc/{pid}/task")
    # Linux attributes each child to its spawning thread. Retry a changing
    # thread list once, then report unknown instead of a partial count.
    for _ in range(2):
        try:
            threads = set(tasks.iterdir())
            children = {int(child) for thread in threads
                        for child in (thread / "children").read_text().split()}
            if tasks / str(pid) in threads and threads == set(tasks.iterdir()):
                return len(children)
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            return None
    return None


class IsolatedRun:
    def __init__(self, binary: Path, seed: int, burst_size: int = 8):
        self.binary = binary.resolve(strict=True)
        if not self.binary.is_file() or not os.access(self.binary, os.X_OK):
            raise ChaosError("selected CLI binary is not executable")
        if not 1 <= burst_size <= 64:
            raise ChaosError("burst size must be between 1 and 64")
        self.seed = seed
        self.rng = random.Random(seed)
        self.burst_size = burst_size
        self.commands = 0
        self.provider_path: Path | None = None
        self._children_lock = threading.Lock()
        self._active_cli_children = 0
        self._peak_cli_children = 0

    def command(self, home: Path, args: list[str], timeout: float = 30) -> subprocess.CompletedProcess[str]:
        resolved_home = home.resolve()
        if resolved_home == PRODUCTION_HOME.resolve() or PRODUCTION_HOME.resolve() in resolved_home.parents:
            raise ChaosError("refusing to use production Paseo home")
        env = os.environ.copy()
        env["HOME"] = str(home.parent)
        env["PASEO_HOME"] = str(home)
        env.pop("PASEO_HOST", None)
        env.pop("PASEO_AGENT_ID", None)
        env.pop("PASEO_WORKSPACE_ID", None)
        if self.provider_path is not None:
            env["PATH"] = str(self.provider_path) + os.pathsep + env.get("PATH", "")
        self.commands += 1
        with self._children_lock:
            self._active_cli_children += 1
            self._peak_cli_children = max(self._peak_cli_children, self._active_cli_children)
        try:
            try:
                result = subprocess.run(
                    [str(self.binary), "--home", str(home), *args], cwd=home.parent,
                    env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, text=True, timeout=timeout, check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise ChaosError(f"isolated CLI command timed out ({args[0]})") from exc
        finally:
            with self._children_lock:
                self._active_cli_children -= 1
        if result.returncode:
            # Never persist provider output, prompts, or daemon logs in reports.
            raise ChaosError(f"isolated CLI command failed ({result.returncode}): {args[0]}")
        return result

    def _install_offline_pi_peer(self, root: Path) -> None:
        if not PI_PEER.is_file():
            raise ChaosError("offline provider fixture is missing")
        (root / "stream-config.json").write_text(json.dumps({
            "agents": self.burst_size, "stream_hz": 1, "payload_bytes": 16,
        }))
        # The fixture only emits a first-turn event after the explicit gate is
        # published; using it makes create/cancel a real offline provider E2E.
        atomic_epoch(root, time.monotonic())
        self.provider_path = root
        shutil.copyfile(PI_PEER, root / "pi")
        (root / "pi").chmod(0o700)

    def _create_agent(self, home: Path, index: int) -> str:
        result = self.command(home, [
            "run", f"bench-stream:{index}", "--provider", "pi", "--no-wait", "--json",
        ], timeout=45)
        try:
            payload = json.loads(result.stdout)
            agent_id = payload["agentId"]
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            raise ChaosError("agent create did not return a usable ID") from exc
        if not isinstance(agent_id, str) or not agent_id:
            raise ChaosError("agent create returned an empty ID")
        return agent_id

    def create_cancel_burst(self, home: Path) -> dict[str, Any]:
        started_at = time.monotonic()
        created = cancelled = errors = 0

        def create_then_cancel(index: int) -> tuple[bool, bool]:
            try:
                agent_id = self._create_agent(home, index)
            except ChaosError:
                return False, False
            # The per-agent delay is generated before threads start so the seed
            # reproduces the same intended schedule regardless of thread timing.
            time.sleep(delays[index])
            try:
                self.command(home, ["stop", agent_id, "--json"], 30)
                return True, True
            except ChaosError:
                return True, False

        delays = [self.rng.uniform(0.0, 0.08) for _ in range(self.burst_size)]
        with ThreadPoolExecutor(max_workers=min(self.burst_size, 8)) as pool:
            futures = [pool.submit(create_then_cancel, i) for i in range(self.burst_size)]
            for future in as_completed(futures):
                try:
                    did_create, did_cancel = future.result()
                except Exception:
                    errors += 1
                    continue
                created += int(did_create)
                cancelled += int(did_cancel)
                errors += int(not did_create or (did_create and not did_cancel))
        return {"name": "agent_create_cancel_burst",
                "status": "passed" if created == self.burst_size and cancelled == created and errors == 0 else "failed",
                "requested": self.burst_size, "created": created, "cancelled": cancelled,
                "errors": errors, "elapsed_seconds": round(time.monotonic() - started_at, 3)}

    def corrupt_timeline_recovery(self, home: Path) -> dict[str, Any]:
        started_at = time.monotonic()
        # Cancellation is a broadcast, not a durable append. Gate this peer's
        # first delta until logs has read a deliberately torn suffix.
        (home.parent / "stream-epoch").unlink()
        agent_id = self._create_agent(home, 0)
        timeline = home / "timelines" / f"{agent_id}.jsonl"
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if timeline.is_file():
                prefix = timeline.read_bytes()
                if prefix.endswith(b"\n"):
                    break
            time.sleep(0.025)
        else:
            raise ChaosError("created agent did not persist its timeline")
        with timeline.open("ab") as output:
            output.write(b'{"seq":999,"item":')
        self.command(home, ["logs", agent_id, "--tail", "5", "--json"], timeout=30)
        prior_lines = timeline.read_bytes().count(b"\n")
        atomic_epoch(home.parent, time.monotonic())
        repaired = False
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            data = timeline.read_bytes()
            if data.endswith(b"\n") and data.count(b"\n") > prior_lines:
                try:
                    repaired = data.startswith(prefix) and all(
                        isinstance(json.loads(line), dict) for line in data.splitlines())
                except ValueError:
                    pass
                break
            time.sleep(0.025)
        self.command(home, ["stop", agent_id, "--json"], timeout=30)
        return {"name": "corrupt_timeline_recovery",
                "status": "passed" if repaired else "failed", "agent_created": True,
                "partial_tail_injected": True, "partial_tail_repaired": repaired,
                "offline_append_verified": repaired,
                "elapsed_seconds": round(time.monotonic() - started_at, 3)}

    def slow_consumer_storm(self, home: Path, port: int, consumers: int = 4) -> dict[str, Any]:
        started_at = time.monotonic()
        clients: list[socket.socket] = []
        daemon_info = read_owned_daemon(home, port)
        daemon_pid = int(daemon_info["pid"])
        fd_before = None
        timeline_bytes_before = 0
        timeline_bytes_after = 0
        fd_peak = fd_before
        created = False
        errors = 0
        try:
            # A high-rate offline peer gives authenticated subscribers real frames
            # while the harness intentionally stops reading their TCP receive queues.
            config_path = home.parent / "stream-config.json"
            config_path.write_text(json.dumps({
                "agents": self.burst_size, "stream_hz": 500, "payload_bytes": 1024,
            }))
            agent_id = self._create_agent(home, 0)
            created = True
            timeline = home / "timelines" / f"{agent_id}.jsonl"
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                try:
                    timeline_bytes_before = timeline.stat().st_size
                except OSError:
                    pass
                if timeline_bytes_before >= 1024:
                    break
                time.sleep(0.025)
            if timeline_bytes_before == 0:
                raise ChaosError("offline stream did not publish timeline data")
            fd_before = fd_count(daemon_pid)
            token = (home / "local-credential").read_text().strip()
            if not token or len(token) > 4096:
                raise ChaosError("isolated daemon credential is missing or invalid")
            for index in range(consumers):
                client = self._connect_slow_subscriber(port, token, f"chaos-slow-{index}", agent_id)
                clients.append(client)
            fd_peak = fd_count(daemon_pid)
            time.sleep(1.0)
            timeline_bytes_after = timeline.stat().st_size
        except Exception:
            # Failure class/counters are safe to retain; socket/provider details are not.
            errors += 1
        finally:
            for client in clients:
                try:
                    client.close()
                except OSError:
                    pass
            if created:
                try:
                    self.command(home, ["stop", agent_id, "--json"], 30)
                except ChaosError:
                    errors += 1
        fd_after = fd_count(daemon_pid) if _proc_identity(daemon_pid) is not None else None
        fd_deadline = time.monotonic() + 2
        while (fd_before is not None and fd_after is not None and fd_after > fd_before
               and time.monotonic() < fd_deadline):
            time.sleep(0.025)
            fd_after = fd_count(daemon_pid) if _proc_identity(daemon_pid) is not None else None
        growth = timeline_bytes_after - timeline_bytes_before
        if fd_before is not None and fd_after is not None and fd_after > fd_before:
            errors += 1
        status = "passed" if len(clients) == consumers and errors == 0 and growth > 0 else "failed"
        return {"name": "slow_consumer_storm", "status": status,
                "requested_consumers": consumers, "connected_consumers": len(clients),
                "timeline_bytes_before": timeline_bytes_before,
                "timeline_bytes_after": timeline_bytes_after, "timeline_growth_bytes": growth,
                "daemon_fd_before": fd_before, "daemon_fd_peak": fd_peak,
                "daemon_fd_after": fd_after,
                "errors": errors, "elapsed_seconds": round(time.monotonic() - started_at, 3)}


    @staticmethod
    def _connect_slow_subscriber(port: int, token: str, client_id: str, agent_id: str) -> socket.socket:
        client = socket.create_connection(("127.0.0.1", port), timeout=5)
        try:
            client.settimeout(5)
            client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            client.sendall((
                "GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nUpgrade: websocket\r\n"
                "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {}\r\n\r\n"
            ).format(port, key).encode("ascii"))
            headers = bytearray()
            while b"\r\n\r\n" not in headers and len(headers) < 8192:
                chunk = client.recv(1024)
                if not chunk:
                    raise ChaosError("slow consumer websocket upgrade failed")
                headers.extend(chunk)
            if not headers.startswith(b"HTTP/1.1 101"):
                raise ChaosError("slow consumer websocket upgrade failed")

            def send_json(value: dict[str, Any]) -> None:
                payload = json.dumps(value, separators=(",", ":")).encode("utf-8")
                mask = os.urandom(4)
                size = len(payload)
                if size < 126:
                    header = bytes((0x81, 0x80 | size))
                elif size < 65536:
                    header = bytes((0x81, 0x80 | 126)) + struct.pack("!H", size)
                else:
                    header = bytes((0x81, 0x80 | 127)) + struct.pack("!Q", size)
                masked = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
                client.sendall(header + mask + masked)

            def receive_json() -> dict[str, Any]:
                while True:
                    first = _recv_exact(client, 2)
                    opcode, length = first[0] & 0x0F, first[1] & 0x7F
                    if length == 126:
                        length = struct.unpack("!H", _recv_exact(client, 2))[0]
                    elif length == 127:
                        length = struct.unpack("!Q", _recv_exact(client, 8))[0]
                    if length > 1024 * 1024:
                        raise ChaosError("slow consumer setup frame exceeded its safety limit")
                    if first[1] & 0x80:
                        mask = _recv_exact(client, 4)
                    else:
                        mask = b""
                    payload = _recv_exact(client, length)
                    if mask:
                        payload = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
                    if opcode == 0x9:
                        client.sendall(bytes((0x8A, len(payload))) + payload)
                        continue
                    if opcode == 0x8:
                        raise ChaosError("slow consumer websocket closed during setup")
                    if opcode == 0x1:
                        value = json.loads(payload.decode("utf-8"))
                        if isinstance(value, dict):
                            return value

            send_json({"type": "hello", "clientId": client_id, "clientType": "cli",
                       "protocolVersion": 1,
                       "auth": {"kind": "localCredential", "token": token}})
            status = receive_json()
            if status.get("message", status).get("type") != "status":
                raise ChaosError("slow consumer authentication failed")
            send_json({"type": "session", "message": {
                "type": "agent.timeline.set_subscription.request", "requestId": "subscribe",
                "agentIds": [agent_id],
            }})
            ack = receive_json().get("message", {})
            if ack.get("type") != "agent.timeline.set_subscription.response":
                raise ChaosError("slow consumer subscription failed")
            client.settimeout(None)
            return client
        except BaseException:
            client.close()
            raise

    def start(self, home: Path, port: int) -> dict[str, Any]:
        result = self.command(home, ["daemon", "start", "--listen", f"127.0.0.1:{port}",
                                     "--timeout", "20", "--json"], timeout=35)
        try:
            started = json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            raise ChaosError("daemon start returned invalid JSON") from exc
        info = read_owned_daemon(home, port)
        if started.get("pid") not in (None, info["pid"]):
            raise ChaosError("daemon start returned a different process identity")
        return started

    def kill_and_restart(self, home: Path, port: int) -> dict[str, Any]:
        info = read_owned_daemon(home, port)
        pid = int(info["pid"])
        before_identity = _proc_identity(pid)
        if before_identity is None:
            raise ChaosError("daemon disappeared before injected kill")
        os.kill(pid, signal.SIGKILL)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if _proc_identity(pid) != before_identity:
                break
            time.sleep(0.025)
        else:
            raise ChaosError("SIGKILL did not retire the verified daemon")
        started = self.start(home, port)
        recovered = read_owned_daemon(home, port)
        new_identity = _proc_identity(int(recovered["pid"]))
        if new_identity is None or new_identity[1] == before_identity[1]:
            raise ChaosError("daemon restart did not publish a new process identity")
        return {"old_pid": pid, "new_pid": int(recovered["pid"]),
                "listen": recovered["listen"], "start_action": started.get("action", "unknown")}

    def cleanup_daemon(self, home: Path, port: int) -> bool:
        try:
            info = read_owned_daemon(home, port)
        except ChaosError:
            pid_file = home / "paseo.pid"
            if not pid_file.exists():
                return True
            try:
                stale_pid = int(json.loads(pid_file.read_text())["pid"])
            except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
                return False
            # A dead/stale owner needs no signal. A live PID with bad metadata
            # is deliberately left untouched and reported as unclean.
            return _proc_identity(stale_pid) is None
        pid = int(info["pid"])
        identity = _proc_identity(pid)
        if identity is None:
            return True
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            return True
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if _proc_identity(pid) != identity:
                return True
            time.sleep(0.025)
        if _proc_identity(pid) != identity:
            return True
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            return True
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if _proc_identity(pid) != identity:
                return True
            time.sleep(0.025)
        return _proc_identity(pid) != identity

    def run_once(self) -> dict[str, Any]:
        started_at = time.monotonic()
        before_fd = fd_count()
        phases: list[dict[str, Any]] = []
        with tempfile.TemporaryDirectory(prefix="rust-paseo-chaos-") as root:
            root_path = Path(root).resolve()
            home = root_path / "home"
            home.mkdir(mode=0o700)
            port = reserve_loopback_port()
            if home == PRODUCTION_HOME.resolve() or port == PRODUCTION_PORT:
                raise ChaosError("isolation guard rejected generated home or port")
            self._install_offline_pi_peer(root_path)
            daemon_started = False
            cleanup_ok = True
            try:
                self.start(home, port)
                daemon_started = True
                daemon_info = read_owned_daemon(home, port)
                child_baseline = child_process_count(int(daemon_info["pid"]))
                phase = self.create_cancel_burst(home)
                child_after_burst = child_process_count(int(daemon_info["pid"]))
                phase["daemon_children_before"] = child_baseline
                phase["daemon_children_after"] = child_after_burst
                if child_baseline is None or child_after_burst is None:
                    phase["status"] = "failed"
                    phase["child_process_leak"] = None
                elif child_after_burst > child_baseline:
                    phase["status"] = "failed"
                    phase["child_process_leak"] = True
                phases.append(phase)
                phase = self.corrupt_timeline_recovery(home)
                phases.append(phase)
                restart_started = time.monotonic()
                details = self.kill_and_restart(home, port)
                info = read_owned_daemon(home, port)
                phases.append({"name": "sigkill_restart", "status": "passed",
                               "restart": details, "daemon_fd_after_recovery": fd_count(info["pid"]),
                               "elapsed_seconds": round(time.monotonic() - restart_started, 3)})
                phases.append(self.slow_consumer_storm(home, port))
            finally:
                cleanup_started = time.monotonic()
                self.provider_path = None
                if daemon_started:
                    try:
                        self.command(home, ["daemon", "stop", "--timeout", "5", "--json"], timeout=10)
                    except (ChaosError, subprocess.TimeoutExpired):
                        pass
                cleanup_ok = self.cleanup_daemon(home, port)
            phases.append({"name": "daemon_cleanup", "status": "passed" if cleanup_ok else "failed",
                           "elapsed_seconds": round(time.monotonic() - cleanup_started, 3)})
        leak_check_started = time.monotonic()
        after_fd = fd_count()
        fd_delta = None if before_fd is None or after_fd is None else after_fd - before_fd
        phases.append({"name": "resource_leak_check",
                       "status": "passed" if fd_delta is not None and fd_delta <= 1
                       and self._active_cli_children == 0 else "failed",
                       "harness_fd_delta": fd_delta,
                       "active_cli_children_after": self._active_cli_children,
                       "elapsed_seconds": round(time.monotonic() - leak_check_started, 3)})
        for phase in phases:
            phase.setdefault("seed", self.seed)
            phase.setdefault("iterations", 1)
            phase.setdefault("errors", 0)
            phase.setdefault("elapsed_seconds", 0.0)
        return {
            "seed": self.seed,
            "elapsed_seconds": round(time.monotonic() - started_at, 3),
            "scenarios": phases,
            "resources": {"harness_fd_before": before_fd, "harness_fd_after": after_fd,
                            "harness_fd_delta": fd_delta,
                           "cli_commands": self.commands,
                           "active_cli_children_after": self._active_cli_children,
                           "peak_cli_children": self._peak_cli_children},
        }


def _recv_exact(client: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        chunk = client.recv(size - len(chunks))
        if not chunk:
            raise ChaosError("slow consumer websocket closed during setup")
        chunks.extend(chunk)
    return bytes(chunks)


def write_report(path: Path, report: dict[str, Any]) -> None:
    path = path.expanduser().resolve()
    production_home = PRODUCTION_HOME.resolve()
    if path == production_home or production_home in path.parents:
        raise ChaosError("refusing to write chaos report inside production Paseo home")
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    descriptor = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as output:
        output.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
    os.replace(temp_path, path)


def _campaign_report(runner: IsolatedRun, iterations: int, duration_hours: float,
                    reports: list[dict[str, Any]], *, elapsed_seconds: float = 0) -> dict[str, Any]:
    complete = len(reports) >= iterations and elapsed_seconds >= duration_hours * 3600
    passed = all(phase["status"] == "passed" for report in reports
                 for phase in report["scenarios"])
    skipped = sorted({phase["name"] for report in reports for phase in report["scenarios"]
                      if phase["status"] == "skipped"})
    return {"schema_version": 1, "seed": runner.seed, "passed": passed,
            "acceptance_eligible": complete and passed and not skipped, "skipped_scenarios": skipped,
            "complete": complete, "iterations_requested": iterations,
            "campaign_elapsed_seconds": elapsed_seconds,
            "iterations": len(reports), "duration_hours_requested": duration_hours,
            "reports": reports.copy(),
            "scenario_counts": {name: sum(phase["name"] == name for report in reports
                                          for phase in report["scenarios"])
                                for name in ("agent_create_cancel_burst", "corrupt_timeline_recovery",
                                             "sigkill_restart", "slow_consumer_storm")}}


def run_campaign(runner: IsolatedRun, iterations: int, duration_hours: float,
                 on_iteration: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    if (iterations < 1 or not math.isfinite(duration_hours)
            or duration_hours < 0 or duration_hours > 168):
        raise ChaosError("iterations must be positive and duration-hours finite between 0 and 168")
    started = time.monotonic()
    minimum_seconds = duration_hours * 3600
    reports = []
    while len(reports) < iterations or time.monotonic() - started < minimum_seconds:
        reports.append(runner.run_once())
        if on_iteration is not None:
            on_iteration(_campaign_report(runner, iterations, duration_hours, reports,
                                          elapsed_seconds=time.monotonic() - started))
        if time.monotonic() - started < minimum_seconds:
            time.sleep(runner.rng.uniform(0.05, 0.5))
    return _campaign_report(runner, iterations, duration_hours, reports,
                            elapsed_seconds=time.monotonic() - started)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="rust-paseo executable")
    parser.add_argument("--report", type=Path, default=Path("chaos-report.json"))
    parser.add_argument("--seed", type=int)
    parser.add_argument("--burst-size", type=int, default=8)
    parser.add_argument("--iterations", type=int, default=1)
    parser.add_argument("--duration-hours", type=float, default=0,
                        help="repeat isolated rounds for up to 168 hours (7 days)")
    args = parser.parse_args(argv)
    seed = args.seed if args.seed is not None else random.SystemRandom().randrange(1 << 63)
    try:
        runner = IsolatedRun(args.binary, seed, args.burst_size)
        report = run_campaign(
            runner, args.iterations, args.duration_hours,
            on_iteration=lambda partial: write_report(args.report, partial),
        )
        write_report(args.report, report)
        print(json.dumps(report, sort_keys=True))
        return 0 if report["passed"] else 1
    except (ChaosError, OSError, subprocess.TimeoutExpired) as exc:
        report = {"schema_version": 1, "seed": seed, "passed": False,
                  "error": type(exc).__name__, "message": str(exc), "scenarios": []}
        write_report(args.report, report)
        print(json.dumps(report, sort_keys=True))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
