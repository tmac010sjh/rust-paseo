#!/usr/bin/env python3
"""Real CLI + temporary systemd deployment regression. Never selects a live root.

Run explicitly with --binary from an isolated release build; requires sudo -n
for a uniquely named transient unit. The separate session smoke uses only an
isolated local Pi fixture, never an external model.
"""
from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import errno
import importlib.util
import io
import json
import os
from pathlib import Path
import pwd
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import run_owned
from benchlib.real import ProbeTarget

SPEC = importlib.util.spec_from_file_location("release_deploy", Path(__file__).parents[1] / "release/deploy.py")
deploy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(deploy)


def run(args, *, check=True, **kwargs):
    return subprocess.run([str(arg) for arg in args], capture_output=True, text=True,
                          timeout=60, check=check, **kwargs)


def package(root: Path, binary: Path, commit: str) -> tuple:
    archive = root / f"{commit}.tar.gz"
    build = f"Source commit: {commit}\nTarget: {deploy.TARGETS[deploy.platform.machine()][1]}\n".encode()
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(binary, arcname=deploy.BINARY, recursive=False)
        member = tarfile.TarInfo("BUILD.txt")
        member.mode, member.size = 0o644, len(build)
        tar.addfile(member, io.BytesIO(build))
    return archive, deploy.digest(archive), commit


class OfflinePeer(ProbeTarget):
    async def prepare(self):
        # The temporary daemon must never resolve a host provider from PATH.
        directory = self.root / "bin"
        directory.mkdir(mode=0o700)
        (directory / "python3").symlink_to(sys.executable)
        fixture = Path(__file__).resolve().parents[2] / "crates/paseo-providers/tests/fixtures/fake_pi.py"
        shutil.copyfile(fixture, directory / "pi")
        (directory / "pi").chmod(0o700)
        self.prompts = self.root / "prompts.jsonl"
        self.env.update(PATH=str(directory), FAKE_PI_CASE="multi", FAKE_PROMPT_LOG=str(self.prompts))


async def exercise_peer(binary: Path):
    """Run against the repaired entry without adding a provider to the systemd unit."""
    peer = OfflinePeer("rust", binary)
    try:
        await peer.start()
        response = await peer.control.request({
            "type": "send_agent_message_request", "agentId": peer.agent_id, "text": "hang",
        }, timeout=10)
        assert response.get("accepted") is True
        stopped = await asyncio.wait_for(run_owned(
            [str(binary), "--home", str(peer.home), "stop", peer.agent_id, "--json"],
            peer.root, peer.env,
        ), 15)
        assert json.loads(stopped)["agentIds"] == [peer.agent_id]
        assert [json.loads(line) for line in peer.prompts.read_text().splitlines()] == ["hang"]
    finally:
        await peer.stop()


def exercise(binary: Path) -> dict:
    deploy.verify_binary(binary)
    run(["sudo", "-n", "true"])
    started = time.monotonic()
    report = {"validation_scope": "Isolated CLI and transient systemd deployment regression",
              "binary_sha256": deploy.digest(binary), "enoent_after_repair": 0,
              "exec_203_after_repair": 0}
    # Everything on disk belongs to this test, including daemon credentials;
    # only boolean health/state/counts go into the report.
    with tempfile.TemporaryDirectory(prefix="paseo-deploy-live-") as tmp:
        root = Path(tmp)
        home = root / "home"
        home.mkdir()
        d = deploy.Deployment(root / "deployment")
        packages = [package(root, binary, c * 40) for c in "abc"]
        unit = f"rust-paseo-deploy-test-{uuid.uuid4().hex}.service"
        service = deploy.Service(unit, home)
        service.systemctl = ["sudo", "-n", "systemctl"]
        env = {"HOME": str(home), "PASEO_HOME": str(home), "PATH": "/usr/bin:/bin"}

        def cli(*args):
            return run([d.binary, "--home", home, *args], env=env, cwd=home)

        def properties():
            result = run([*service.systemctl, "show", unit, "-p", "MainPID", "-p", "ActiveState",
                          "-p", "SubState", "-p", "ExecMainStatus", "-p", "NRestarts"])
            return dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)

        try:
            d.root.mkdir()
            d.current.symlink_to("missing-version")
            try:
                cli("stop", "00000000-0000-0000-0000-000000000001")
                raise AssertionError("broken entry unexpectedly started")
            except FileNotFoundError as error:
                assert error.errno == errno.ENOENT
                report["red_cli_errno"] = error.errno
            report["broken_entry"] = {"current": deploy.file_state(d.current),
                                      "binary": deploy.snapshot(d.binary)}
            assert report["broken_entry"]["current"]["symlink"] == "missing-version"
            assert report["broken_entry"]["binary"]["errno"] == errno.ENOENT
            # systemd-run resolves its executable before creating a unit. Make
            # it pass that client-side check, then remove ONLY this temporary
            # legacy fixture in ExecStartPre to exercise systemd's execve.
            legacy_binary = d.root / "missing-version" / deploy.BINARY
            legacy_binary.parent.mkdir()
            shutil.copyfile("/usr/bin/true", legacy_binary)
            legacy_binary.chmod(0o755)
            # A long-delay transient timer keeps this temporary service loaded
            # across reset-failed, just as an installed unit file would. The
            # test starts it explicitly and removes BOTH units in finally.
            startup = run(["sudo", "-n", "systemd-run", "--quiet", f"--unit={unit}",
                 "--on-active=1h",
                 f"--uid={pwd.getpwuid(os.getuid()).pw_name}", f"--gid={os.getgid()}",
                 "--property=Type=exec", "--property=Restart=no", "--property=TimeoutStopSec=20",
                 f"--property=ExecStartPre=/usr/bin/rm -f {legacy_binary}",
                 f"--property=WorkingDirectory={home}", f"--property=Environment=HOME={home}",
                 f"--property=Environment=PASEO_HOME={home}", "--property=Environment=PATH=/usr/bin:/bin",
                 "--", d.binary, "--home", home, "daemon", "start", "--foreground",
                 "--listen", "127.0.0.1:0", "--json"])
            startup = run([*service.systemctl, "start", unit], check=False)
            state = properties()
            assert state["ExecMainStatus"] == "203", (state, startup.stderr)
            report["red_systemd_exec_status"] = 203

            # Repairs the broken entry AND restarts the explicitly named unit.
            d.install(*packages[0], service)
            service.wait_healthy(d.binary)
            report["repaired_daemon"] = properties()["ActiveState"] == "active"
            assert report["repaired_daemon"], "repaired daemon must be active"
            asyncio.run(exercise_peer(d.binary))
            report["isolated_offline_agent_stopped"] = True
            report["repaired_entry"] = {"current": deploy.file_state(d.current),
                                        "binary": deploy.snapshot(d.binary)}
            pid = properties()["MainPID"]
            old = deploy.digest(d.binary)
            missing = (root / "missing.tar.gz", "0" * 64, "a" * 40)
            invalid = root / "invalid.tar.gz"
            invalid.write_bytes(b"not an archive")
            # Each failure must occur before any service restart/stop.
            for candidate in (missing, (invalid, deploy.digest(invalid), "a" * 40),
                              (packages[1][0], "0" * 64, "b" * 40)):
                try:
                    d.install(*candidate, service)
                    raise AssertionError("invalid release was accepted")
                except (deploy.DeployError, OSError, tarfile.TarError):
                    pass
                assert deploy.digest(d.binary) == old
                assert properties()["MainPID"] == pid
                service.wait_healthy(d.binary)
            report["rejected_packages_without_restart"] = 3

            barrier = threading.Barrier(3)
            published = threading.Event()

            def reader():
                barrier.wait(timeout=10)
                calls = 0
                deadline = time.monotonic() + 180
                while calls < 400 or not published.is_set():
                    assert time.monotonic() < deadline, "concurrent deployment did not finish"
                    assert "rust-paseo " in cli("--version").stdout
                    calls += 1
                return calls

            def publisher():
                barrier.wait(timeout=10)
                installs = 0
                try:
                    for i in range(9):
                        d.install(*packages[i % 3], service)
                        assert properties()["ExecMainStatus"] != "203"
                        installs += 1
                    return installs
                finally:
                    published.set()

            def cleaner():
                barrier.wait(timeout=10)
                for _ in range(15):
                    run([sys.executable, deploy.__file__, "--root", d.root, "prune", "--keep", "0"])

            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                futures = [pool.submit(fn) for fn in (reader, publisher, cleaner)]
                results = [future.result(timeout=180) for future in futures]
            report["concurrent_cli_calls"] = results[0]
            report["concurrent_installs_and_restarts"] = results[1]
            assert results[0] >= 400 and results[1] == 9
            d.prune(keep=0)
            events = [json.loads(line) for line in (d.root / "deploy.jsonl").read_text().splitlines()]
            removed = sum(len(event.get("removed", [])) for event in events)
            assert removed > 0
            report["versions_pruned"] = removed
            service.restart(d.binary)
            assert properties()["ExecMainStatus"] != "203"
            service.wait_healthy(d.binary)
            report["healthy_after_concurrent_switch_and_prune"] = True

            # Native ELF that passes CLI preflight but fails daemon startup.
            # This exercises the real systemd failure and recovery, not a mock.
            bad_daemon = root / "daemon-fails"
            source = ('#include <stdio.h>\n#include <string.h>\n'
                      'int main(int n,char **v){if(n==2&&!strcmp(v[1],"--version"))'
                      '{puts("rust-paseo injected");return 0;}'
                      'if(n==2&&!strcmp(v[1],"--help")){puts("Usage: rust-paseo");return 0;}'
                      'return 78;}\n')
            run(["cc", "-x", "c", "-o", bad_daemon, "-"], input=source)
            candidate = package(root, bad_daemon, "d" * 40)
            before = deploy.digest(d.binary)
            try:
                d.install(*candidate, service)
                raise AssertionError("failed daemon startup was accepted")
            except deploy.DeployError:
                pass
            assert deploy.digest(d.binary) == before
            service.wait_healthy(d.binary)
            assert properties()["ActiveState"] == "active"
            report["restart_failure_restored_verified_daemon"] = True
            d.rollback(service)
            service.wait_healthy(d.binary)
            report["explicit_rollback_healthy"] = True

            # stop --all exercises the original agent-control command without
            # creating any agent/provider session or consuming real quota.
            cli("stop", "--all", "--json")
            report["agent_stop_command_started"] = True
            service.wait_healthy(d.binary)
            report["final_daemon_running"] = properties()["ActiveState"] == "active"
            assert report["final_daemon_running"], "final daemon must be active before stop"
            report["final_entry"] = {"current": deploy.file_state(d.current),
                                     "binary": deploy.snapshot(d.binary)}
            assert report["final_entry"]["current"]["symlink"] == "entry"
            assert report["final_entry"]["binary"]["executable"]
            assert report["final_entry"]["binary"]["interpreter_executable"]
            report["deployment_actions"] = [json.loads(line)["action"] for line in
                                             (d.root / "deploy.jsonl").read_text().splitlines()]
            stopped = json.loads(cli("daemon", "stop", "--timeout", "10", "--json").stdout)
            assert stopped["action"] == "stopped", stopped
            report["daemon_stop_command_succeeded"] = True
        finally:
            run([*service.systemctl, "stop", unit.removesuffix(".service") + ".timer"], check=False)
            run([*service.systemctl, "stop", unit], check=False)
            run([*service.systemctl, "reset-failed", unit], check=False)
    report.update(overall_passed=True, seconds=round(time.monotonic() - started, 3))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = exercise(args.binary.resolve(strict=True))
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
