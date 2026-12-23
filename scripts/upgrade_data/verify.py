#!/usr/bin/env python3
"""RP-9E: check a single offline agent across old → candidate → old paths."""
import argparse
import asyncio
import ctypes
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import sys
import tempfile
import uuid

SCRIPTS = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(SCRIPTS))
from artifact_pin.pin import pinned_cli
from benchlib.process import isolated_env, run_owned
from benchlib.real import PaseoSession
from benchlib.websocket import WebSocketError
from cli_history.oracle import CheckError
from upgrade_data.history import History, STAGES, turn
from upgrade_drain.loopback import launch, require
from upgrade_drain.probes import probe, reason
from upgrade_revert.verify import restart


async def reap_descendants():
    # Called only after the foreground daemon and all CLI readers have been
    # waited for. Provider supervisors can have their own process groups.
    async with asyncio.timeout(5):
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return
            if not pid:
                await asyncio.sleep(0.02)


def install_peer(root):
    # Both upgrade fixtures set PATH to this private directory. Populate it
    # before the first agent request; never add the host's tool directories.
    commands = root / "empty-bin"
    commands.mkdir(mode=0o700)
    peer = commands / "pi"
    shutil.copyfile(SCRIPTS / "cli_history" / "peer.py", peer)
    peer.chmod(0o500)
    env = isolated_env(root)
    env["PATH"] = str(commands)
    return env


async def append(session, agent, prompt):
    ack = await session.request({"type": "send_agent_message_request", "agentId": agent,
                                 "messageId": prompt["messageId"], "text": prompt["text"]})
    require(ack.get("agentId") == agent and ack.get("accepted") is True, "prompt_not_accepted")
    async with asyncio.timeout(10):
        while True:
            reply = await session.request({"type": "fetch_agent_request", "agentId": agent})
            info = reply["agent"]
            require(info["id"] == agent and info["status"] in ("running", "idle"), "turn_failed")
            if info["status"] == "idle":
                return
            await asyncio.sleep(0.025)


async def exercise(root, old, candidate, report):
    token = secrets.token_urlsafe(32)
    history = History(str(uuid.uuid4()))
    home = root / "paseo"
    previous = None

    async def logs(tail):
        args = [] if tail is None else ["--tail", str(tail)]
        async with asyncio.timeout(8):
            data = await run_owned([old.path, "--home", home, "--json", "logs", history.agent,
                                    *args], root, env)
        return json.loads(data)

    for phase, numbers in STAGES:
        report.update(phase=phase, step="start")
        binary = candidate if phase == "candidate" else old
        stage = {"phase": phase, "path": "candidate" if binary is candidate else "old"}
        report["stages"].append(stage)
        exits = {}
        # launch creates a fresh home. restart checks the previous exit and
        # reopens that home without replacing config, credentials or server ID.
        context = (launch(binary.path, root, token, exits) if previous is None else
                   restart(binary.path, root, previous, exits))
        try:
            async with context as daemon:
                if previous is None:
                    env = install_peer(root)
                await probe(daemon.endpoint, token, daemon)
                stage["version"] = daemon.version
                # Use a selective timeline connection for writes, so unsolicited
                # stream events cannot stand in for a subsequent history read.
                session = await PaseoSession.connect(daemon.endpoint, token)
                try:
                    if previous is None:
                        report["step"] = "create"
                        reply = await session.request({"type": "agent.create.request",
                            "agentId": history.agent, "config": {"provider": "pi", "cwd": str(root)}})
                        require(reply["agent"]["id"] == history.agent, "wrong_agent")
                    report["step"] = "read_before"
                    stage["before"] = await history.snapshot(session, logs)
                    for number in numbers:
                        report["step"] = f"append_{number}"
                        messages = turn(phase, number)
                        await append(session, history.agent, messages[0])
                        history.expected.extend(messages)
                    report["step"] = "read_after"
                    stage["after"] = await history.snapshot(session, logs)
                    stage["appended"] = stage["after"]["items"] - stage["before"]["items"]
                finally:
                    await session.close()
                report["step"] = "shutdown"
                await daemon.retire()
        finally:
            report["cleanup"]["daemon_exits"][phase] = next(iter(exits.values()), None)
            await reap_descendants()
        require(list(exits.values()) == [0] and not os.path.lexists(home / "paseo.pid"),
                "incomplete_shutdown")
        previous = daemon

    first, second, last = (stage["version"] for stage in report["stages"])
    require(first == last, "rollback_version_changed")
    if old.sha256 == candidate.sha256:
        require(first == second, "same_build_version_changed")
        report["scope"] = "path_switch_only"
    elif first == second:
        report["scope"] = "same_version_distinct_builds"
    else:
        report["scope"] = "cross_version_pair"


async def run(args, report):
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, interrupt)
    # Linux PR_SET_CHILD_SUBREAPER: never hand a still-running peer to init.
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, "subreaper_unavailable")
    async with asyncio.timeout(90):
        temporary = tempfile.TemporaryDirectory(prefix="upgrade-data-", dir="/tmp")
        root = Path(temporary.name)
        try:
            with (temporary, pinned_cli(args.binary, parent=root) as old,
                  pinned_cli(args.candidate or old.path, parent=root) as candidate):
                require(not old.path.samefile(candidate.path), "paths_not_distinct")
                report["sha256"] = {"old": old.sha256, "candidate": candidate.sha256}
                await exercise(root / "run", old, candidate, report)
        finally:
            report["cleanup"]["temp_removed"] = not root.exists()
        require(report["cleanup"]["temp_removed"], "temporary_files_left")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="trusted local rust-paseo executable")
    parser.add_argument("--candidate", type=Path, help="optional second trusted local build")
    args = parser.parse_args()
    report = {"ok": False, "phase": "pin", "cross_version_tested": False, "logs_cli": "old",
              "stages": [], "cleanup": {"daemon_exits": {}}}
    try:
        asyncio.run(run(args, report))
    except (Exception, asyncio.CancelledError, KeyboardInterrupt) as error:
        # No paths, credentials, arbitrary JSON or subprocess output.
        report["error"] = (str(error) if isinstance(error, (CheckError, WebSocketError))
                           else reason(error))
    else:
        del report["step"]
        report.update(ok=True, phase="complete", cross_version_tested=report["scope"] == "cross_version_pair")
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
