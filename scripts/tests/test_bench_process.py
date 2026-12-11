"""Owned process-tree cleanup, including a group leader that exits first.

The Linux subreaper runs only inside each isolated test helper. It lets the test
reap its own orphaned grandchild without leaving a zombie for the host's init.
No daemon, network listener, production home or Provider is used.
"""

import asyncio
import ctypes
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))

from benchlib.process import isolated_env, run_owned, spawn_owned, stop_child

PEER = """
import os, pathlib, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))
time.sleep(30)
"""

LEADER = """
import pathlib, subprocess, sys, time
sink = subprocess.DEVNULL if sys.argv[3] == 'exit_on_term' else None
subprocess.Popen([sys.executable, '-B', '-c', sys.argv[1], sys.argv[2]],
                 stdout=sink, stderr=sink)
ready = pathlib.Path(sys.argv[2])
while not ready.exists() or not ready.stat().st_size:
    time.sleep(0.01)
if sys.argv[3] == 'cancel_after_exit':
    sys.exit(0)
print('ready', flush=True)
time.sleep(30)
"""


async def wait_ready(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.01)


async def reap_peer(pid):
    deadline = asyncio.get_running_loop().time() + 2
    while asyncio.get_running_loop().time() < deadline:
        try:
            found, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            found = 0  # The group leader may not have exited/reparented it yet.
        if found:
            return status
        await asyncio.sleep(0.01)
    return None


async def process_tree_case(mode):
    # PR_SET_CHILD_SUBREAPER is confined to this short-lived test helper process.
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise RuntimeError("test_subreaper_unavailable")
    with tempfile.TemporaryDirectory(prefix="paseo-process-tree-") as directory:
        root = Path(directory)
        env = isolated_env(root)
        ready = root / "peer.pid"
        argv = [sys.executable, "-B", "-c", LEADER, PEER, str(ready), mode]
        child = request = peer_pid = None
        reaped = False
        cancelled = False
        try:
            if mode == "cancel_after_exit":
                async def tracked_spawn(*args, **kwargs):
                    nonlocal child
                    child = await spawn_owned(*args, **kwargs)
                    return child

                with patch("benchlib.process.spawn_owned", tracked_spawn):
                    request = asyncio.create_task(run_owned(argv, root, env))
                    await wait_ready(lambda: child is not None and child.returncode == 0
                                     and ready.exists() and ready.stat().st_size > 0)
                    peer_pid = int(ready.read_text())
                    if request.done():
                        raise RuntimeError("test_inherited_pipe_not_held")
                    request.cancel()
                    try:
                        await asyncio.wait_for(request, 4)
                    except asyncio.CancelledError:
                        cancelled = True
                    if not cancelled:
                        raise RuntimeError("test_cancellation_not_propagated")
            else:
                child = await spawn_owned(argv, root, env)
                if await asyncio.wait_for(child.stdout.readline(), 5) != b"ready\n":
                    raise RuntimeError("test_tree_not_ready")
                peer_pid = int(ready.read_text())
                await asyncio.wait_for(stop_child(child), 4)
            status = await reap_peer(peer_pid)
            reaped = status is not None
            if not reaped:
                raise RuntimeError("descendant_still_running")
            if not os.WIFSIGNALED(status) or os.WTERMSIG(status) != signal.SIGKILL:
                raise RuntimeError("descendant_not_killed")
            try:
                os.killpg(child.pid, 0)
            except ProcessLookupError:
                pass
            else:
                raise RuntimeError("owned_group_still_exists")
            # An inherited stdout pipe must also close once the peer is gone.
            await asyncio.wait_for(child.stdout.read(), 1)
            return {"mode": mode, "leader_reaped": child.returncode is not None,
                    "descendant_reaped": reaped, "owned_group_gone": True,
                    "cancellation_propagated": cancelled}
        finally:
            # Also clean up under the buggy implementation when a regression fails.
            if child:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            if request and not request.done():
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)
            if child:
                await asyncio.wait_for(child.wait(), 2)
            if peer_pid is None and ready.exists() and ready.stat().st_size:
                peer_pid = int(ready.read_text())
            if peer_pid is not None and not reaped:
                await reap_peer(peer_pid)


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux process-group/subreaper regression")
class ProcessTreeTests(unittest.TestCase):
    def check_case(self, mode):
        with tempfile.TemporaryDirectory(prefix="paseo-process-test-") as directory:
            result = subprocess.run(
                [sys.executable, "-B", str(Path(__file__).resolve()), "--tree-case", mode],
                cwd=directory, env=isolated_env(Path(directory)), capture_output=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stdout.decode())
        report = json.loads(result.stdout)
        self.assertTrue(report["leader_reaped"])
        self.assertTrue(report["descendant_reaped"])
        self.assertTrue(report["owned_group_gone"])
        self.assertEqual(report["cancellation_propagated"], mode == "cancel_after_exit")

    def test_cancelled_cli_reaps_peer_after_group_leader_already_exited(self):
        self.check_case("cancel_after_exit")

    def test_leader_exit_during_sigterm_does_not_skip_uncooperative_peer(self):
        self.check_case("exit_on_term")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--tree-case":
        try:
            print(json.dumps(asyncio.run(process_tree_case(sys.argv[2]))))
        except (RuntimeError, OSError, ValueError, asyncio.TimeoutError):
            print(json.dumps({"error": "process_tree_cleanup_failed"}))
            sys.exit(1)
    else:
        unittest.main()
