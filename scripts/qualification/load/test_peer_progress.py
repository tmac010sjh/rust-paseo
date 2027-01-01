"""Independent offline Pi heartbeat evidence. None of these controls qualifies a release."""
from contextlib import ExitStack
import asyncio
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from checks import FROZEN, PEER, peer_progress, summarize_peers, validate_report
from benchlib.integrity import atomic_epoch
from benchlib.process import isolated_env
from benchlib.release import ReleaseTarget, WebSocketError
from observe import PeerObserver


def progress_row():
    return {"benchmark_target": {"provider": "pi", "provider_driver": "same_offline_rpc_subprocess",
                                 "direct_timeline_injection": False},
            "stream_diagnostics": {"by_agent": {str(i): {"source": {"emitted": 6100}} for i in range(10)}},
            "observation": {"rss_since_stream_epoch": [[t, 25] for t in range(306)],
                            "peer_progress": [[t, t + .01, [[20 * t, t] for _ in range(10)]]
                                              for t in range(5, 305)]}}


def blocked_pipe_control(root):
    """Hold one real peer's stdout until stale, then drain it before shutdown."""
    peer = shutil.copyfile(PEER, root / "peer.py")
    (root / "stream-config.json").write_text(json.dumps(FROZEN))
    observer = PeerObserver()
    with ExitStack() as stack:
        rd, wr = os.pipe()
        reader = stack.enter_context(os.fdopen(rd, "rb", buffering=0))
        writer = stack.enter_context(os.fdopen(wr, "wb", buffering=0))
        # Leave room for the first event even on systems with large pages.
        capacity = fcntl.fcntl(wr, fcntl.F_SETPIPE_SZ, 4096)
        writer.write(b" " * (capacity - 2048))
        os.set_blocking(rd, False)
        children = []
        for index in range(FROZEN["agents"]):
            child = stack.enter_context(subprocess.Popen(
                [sys.executable, "-B", peer], cwd=root, env=isolated_env(root), stdin=subprocess.PIPE,
                stdout=writer if index == 0 else subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            stack.callback(child.kill)  # Popen.__exit__ waits, even if a control failed.
            children.append(child)
            prompt = {"type": "prompt", "id": "test", "message": f"bench-stream:{index}"}
            child.stdin.write((json.dumps(prompt) + "\n").encode())
            child.stdin.flush()
        writer.close()
        deadline = time.monotonic() + 5
        while len(list(root.glob("peer-state-*.json"))) != len(children):
            if time.monotonic() > deadline:
                raise TimeoutError("peer_not_ready")
            time.sleep(.02)
        epoch = time.monotonic() + .1
        atomic_epoch(root, epoch)
        time.sleep(max(0, epoch + FROZEN["warmup"] - time.monotonic()))
        observer.sample(root, epoch, time.monotonic())
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            reader.read(65536)
            time.sleep(.02)
            state = observer.read(root, 0, epoch)
            if state and state[0] >= 100 and time.monotonic() - epoch - state[1] < 1:
                break
        else:
            raise TimeoutError("peer_not_recovered")
        observer.sample(root, epoch, time.monotonic())
        final = {str(i): {"source": {"emitted": observer.read(root, i, epoch)[0]}}
                 for i in range(len(children))}
        times = [sample[0] for sample in observer.samples] + [time.monotonic() - epoch]
        for child in children:
            child.stdin.close()
        while any(child.poll() is None for child in children):
            reader.read(65536)
            if time.monotonic() > deadline + 3:
                raise TimeoutError("peer_not_reaped")
            time.sleep(.02)
        if any(child.returncode for child in children):
            raise RuntimeError("peer_exit_failed")
    windows = list(zip(times, times[1:]))
    return (summarize_peers(observer.samples, windows, final),
            summarize_peers(observer.samples[-1:], windows[-1:], final))


class PeerShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def test_final_state_precedes_directory_removal(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = ReleaseTarget("rust")
            target.root = Path(tmp) / "probe"
            target.root.mkdir()
            peer = await asyncio.create_subprocess_exec(
                sys.executable, "-I", "-S", "-c",
                "import sys; from pathlib import Path; sys.stdin.read(1); "
                "Path('peer-state-0.json').write_text('done')",
                cwd=target.root, stdin=asyncio.subprocess.PIPE)
            try:
                journal = target.root / "peer-processes.jsonl"
                journal.write_text(json.dumps({"kind": "spawn", "pid": peer.pid}) + "\n")
                cleanup = asyncio.create_task(target.stop())
                try:
                    await asyncio.sleep(0.05)
                    self.assertTrue(target.root.is_dir())
                    peer.stdin.close()
                    self.assertEqual(await asyncio.wait_for(peer.wait(), 2), 0)
                finally:
                    await cleanup
                self.assertFalse(target.root.exists())
            finally:
                if peer.returncode is None:
                    peer.kill()
                    await peer.wait()

    async def test_live_peer_fails_without_removing_or_signalling(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = ReleaseTarget("rust")
            target.root = Path(tmp) / "probe"
            target.root.mkdir()
            target.peer_pids = [os.getpid()]
            (target.root / "peer-processes.jsonl").write_text("")
            with self.assertRaisesRegex(WebSocketError, "provider_process_leaked"):
                await asyncio.wait_for(target.stop(), 5)
            self.assertTrue(target.root.is_dir())

    async def test_no_peer_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = ReleaseTarget("rust")
            target.root = Path(tmp) / "probe"
            target.root.mkdir()
            await target.stop()
            self.assertFalse(target.root.exists())


class PeerProgressTests(unittest.TestCase):
    def test_real_blocked_output_is_still_visible_after_recovery(self):
        with tempfile.TemporaryDirectory() as temp:
            complete, end_only = blocked_pipe_control(Path(temp))
        self.assertTrue(end_only["ok"])
        self.assertFalse(complete["ok"])
        failures = {k: v["first_failure"] for k, v in complete["sources"].items() if v["first_failure"]}
        self.assertEqual(set(failures), {"0"})
        self.assertEqual(failures["0"]["reason"], "stale_state")
        self.assertGreater(complete["sources"]["0"]["last_emitted"], failures["0"]["emitted"])

    def test_snapshots_match_the_observation_window_and_cover_every_source(self):
        row = progress_row()
        self.assertTrue(validate_report(row)["checks"]["offline_pi"])
        self.assertEqual(peer_progress(row)["samples"], 300)
        for invalid in ([], None, [5, 5.1, []], [5, 305, []], [5, 6.1, []], [5, 5.1, [None] * 10],
                        [5.1, 5.2, [[99, 5]] * 10], [5, 5.1, [[99, 5]] * 9], [5, 5.1, [[99, 5.2]] * 10]):
            with self.subTest(invalid=invalid):
                row["observation"]["peer_progress"][0] = invalid
                self.assertFalse(validate_report(row)["checks"]["offline_pi"])
        row = progress_row()
        row["observation"]["peer_progress"][-1] = [304, 305, []]
        self.assertEqual(peer_progress(row)["samples"], 299)
        self.assertTrue(peer_progress(row)["ok"])
        row["observation"]["peer_progress"].pop()
        self.assertFalse(validate_report(row)["checks"]["offline_pi"])

    def test_repeated_snapshot_at_deadline_and_contradictions(self):
        row = progress_row()
        samples = row["observation"]["peer_progress"]
        for index in (1, 2):
            samples[index][2][8] = [100, 5]
        self.assertTrue(peer_progress(row)["ok"])
        for state, reason in (([100, 5], "stale_state"), ([99, 7], "inconsistent_progress"),
                              ([102, 5], "ahead_of_schedule"), ([100, 6], "inconsistent_progress"),
                              (None, "missing_state")):
            samples[3][2][8] = state
            info = peer_progress(row)
            self.assertFalse(info["ok"])
            self.assertEqual(info["sources"]["8"]["first_failure"]["reason"], reason)
        samples[3][2][8] = [160, 8]
        row["stream_diagnostics"]["by_agent"]["8"]["source"]["emitted"] = 6079
        self.assertFalse(validate_report(row)["checks"]["offline_pi"])
        for bad in ([True, 8], [0, 8], [1, False], [1, 8.1], [1, None]):
            samples[3][2][8] = bad
            self.assertIsNone(peer_progress(row))

    def test_observer_never_accepts_a_duplicate_or_swapped_identity(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            observer = PeerObserver()
            state = dict(agent=0, pid=123, phase="emitting", thread_alive=True, emitted=50,
                         updated=103, error_code=None)
            def read(index, **changes):
                (root / f"peer-state-{index}.json").write_text(json.dumps({**state, **changes}))
                return observer.read(root, index, 100)
            self.assertEqual(read(0), [50, 3])
            self.assertIsNone(read(1, agent=1))
            self.assertEqual(read(1, agent=1, pid=124), [50, 3])
            for change in (dict(agent=False), dict(pid=125), dict(pid=True), dict(thread_alive=1),
                           dict(phase="stopped"), dict(emitted=False), dict(error_code="untrusted")):
                self.assertIsNone(read(0, **change))
            self.assertIsNone(observer.read(root, 2, 100))
            self.assertEqual(observer.samples, [])


if __name__ == "__main__":
    unittest.main()
