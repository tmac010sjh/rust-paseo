"""Opt-in Linux checks for the standalone profiler, outside formal acceptance."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from build import BASE, PIN, copy_pin, pin_metadata, source
from profile_reads import BLOCK, HERE, attach, profile, read_count, tracepoint_id


class ReadCounters(unittest.TestCase):
    def test_offsets_lengths_and_thread_scope(self):
        size = 2 * BLOCK + 51
        with tempfile.TemporaryFile(dir=HERE) as stream, ExitStack() as stack:
            stream.truncate(size)
            fd = stream.fileno()
            counters = attach(stack, os.getpid(), tracepoint_id(), size)

            def totals():
                return {key: sum(map(read_count, fds)) for key, fds in counters.items()}

            def read_blocks():
                for offset, count in [(0, BLOCK), (0, 1), (BLOCK, BLOCK), (2 * BLOCK, 51), (2 * BLOCK, 50)]:
                    self.assertEqual(len(os.pread(fd, count, offset)), count)

            start = totals()
            read_blocks()
            with ThreadPoolExecutor(max_workers=1) as worker:
                worker.submit(read_blocks).result(timeout=5)
            # A separate process reading the same descriptor must not contribute.
            subprocess.run([sys.executable, "-IB", "-c", f"import os; os.pread({fd}, {BLOCK}, 0)"],
                           env={}, pass_fds=(fd,), timeout=5, check=True)
            self.assertEqual({key: value - start[key] for key, value in totals().items()},
                             dict(pread64=10, first=2, last=2))

    def test_pinned_projected_tail(self):
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            directory = Path(tmp)
            binary = directory / "candidate"
            digest = copy_pin(PIN, binary, pin_metadata(source(BASE)))
            row = profile(binary, directory, tracepoint_id(), "1k", digest)
        self.assertNotIn("points", row)
        self.assertEqual(row["diagnostic_sha256"], digest)
        self.assertEqual(row["last_id"], "restart-00-01000")
        tail = row["after_ready"]["tail"]
        blocks = (row["target_bytes"] + BLOCK - 1) // BLOCK
        self.assertEqual((tail["pread64"], tail["first"], tail["last"]), (2 * blocks, 2, 2))
        for stage in ("list", "hot_list", "hot_tail"):
            self.assertEqual(row["after_ready"][stage]["pread64"], 0)


if __name__ == "__main__":
    unittest.main()
