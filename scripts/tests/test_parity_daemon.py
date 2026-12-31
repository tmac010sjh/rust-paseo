"""Lifecycle of a queued, isolated Node parity worker."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

from scripts.parity import cli_behavior, matrix


class NodeDaemonTests(unittest.TestCase):
    def test_launcher_waits_for_real_listener_and_pid_lock_release(self):
        with tempfile.TemporaryDirectory(prefix="paseo-parity-launcher-") as tmp:
            root = Path(tmp)
            home = root / "node-home" / ".paseo"
            # Exercise a waiting parent even on hosts where node is a direct executable.
            launcher = [sys.executable, "-c",
                        "import subprocess, sys; sys.exit(subprocess.call(sys.argv[1:]))"]
            worker = matrix._node_command(matrix.DEFAULT_UPSTREAM, root)
            command = [*launcher, *worker, "--publish-cli"]
            with matrix._isolated_daemon("Node", root, home, command) as (endpoint, _, pid):
                self.assertNotEqual(os.getpgid(pid), pid)
                cli_behavior.verify_listener(home, endpoint, pid)
            self.assertFalse((home / "paseo.pid").exists())
            with self.assertRaises(ProcessLookupError):
                os.getpgid(pid)

    def test_ready_file_cannot_claim_a_pid_outside_the_probe_group(self):
        with tempfile.TemporaryDirectory(prefix="paseo-parity-foreign-") as tmp:
            root = Path(tmp)
            (root / "ready.json").write_text(json.dumps({"pid": os.getpid()}))
            command = [sys.executable, "-c", "import sys; sys.stdin.read()"]
            with self.assertRaisesRegex(matrix.MatrixError, "probe process group"):
                with matrix._isolated_daemon("Node", root, root / "node-home", command):
                    self.fail("accepted an unrelated process")
