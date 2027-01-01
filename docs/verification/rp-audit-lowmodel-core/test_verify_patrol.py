"""Check the recorded merge and exercise its isolated chaos imports without Cargo."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from verify_patrol import FIX, HERE, extract_sources, git


class PatrolSnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fix = json.loads((HERE / "fix-proposals.json").read_bytes())["current_fix"]

    def test_recorded_merge_contains_patrol_fix(self):
        self.assertEqual(self.fix["commit"], FIX)
        self.assertEqual(self.fix["parent"], git("rev-parse", FIX + "^").decode().strip())
        merge = self.fix["integration_merge_commit"]
        parents = git("show", "-s", "--format=%P", merge).decode().split()
        self.assertIn(FIX, parents[1:])
        git("merge-base", "--is-ancestor", merge, self.fix["integration_commit_at_review"])

    def test_integrated_harness_loads_from_snapshot(self):
        with tempfile.TemporaryDirectory(dir=HERE) as root:
            repo = Path(root)
            extract_sources(repo, self.fix["integration_commit_at_review"])
            # Only the extracted scripts and the standard library are on the import path.
            subprocess.run(
                [sys.executable, "-B", "-S", "-c",
                 "from pathlib import Path\nfrom chaos import harness\n"
                 "harness.atomic_epoch(Path.cwd(), 1.25)"],
                cwd=repo / "scripts", env=dict(HOME=root, TMPDIR=root, PATH=os.defpath),
                check=True, timeout=15,
            )
            self.assertEqual((repo / "scripts/stream-epoch").read_text(), "1.25")


if __name__ == "__main__":
    unittest.main()
