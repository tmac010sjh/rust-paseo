"""Keep fixed-revision gates on the caller's Cargo graph, including doctests."""

from pathlib import Path
import os
import runpy
import tempfile
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / "rp-3h-round35-verify.py"


class Round35GateTests(unittest.TestCase):
    def test_isolated_artifact_graph_is_used_for_early_doctests_and_all_cargo_steps(self):
        with tempfile.TemporaryDirectory() as target:
            with patch.dict(os.environ, {"CARGO_TARGET_DIR": target}, clear=True):
                gate = runpy.run_path(str(SCRIPT))
            # Every subprocess receives this environment; replacing it with the
            # historical shared target can select a daemon with missing deps.
            self.assertEqual(gate["ENV"]["CARGO_TARGET_DIR"], target)
            self.assertEqual(gate["ENV"]["CARGO_INCREMENTAL"], "0")
            steps = gate["STEPS"]
            name, command = steps[0]
            self.assertEqual(name, "workspace-doctest")
            self.assertEqual(command[:2], ["cargo", "test"])
            self.assertTrue({"--workspace", "--doc", "--offline", "--locked"} <= set(command))
            self.assertIn("--all-targets", dict(steps)["workspace"])
            self.assertNotIn("--all-targets", command)
        with patch.dict(os.environ, {}, clear=True):
            gate = runpy.run_path(str(SCRIPT))
        self.assertEqual(Path(gate["ENV"]["CARGO_TARGET_DIR"]), gate["OUT"] / "cargo")


if __name__ == "__main__":
    unittest.main()
