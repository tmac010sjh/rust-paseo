"""Keep fixed-revision gates on the caller's Cargo graph, including doctests."""

from pathlib import Path
import os
import runpy
import subprocess
import sys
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
            self.assertEqual(steps[-1][0], "workspace-doctest-final")
            self.assertEqual(steps[-1][1], command)
        with patch.dict(os.environ, {}, clear=True):
            gate = runpy.run_path(str(SCRIPT))
        self.assertEqual(Path(gate["ENV"]["CARGO_TARGET_DIR"]), Path("/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat"))

    def test_cargo_graph_is_visible_in_argv_during_test_execution(self):
        target = "/isolated/cargo target"
        with patch.dict(os.environ, {"CARGO_TARGET_DIR": target}, clear=True):
            gate = runpy.run_path(str(SCRIPT))
        commands = [command for _, command in gate["STEPS"] if command[0] == "cargo"]
        self.assertEqual(len(commands), 7)
        for command in commands:
            with self.subTest(command=command[:2]):
                if command[1] == "fmt":
                    self.assertNotIn("--target-dir", command)
                else:
                    self.assertEqual(command[command.index("--target-dir") + 1], target)
                    self.assertEqual(command.count("--target-dir"), 1)
                    self.assertEqual(command[command.index("-j") + 1], "1")

    def test_native_consumers_execute_probe_from_absolute_and_relative_caller_targets(self):
        root = SCRIPT.parent.parent
        for name in ("native", "query"):
            # Execute the actual consumer with a rejecting sentinel binary. A
            # stale target fallback would run a different probe and miss marker.
            # No CLI process or model is needed to verify artifact selection.
            for relative in (False, True):
                with self.subTest(consumer=name, relative=relative):
                    with tempfile.TemporaryDirectory(prefix="probe target ", dir=root / "target") as directory:
                        target = Path(directory)
                        probe = target / "debug/examples/claude_rewind_probe"
                        probe.parent.mkdir(parents=True)
                        marker = target / "selected"
                        probe.write_text(
                            f"#!{sys.executable}\n"
                            "from pathlib import Path\n"
                            f"Path({str(marker)!r}).write_text('selected')\n"
                            "raise SystemExit(19)\n"
                        )
                        probe.chmod(0o700)
                        result = subprocess.run(
                            ["node", f"scripts/rp-3h-claude-{name}-e2e.mjs"],
                            cwd=root,
                            env=dict(os.environ, CARGO_TARGET_DIR=str(target.relative_to(root) if relative else target), RP3H_CLAUDE_BINARY=str(probe)),
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,
                            text=True,
                            timeout=30,
                        )
                        self.assertTrue(marker.exists(), result.stderr[-2048:])
                        self.assertNotEqual(result.returncode, 0, "sentinel rejection must propagate")


if __name__ == "__main__":
    unittest.main()
