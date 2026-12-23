#!/usr/bin/env python3
"""Causal inspect/restart regression; all daemon data and provider work are offline.

Run against either the incident binary or a branch build:
  python3 scripts/tests/test_inspect_persisted_home.py --binary /path/to/rust-paseo
  PASEO_TEST_BINARY=/path/to/rust-paseo python3 -m unittest discover -s scripts/tests

A missing-metadata result is expected, not a Rust recovery failure. See
  docs/prd/bug-20261216-ad063f-inspect.md
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


BINARY = None
PEER = Path(__file__).resolve().parents[2] / "crates/paseo-cli/tests/fixtures/lifecycle_peer.py"


class InspectPersistedHome(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = BINARY or os.environ.get("PASEO_TEST_BINARY")
        if not path:
            raise RuntimeError("provide --binary or set PASEO_TEST_BINARY to the prebuilt CLI")
        cls.binary = Path(path).resolve(strict=True)
        if not cls.binary.is_file() or not os.access(cls.binary, os.X_OK):
            raise RuntimeError("inspect regression requires an executable CLI")

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="paseo-inspect-regression-")
        self.addCleanup(self.temporary.cleanup)
        self.home = Path(self.temporary.name)
        (self.home / "bin").mkdir()
        peer = self.home / "bin/pi"
        peer.write_bytes(PEER.read_bytes())
        peer.chmod(0o700)
        # No inherited host config, model credentials, proxy, or Paseo endpoint.
        self.env = {
            "HOME": str(self.home),
            "PATH": f"{self.home / 'bin'}:/usr/bin:/bin",
            "PASEO_HOME": str(self.home),
        }
        self.addCleanup(self.stop)
        self.start()

    def command(self, *args):
        return subprocess.run(
            [str(self.binary), "--home", str(self.home), *args],
            env=self.env,
            cwd=self.home,
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )

    def invoke(self, *args):
        result = self.command(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        return json.loads(result.stdout)

    def start(self):
        self.invoke(
            "daemon", "start", "--listen", "127.0.0.1:0", "--timeout", "10", "--json"
        )
        instance = json.loads((self.home / "paseo.pid").read_text())
        address, port = instance["listen"].rsplit(":", 1)
        self.assertEqual(address, "127.0.0.1")
        self.assertNotIn(int(port), (0, 6767))

    def stop(self):
        self.invoke("daemon", "stop", "--force", "--timeout", "2", "--json")

    def restart(self):
        self.stop()
        self.start()

    def create(self):
        result = self.invoke(
            "run", "offline inspect control", "--provider", "pi", "--cwd",
            str(self.home), "--wait-timeout", "5s", "--json",
        )
        self.assertEqual(result["status"], "completed")
        agent_id = result["agentId"]
        paths = list((self.home / "agents").glob(f"*/{agent_id}.json"))
        self.assertEqual(len(paths), 1)
        record = json.loads(paths[0].read_text())
        self.assertEqual(record["id"], agent_id)
        self.assertEqual(record["lastStatus"], "idle")
        return agent_id, paths[0]

    def assert_inspectable(self, agent_id, *, archived=False):
        value = self.invoke("inspect", agent_id, "--json")
        self.assertEqual(value["Id"], agent_id)
        self.assertEqual(value["Archived"], archived)
        self.assertEqual(value["Cwd"], str(self.home))
        return value

    def test_successful_creation_remains_inspectable_after_restart_and_archive(self):
        agent_id, _ = self.create()
        self.assert_inspectable(agent_id)
        history = self.invoke("logs", agent_id, "--tail", "18", "--json")
        for _ in range(2):
            self.restart()
            self.assert_inspectable(agent_id)
            self.assertEqual(self.invoke("logs", agent_id, "--tail", "18", "--json"), history)
        self.invoke("archive", agent_id, "--json")
        self.restart()
        self.assert_inspectable(agent_id, archived=True)

    def test_absent_metadata_reproduces_incident_and_restoring_it_restores_lookup(self):
        agent_id, metadata = self.create()
        self.assert_inspectable(agent_id)
        history = self.invoke("logs", agent_id, "--tail", "18", "--json")
        timeline = self.home / "timelines" / f"{agent_id}.jsonl"
        self.assertTrue(timeline.is_file())
        self.stop()
        backup = self.home / "removed-agent.json"
        metadata.rename(backup)
        original_hash = hashlib.sha256(backup.read_bytes()).hexdigest()
        self.start()
        result = self.command("inspect", agent_id, "--json")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, "")
        self.assertEqual(json.loads(result.stderr), {
            "error": {
                "code": "AGENT_NOT_FOUND",
                "message": f"Agent not found: {agent_id}",
                "details": 'Use "paseo ls" to list available agents',
            }
        })
        self.assertTrue(timeline.is_file())
        self.stop()
        backup.rename(metadata)
        self.assertEqual(hashlib.sha256(metadata.read_bytes()).hexdigest(), original_hash)
        self.start()
        self.assert_inspectable(agent_id)
        self.assertEqual(self.invoke("logs", agent_id, "--tail", "18", "--json"), history)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    args, test_args = parser.parse_known_args()
    BINARY = args.binary.resolve(strict=True)
    if not BINARY.is_file() or not os.access(BINARY, os.X_OK):
        parser.error("--binary must be an executable file")
    unittest.main(argv=[__file__, *test_args], verbosity=2)
