#!/usr/bin/env python3
"""PRD bug-20261216-65d8b1: inspect real IDs throughout normal startup.

Run with --binary /absolute/path/to/rust-paseo or set PASEO_TEST_BINARY for
discovery. Uses disposable homes, an explicit offline Pi peer and random
loopback ports; no model or production IO.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest


class RestartInspectStartup(unittest.TestCase):
    binary: Path | None = None

    def setUp(self):
        path = self.binary or os.environ.get("PASEO_TEST_BINARY")
        if not path:
            raise RuntimeError("provide --binary or set PASEO_TEST_BINARY to the prebuilt CLI")
        self.binary = Path(path).resolve(strict=True)
        if not self.binary.is_file() or not os.access(self.binary, os.X_OK):
            raise RuntimeError("restart regression requires an executable CLI")

    def test_acknowledged_agents_never_become_not_found_during_startup(self):
        with tempfile.TemporaryDirectory(prefix="paseo-inspect-startup-") as directory:
            home = Path(directory)
            bin_dir = home / "bin"
            bin_dir.mkdir()
            peer = bin_dir / "pi"
            fixture = (Path(__file__).resolve().parents[2]
                       / "crates/paseo-cli/tests/fixtures/lifecycle_peer.py")
            peer.write_bytes(fixture.read_bytes())
            peer.chmod(0o700)
            env = {"HOME": str(home), "PATH": f"{bin_dir}:/usr/bin:/bin"}
            prefix = [str(self.binary), "--home", str(home)]
            start_args = ["daemon", "start", "--listen", "127.0.0.1:0",
                          "--timeout", "10", "--json"]

            def command(args, check=True):
                result = subprocess.run(prefix + args, env=env, cwd=home,
                                        capture_output=True, text=True, timeout=15)
                if check:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    return json.loads(result.stdout)
                return result

            def record_path(agent_id):
                paths = list((home / "agents").glob(f"*/{agent_id}.json"))
                self.assertEqual(len(paths), 1, f"ACK has no unique record: {agent_id}")
                return paths[0]

            def check_inspect(snapshot, record):
                self.assertEqual(snapshot["Id"], record["id"])
                self.assertEqual(snapshot["Status"], record["lastStatus"])
                self.assertEqual(snapshot["CreatedAt"], record["createdAt"])
                self.assertEqual(snapshot["UpdatedAt"], record["updatedAt"])

            starting = None
            try:
                self.assertEqual(command(start_args)["action"], "started")
                paths = {}
                # Finish one successful worker, then immediately stop the next
                # acknowledged active worker without a persistence grace period.
                for prompt in ["complete", "hold"]:
                    args = ["run", prompt, "--provider", "pi", "--cwd", str(home), "--json"]
                    if prompt == "hold":
                        args.append("--no-wait")
                    agent_id = command(args)["agentId"]
                    paths[agent_id] = record_path(agent_id)
                    record = json.loads(paths[agent_id].read_text())
                    self.assertEqual(record["lastStatus"], "running" if prompt == "hold" else "idle")
                    check_inspect(command(["inspect", agent_id, "--json"]), record)
                self.assertFalse(command(["daemon", "stop", "--timeout", "10", "--json"])["forced"])
                settled = {agent_id: json.loads(path.read_text())
                           for agent_id, path in paths.items()}
                starting = subprocess.Popen(prefix + start_args, env=env, cwd=home,
                                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                startup_probes = 0
                unpublished = 0
                deadline = time.monotonic() + 15
                # Poll actual CLI queries concurrently with startup, not just
                # after its ready response. Any AGENT_NOT_FOUND fails here.
                while True:
                    self.assertLess(time.monotonic(), deadline, "startup probe timed out")
                    for agent_id, record in settled.items():
                        result = command(["inspect", agent_id, "--json"], check=False)
                        startup_probes += 1
                        if result.returncode == 0:
                            check_inspect(json.loads(result.stdout), record)
                        else:
                            self.assertEqual(result.returncode, 1, result.stderr)
                            code = json.loads(result.stderr)["error"]["code"]
                            self.assertIn(code, ("DAEMON_NOT_RUNNING", "DAEMON_UNREACHABLE"), result.stderr)
                            unpublished += 1
                    if starting.poll() is not None:
                        break
                    time.sleep(0.02)
                out, err = starting.communicate(timeout=15)
                self.assertEqual(starting.returncode, 0, err)
                self.assertEqual(json.loads(out)["action"], "started")
                # Retain the incident's approximately one-second post-ready
                # window; every query must now succeed with the durable state.
                ready_probes = 0
                deadline = time.monotonic() + 1
                while True:
                    for agent_id, record in settled.items():
                        check_inspect(command(["inspect", agent_id, "--json"]), record)
                        self.assertEqual(json.loads(paths[agent_id].read_text()), record)
                        ready_probes += 1
                    if time.monotonic() >= deadline:
                        break
                    time.sleep(0.02)
                missing = command(["inspect", "ffffffff-ffff-4fff-8fff-ffffffffffff", "--json"], check=False)
                self.assertEqual(missing.returncode, 1)
                self.assertEqual(json.loads(missing.stderr)["error"]["code"], "AGENT_NOT_FOUND")
                print(json.dumps({"startup_probes": startup_probes,
                                  "unpublished_endpoint_results": unpublished,
                                  "post_ready_probes": ready_probes}), flush=True)
            finally:
                try:
                    if starting is not None:
                        if starting.poll() is None:
                            starting.terminate()
                        starting.communicate(timeout=15)
                finally:
                    command(["daemon", "stop", "--force", "--timeout", "1", "--json"], check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args, remaining = parser.parse_known_args()
    RestartInspectStartup.binary = args.binary.resolve(strict=True)
    unittest.main(argv=[__file__, *remaining])
