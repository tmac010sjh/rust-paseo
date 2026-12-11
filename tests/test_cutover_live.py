#!/usr/bin/env python3
"""Regression tests for process recovery, strict live boundaries and real routing."""
import copy
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from cutover_verify import ROOT, Sandbox, VerificationError, canonical
from cutover_route import MARKER, LiveRoute, attach, endpoint
from cutover_live import checked_daemon


class LiveBoundaryTests(unittest.TestCase):
    def test_only_marked_private_temporary_roots_can_attach(self):
        with Sandbox() as sandbox:
            with self.assertRaises(FileNotFoundError):
                attach(sandbox.root)
            sandbox.new_file(sandbox.root / ".cutover-live", MARKER)
            self.assertEqual(attach(sandbox.root).root, sandbox.root)
            sandbox.root.chmod(0o755)
            try:
                with self.assertRaisesRegex(VerificationError, "unowned_live_sandbox"):
                    attach(sandbox.root)
            finally:
                sandbox.root.chmod(0o700)
        with self.assertRaisesRegex(VerificationError, "production_home_forbidden"):
            attach(Path.home() / ".paseo")

    def test_live_binary_and_network_boundaries_fail_before_execution(self):
        for value in ["127.0.0.1:6767", "localhost:1234", "0.0.0.0:1234", "127.0.0.1:65536",
                      "127.0.0.1:0", "127.0.0.1:0123", "example.invalid:9999"]:
            with self.subTest(value=value), self.assertRaises(VerificationError):
                endpoint(value)
        for value in ["/tmp/paseo-daemon", "/dev/shm/paseo-daemon", "/usr/bin/true"]:
            with self.subTest(value=value), self.assertRaisesRegex(VerificationError, "live_daemon_path_forbidden"):
                checked_daemon(Path(value))

    def test_real_separate_process_switch_and_repeated_recovery(self):
        with Sandbox() as sandbox:
            sandbox.new_file(sandbox.root / ".cutover-live", MARKER)
            endpoints = []
            sockets = []
            try:
                for _ in range(2):
                    peer = socket.socket()
                    peer.bind(("127.0.0.1", 0))
                    sockets.append(peer)
                    endpoints.append(f"127.0.0.1:{peer.getsockname()[1]}")
                live = LiveRoute(sandbox, tuple(endpoints))
                for action, expected in [("switch", live.candidate), ("rollback", live.original), ("rollback", live.original)]:
                    result = subprocess.run([sys.executable, "-B", str(ROOT / "scripts/cutover_route.py"),
                                             action, "--root", str(sandbox.root)], capture_output=True, timeout=3)
                    self.assertEqual(result.returncode, 0)
                    self.assertEqual(json.loads(result.stdout)["status"], "passed")
                    recovered = LiveRoute(attach(sandbox.root))
                    self.assertEqual(canonical(recovered.current()), canonical(expected))
            finally:
                for peer in sockets:
                    peer.close()

    def test_proxy_consumes_route_drains_old_sockets_and_recovers(self):
        with Sandbox() as sandbox:
            sandbox.new_file(sandbox.root / ".cutover-live", MARKER)
            peers, threads, clients = [], [], []
            proxy = None
            try:
                for label in (b"node", b"rust"):
                    server = socket.socket()
                    server.bind(("127.0.0.1", 0))
                    self.assertNotEqual(server.getsockname()[1], 6767)
                    server.listen()
                    server.settimeout(0.1)
                    peers.append(server)
                    def respond(listener=server, value=label):
                        while True:
                            try:
                                connection, _ = listener.accept()
                                with connection:
                                    connection.sendall(value)
                            except socket.timeout:
                                continue
                            except OSError:
                                return
                    worker = threading.Thread(target=respond, daemon=True)
                    worker.start()
                    threads.append(worker)
                endpoints = tuple(f"127.0.0.1:{p.getsockname()[1]}" for p in peers)
                live = LiveRoute(sandbox, endpoints)
                proxy = subprocess.Popen([sys.executable, "-B", str(ROOT / "scripts/cutover_proxy.py"),
                                          "--root", str(sandbox.root)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                from selectors import DefaultSelector, EVENT_READ
                with DefaultSelector() as selector:
                    selector.register(proxy.stdout, EVENT_READ)
                    self.assertTrue(selector.select(3), "proxy readiness must be bounded")
                ready = json.loads(proxy.stdout.readline())
                host, port = endpoint(ready["address"]).split(":")
                for action, expected in [(None, b"node"), (live.switch, b"rust"), (live.rollback, b"node")]:
                    if action:
                        action()
                    with socket.create_connection((host, int(port)), timeout=2) as client:
                        self.assertEqual(client.recv(16), expected)
                proxy.terminate()
                self.assertEqual(proxy.wait(timeout=3), 0)
            finally:
                if proxy is not None:
                    if proxy.poll() is None:
                        proxy.kill()
                        proxy.wait(timeout=3)
                    proxy.stdout.close()
                    proxy.stderr.close()
                for peer in peers:
                    peer.close()
                for worker in threads:
                    worker.join(timeout=1)

    def test_plan_type_alias_and_extra_field_rejected_without_mutation(self):
        with Sandbox() as sandbox:
            live = LiveRoute(sandbox, ("127.0.0.1:12345", "127.0.0.1:12346"))
            original = live.rollback_plan()
            for key, field, value in [("original", "generation", False), ("candidate", "schema_version", 1.0),
                                      ("candidate", "endpoint", "127.0.0.1:6767"), ("original", "extra", True)]:
                plan = copy.deepcopy(original)
                plan[key][field] = value
                sandbox.atomic_json(live.directory / "plan.json", plan)
                before = sandbox.inventory(live.directory)
                with self.assertRaises(VerificationError):
                    LiveRoute(sandbox)
                self.assertEqual(before, sandbox.inventory(live.directory))


if __name__ == "__main__":
    unittest.main()
