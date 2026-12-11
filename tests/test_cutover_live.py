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
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from cutover_verify import ROOT, Sandbox, VerificationError, canonical
from cutover_route import MARKER, LiveRoute, attach, endpoint
from cutover_live import checked_daemon, verify_daemon_writeback, LIFECYCLE_FILES, TITLE, LABELS
from cutover_verify import load_corpus
from cutover_storage import normalized_agent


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

    def test_redirected_tmpdir_cannot_move_controller_root_boundary(self):
        with Sandbox() as sandbox:
            sandbox.new_file(sandbox.root / ".cutover-live", MARKER)
            redirected = sandbox.root / "tmp"
            redirected.mkdir(mode=0o700)
            environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "TMPDIR": str(redirected)}
            command = [sys.executable, "-B", str(ROOT / "scripts/cutover_route.py"), "init", "--root"]
            result = subprocess.run(command + [str(sandbox.root), "--node", "127.0.0.1:12345",
                                               "--rust", "127.0.0.1:12346"],
                                    env=environment, capture_output=True, timeout=3)
            self.assertEqual(result.returncode, 0, "child TMPDIR must not reject the parent-owned root")
            nested = redirected / "paseo-cutover-nested"
            nested.mkdir(mode=0o700)
            sandbox.new_file(nested / ".cutover-live", MARKER)
            before = sandbox.inventory(nested)
            result = subprocess.run(command + [str(nested), "--node", "127.0.0.1:12345",
                                               "--rust", "127.0.0.1:12346"],
                                    env=environment, capture_output=True, timeout=3)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(json.loads(result.stdout)["error_code"], "unowned_live_sandbox")
            self.assertEqual(before, sandbox.inventory(nested))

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
                                    connection.settimeout(2)
                                    connection.sendall(value)
                                    while data := connection.recv(16):
                                        connection.sendall(data)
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
                with socket.create_connection((host, int(port)), timeout=2) as old:
                    self.assertEqual(old.recv(16), b"node")
                    old.sendall(b"held")
                    self.assertEqual(old.recv(16), b"held")
                    live.switch()
                    self.assertEqual(old.recv(16), b"", "route monitor must drain an established old socket")
                with socket.create_connection((host, int(port)), timeout=2) as client:
                    self.assertEqual(client.recv(16), b"rust")
                    live.rollback()
                    self.assertEqual(client.recv(16), b"")
                with socket.create_connection((host, int(port)), timeout=2) as client:
                    self.assertEqual(client.recv(16), b"node")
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

    def test_daemon_writeback_rejects_hidden_field_loss_and_extra_files(self):
        with Sandbox() as sandbox:
            corpus = load_corpus()
            source = sandbox.materialize(corpus)
            home = sandbox.root / "load-home"
            sandbox.clone(source, home)
            name = "agents/synthetic-project/agent-active.json"
            destination = corpus["rust_writeback_paths"][name]
            row = normalized_agent(sandbox.read_json(source / name))
            row.update(title=TITLE, labels=LABELS, updatedAt="2026-06-01T00:00:00.000Z")
            (home / destination).parent.mkdir(mode=0o700)
            (home / name).unlink()
            sandbox.new_file(home / destination, canonical(row))
            for name in LIFECYCLE_FILES:
                sandbox.new_file(home / name, b"{}\n")
            self.assertTrue(verify_daemon_writeback(sandbox, source, home, corpus)["exact_allowlist_matched"])
            for field, value in [("futureTopLevelField", None), ("workspaceId", "different"),
                                 ("metadata", {}), ("id", "different"), ("createdAt", "different")]:
                damaged = copy.deepcopy(row)
                damaged[field] = value
                sandbox.atomic_json(home / destination, damaged)
                with self.subTest(field=field), self.assertRaises(VerificationError):
                    verify_daemon_writeback(sandbox, source, home, corpus)
            sandbox.atomic_json(home / destination, row)
            sandbox.new_file(home / "unapproved.tmp", b"x")
            with self.assertRaisesRegex(VerificationError, "unexpected_daemon_writeback_paths"):
                verify_daemon_writeback(sandbox, source, home, corpus)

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
