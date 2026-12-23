"""Loopback fault regressions only; never a substitute for the pinned CLI run."""

import asyncio
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import secrets
import signal
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from test_ledger import diagnostics
from verify import owned, scrape
from benchlib.process import isolated_env
from ledger import Ledger, settle
from metrics_contract.contract import ContractError


def serve(path, fault):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            self.close_connection = True
            doc = diagnostics()  # Serve a valid first GET when testing the second.
            if self.path == path:
                print("reached", flush=True)
                if fault == "eof":
                    return
                if fault == "partial":
                    self.wfile.write(b"HTTP/1.1 200 OK\r\n")
                    return
                if fault == "stall":
                    signal.pause()
                    return
                if fault == "status":
                    self.send_response_only(503)
                    self.end_headers()
                    return
                if fault == "missing":
                    del doc["runtime"]["storageOperations"]
            body = json.dumps(doc).encode()
            self.send_response_only(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    signal.alarm(10)
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        print(server.server_port, flush=True)
        server.serve_forever()


class HttpFailureTests(unittest.IsolatedAsyncioTestCase):
    async def check_fault(self, path, fault, expected):
        argv = [sys.executable, "-I", "-S", "-B", HERE / "test_http.py", "--serve", path, fault]
        token = secrets.token_urlsafe(32)
        async with asyncio.timeout(7):
            with tempfile.TemporaryDirectory(prefix="ws-http-", dir="/tmp") as directory:
                root = Path(directory)
                # Let the failure unwind the same process manager used for the daemon.
                with self.assertRaises(ContractError) as caught:
                    async with owned(argv, root, isolated_env(root)) as child:
                        port = int(await child.stdout.readline())
                        self.assertNotEqual(port, 6767)

                        async def read(endpoint):
                            return await scrape(port, token, endpoint)

                        await settle(Ledger(), None, read, timeout=0.5)
                self.assertEqual(str(caught.exception), expected)
                self.assertEqual(child.returncode, -signal.SIGTERM)
                self.assertEqual(await child.stdout.read(), b"reached\n")
            self.assertFalse(root.exists())

    async def test_empty_response(self):
        for path in ("/diagnostics", "/metrics"):
            with self.subTest(path=path):
                await self.check_fault(path, "eof", path + ":missing_metrics_response")

    async def test_partial_headers(self):
        await self.check_fault("/diagnostics", "partial", "/diagnostics:truncated_headers")

    async def test_stalled_second_get(self):
        await self.check_fault("/metrics", "stall", "settle_timeout:/metrics:no_sample")

    async def test_unsuccessful_status(self):
        await self.check_fault("/metrics", "status", "/metrics:http_status:503")

    async def test_missing_counter_at_idle(self):
        await self.check_fault("/diagnostics", "missing", "missing_metric:runtime.storageOperations")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--serve"]:
        serve(*sys.argv[2:])
    else:
        unittest.main()
