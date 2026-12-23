#!/usr/bin/env python3
"""Verify one pinned CLI against a ledger of real local WS client processes."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import json
import os
from pathlib import Path
import re
import signal
import stat
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from ledger import ENDPOINTS, HTTP_CONNECTIONS, Ledger, STABLE_PAIRS, parse, settle
from metrics_contract.contract import ContractError, require
from artifact_pin.pin import pinned_cli
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.websocket import local_endpoint
import test_ledger

# The survivor proves that A's normal Close didn't tear down both sockets.
STAGES = (
    ("baseline", None),
    ("connect_a", "A", "hello"),
    ("read_a", "A", "projects"),
    ("connect_b", "B", "hello", "clients", "projects"),
    ("close_a", "A", "close"),
    ("survivor_b", "B", "clients"),
    ("exit_b", "B", "exit"),
    ("rejoin_a", "A", "hello", "projects"),
    ("rejoin_b", "B", "hello", "clients", "projects"),
    ("release_b", "B", "close"),
    ("release_a", "A", "close"),
    ("idle_again", None),
)


@asynccontextmanager
async def owned(argv, root, env, *, client=False):
    # Don't lose a process group to cancellation between fork and handle delivery.
    stdin = asyncio.subprocess.PIPE if client else asyncio.subprocess.DEVNULL
    start = asyncio.create_task(spawn_owned(argv, root, env, stdin=stdin))

    async def cleanup():
        async with asyncio.timeout(5):
            child = await start
            if child.stdin:
                child.stdin.close()
            if child.returncode is None:
                await stop_child(child)

    try:
        yield await asyncio.shield(start)
    finally:
        closing = asyncio.create_task(cleanup())
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            await closing
            raise


async def ready(daemon, binary, home):
    async with asyncio.timeout(20):
        data = await daemon.stdout.readline()
        if data.strip() == b"{":
            data += await daemon.stdout.readuntil(b"\n}\n")
    info = json.loads(data)
    record = json.loads((home / "paseo.pid").read_text())
    require(info["action"] == "started" and info["home"] == str(home)
            and info["pid"] == record["pid"] == daemon.pid and daemon.returncode is None
            and os.path.samefile(f"/proc/{daemon.pid}/exe", binary)
            and info["listen"] == record["listen"], "wrong_daemon")
    endpoint = f'ws://{info["listen"]}/ws'
    host, port = local_endpoint(endpoint)
    require(info["listen"] == f"{host}:{port}", "wrong_listener")
    credential = home / "local-credential"
    meta = credential.lstat()
    require(stat.S_ISREG(meta.st_mode) and meta.st_size <= 256 and meta.st_uid == os.getuid()
            and meta.st_mode & 0o077 == 0, "credential_file")
    token = credential.read_text().strip()
    require(re.fullmatch(r"[A-Za-z0-9_-]{43}", token), "credential_format")
    return endpoint, port, token


async def scrape(port, token, path):
    # Direct, non-persistent, bounded HTTP. Consume EOF before the next GET so
    # there is no second open sampling socket to subtract from the gauge.
    reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=8192)
    try:
        writer.write((f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                      f"Authorization: Bearer {token}\r\nConnection: close\r\n\r\n").encode())
        await writer.drain()
        try:
            headers = (await reader.readuntil(b"\r\n\r\n")).split(b"\r\n")
        except asyncio.IncompleteReadError as error:
            reason = "truncated_headers" if error.partial else "missing_metrics_response"
            raise ContractError(path + ":" + reason) from None
        status = re.match(rb"HTTP/1\.1 ([0-9]{3}) ", headers[0])
        require(status, path + ":invalid_http_status")
        code = status.group(1).decode()
        require(code == "200", path + ":http_status:" + code)
        body = bytearray()
        while chunk := await reader.read(8192):
            body.extend(chunk)
            require(len(body) <= 65536, path + ":response_size")
        require(f"Content-Length: {len(body)}".encode() in headers and token.encode() not in body,
                path + ":http_body")
        return parse(path, body.decode())
    finally:
        writer.close()
        await writer.wait_closed()


async def command(peer, event, hello):
    if event == "exit":
        # No shutdown message, Python finally block or WS Close can run.
        peer.kill()
        require(await peer.wait() == -signal.SIGKILL, "client_not_killed")
        return
    line = event.encode() + b"\n"
    peer.stdin.write(json.dumps(hello).encode() + b"\n" if event == "hello" else line)
    await peer.stdin.drain()
    ack = await peer.stdout.readline()
    require(ack != b"timeout\n", "client_timeout:" + event)
    require(ack == line, "client_ack:" + event)
    if event == "close":
        require(await peer.wait() == 0, "client_close_failed")


async def exercise(daemon, binary, root, env, report):
    endpoint, port, token = await ready(daemon, binary, root / "paseo")
    book = Ledger()
    peers = {}
    previous = None

    async def read(path):
        require(daemon.returncode is None, "daemon_exited")
        require(set(peers) == book.live and all(p.returncode is None for p in peers.values()),
                "client_exited")
        return await scrape(port, token, path)

    async with AsyncExitStack() as clients:
        for phase, name, *actions in STAGES:
            report["phase"] = phase
            if phase == "idle_again":
                await asyncio.sleep(0.2)
            for event in actions:
                async with asyncio.timeout(7):
                    if event == "hello":
                        argv = [sys.executable, "-I", "-S", "-B", HERE / "client.py"]
                        peers[name] = await clients.enter_async_context(owned(argv, root, env, client=True))
                    peer = peers[name]
                    require(peer.returncode is None, "client_exited")
                    await command(peer, event, (endpoint, name, token))
                    book.acknowledge(name, event)
                    if event in ("exit", "close"):
                        del peers[name]
            previous, row = await settle(book, previous, read)
            report["stages"].append({"phase": phase, **row})
        require(not peers and (book.opened, book.closed, book.exited) == (4, 3, 1), "incomplete_cycle")
        require(daemon.returncode is None, "daemon_exited")


async def run(source, report):
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, interrupt)
    async with asyncio.timeout(55):
        with tempfile.TemporaryDirectory(prefix="ws-metrics-", dir="/tmp") as directory:
            root = Path(directory)
            env = isolated_env(root)
            env["PATH"] = str(root / "empty-bin")
            home = root / "paseo"
            (home / "config.json").write_text('{"daemon":{"relay":{"enabled":false}}}')
            report["phase"] = "pin"
            with pinned_cli(source, parent=root) as cli:
                report.update(phase="startup", binary_sha256=cli.sha256)
                argv = [cli.path, "--home", home, "daemon", "start", "--foreground",
                        "--listen", "127.0.0.1:0", "--json"]
                async with owned(argv, root, env) as daemon:
                    await exercise(daemon, cli.path, root, env, report)
                    report["phase"] = "cleanup"
                require(daemon.returncode == 0, "daemon_shutdown_failed")


def main():
    report = {"ok": False, "phase": "self_test", "stages": [], "endpoints": ENDPOINTS,
              "sampler_connections_per_get": HTTP_CONNECTIONS, "stable_pairs": STABLE_PAIRS,
              "daemon_ws_open_close_totals": "not_exposed"}
    try:
        require(len(sys.argv) == 2, "expected_one_cli_path")
        result = unittest.defaultTestLoader.loadTestsFromModule(test_ledger).run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "self_test_failed")
        report["tests"] = result.testsRun
        asyncio.run(run(Path(sys.argv[1]), report))
        report.update(ok=True, phase="complete")
    except ContractError as error:
        report["error"] = str(error)
    except TimeoutError:
        report["error"] = "timeout"
    except (Exception, KeyboardInterrupt, asyncio.CancelledError) as error:
        report["error"] = type(error).__name__  # No payloads, paths or child logs.
    print(json.dumps(report, separators=(",", ":")))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
