#!/usr/bin/env python3
"""Exercise the series budget against an owned, credential-protected daemon."""

import asyncio
from contextlib import AsyncExitStack, closing
from http.client import HTTPConnection
import json
from pathlib import Path
import signal
import sys
import tempfile
import unittest

from series import inspect_scrape, summarize
from contract import ContractError, check_load, require

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from benchlib.real import PaseoSession, REPLIES
from benchlib.websocket import WebSocketError
from metrics_contract.verify import daemon, interrupt

# Fresh clients per cohort, signed project changes. Keep projects across client
# rotations and refill after partial removal with different paths and IDs.
COHORTS = ((2, (4,)), (4, (8, -4)), (3, (4, -8, -4)))


def scrape(probe):
    # Probe.metrics() returns only a normalized Snapshot. Inspect the actual
    # authenticated body, retaining the same direct, bounded HTTP checks.
    require(probe.child.poll() is None, "daemon_exited")
    with closing(HTTPConnection("127.0.0.1", probe.port, timeout=4)) as conn:
        conn.request("GET", "/metrics", headers={"Authorization": "Bearer " + probe.token})
        with conn.getresponse() as response:
            body = response.read(65537)
            require(response.status == 200 and len(body) <= 65536
                    and response.getheader("Content-Length") == str(len(body))
                    and response.getheader("Cache-Control") == "no-store"
                    and response.getheader("Content-Type") == "text/plain; version=0.0.4; charset=utf-8"
                    and probe.token.encode() not in body, "metrics_response")
            return inspect_scrape(body.decode())


async def wait_idle(probe):
    # The WS session and its transport release separate guards. Wait on JSON,
    # never discard or retry a Prometheus sample that fails its budget.
    try:
        async with asyncio.timeout(8):
            while True:
                gauges = probe.diagnostics().gauges
                require(gauges["activeProviderProcesses"] == 0, "provider_started")
                if gauges["activeSessions"] == gauges["queueDepth"] == 0 and gauges["activeConnections"] == 1:
                    return  # just this HTTP request
                await asyncio.sleep(0.02)
    except TimeoutError:
        raise ContractError("idle_timeout") from None


async def exercise(probe, root):
    projects = {}
    created, devices, sessions = set(), set(), set()
    scrapes, stages = [], []
    storage = controls = 0

    def capture(stage, clients):
        snap, observed = scrape(probe)
        requests = storage + controls
        require(snap.gauges["activeProviderProcesses"] == 0, "provider_started")
        if clients:
            # A live WS can still have a queued write after an RPC response.
            require(snap.gauges["activeSessions"] == clients, "active_clients")
            require(snap.storage == storage and snap.histograms["requests"].count == requests
                    and snap.histograms["streamFirstByte"].count == 0, "rpc_counts")
        else:
            check_load(snap, 0, requests, storage)
        scrapes.append(observed)
        stages.append({"stage": stage, "projects": len(projects), "sessions": snap.gauges["activeSessions"],
                       "provider_processes": snap.gauges["activeProviderProcesses"],
                       "series": sum(map(len, observed.values()))})

    async def inventory(client):
        nonlocal storage
        rows = (await client.request({"type": "project.list.request"}))["projects"]
        storage += 1
        require(len(rows) == len(projects) and
                {r["projectId"]: r["projectRootPath"] for r in rows} == projects, "project_list")

    await wait_idle(probe)
    capture("baseline", 0)
    for count, changes in COHORTS:
        async with AsyncExitStack() as stack:
            clients = []
            for _ in range(count):
                client = await PaseoSession.connect(f"ws://127.0.0.1:{probe.port}/ws", probe.token)
                stack.push_async_callback(client.close)
                clients.append(client)
            reply = await clients[0].request({"type": "daemon.clients.list.request", "observe": False,
                                              "includeInternal": True})
            controls += 1
            # The registry retains disconnected rows for resumption. Count only
            # live sockets and ensure no client/session was reused across batches.
            active = [r for r in reply["sessions"] if r["socketCount"]]
            require(len(active) == count, "client_list")
            for row in active:
                device, session = row["deviceKey"], row["sessionId"]
                require(row["socketCount"] == 1 and device and device not in devices
                        and session and session not in sessions, "client_rotation")
                devices.add(device)
                sessions.add(session)
            await inventory(clients[0])
            capture("connected", count)
            for delta in changes:
                for i in range(abs(delta)):
                    client = clients[i % count]
                    if delta > 0:
                        path = tempfile.mkdtemp(prefix="tenant-", dir=root)
                        reply = await client.request({"type": "project.add.request", "cwd": path})
                        project = reply["project"]
                        key = project["projectId"]
                        require(key and key not in created and project["projectRootPath"] == path, "add")
                        projects[key] = path
                        created.add(key)
                    else:
                        key = next(iter(projects))
                        reply = await client.request({"type": "project.remove.request", "projectId": key})
                        require(reply["accepted"] is True and reply["projectId"] == key, "remove")
                        del projects[key]
                    storage += 1
                await inventory(clients[-1])
                capture("added" if delta > 0 else "removed", count)
        await wait_idle(probe)
        capture("disconnected", 0)
    require(created and not projects, "project_cleanup")
    return {"stages": stages, "projects_created_and_removed": len(created), "clients": len(devices),
            "requests": storage + controls, "storage_rpcs": storage, **summarize(scrapes)}


def failure_check(exc):
    # Return local literals only, even if a dependency changes its exceptions.
    if isinstance(exc, ContractError):
        for check in ("sample_name", "label_set", "duplicate_sample", "series_budget", "series_union_budget",
                      "metrics_response", "provider_started", "idle_timeout", "active_clients", "rpc_counts",
                      "client_list", "client_rotation", "project_list", "add", "remove", "project_cleanup",
                      "sessions", "connections", "idle", "storage_rpcs", "request_rpcs", "settled_sum"):
            if exc.args == (check,):
                return check
        return "contract"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, WebSocketError):
        return "websocket"
    return "interrupted" if isinstance(exc, KeyboardInterrupt) else "execution"


def main():
    summary = {"ok": False}
    phase = "arguments"
    try:
        require(len(sys.argv) == 2, "binary_argument")
        binary = Path(sys.argv[1]).resolve(strict=True)
        phase = "offline"
        import test_series
        tests = unittest.defaultTestLoader.loadTestsFromModule(test_series)
        result = tests.run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "offline_checks")
        summary["offline_tests"] = result.testsRun

        # Extend this process's real WS response-type table, not the shared files.
        REPLIES.update({"project.add.request": "project.add.response",
                        "project.remove.request": "project.remove.response"})
        signal.signal(signal.SIGTERM, interrupt)
        phase = "startup"
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            home = Path(tmp) / "home"
            home.mkdir(mode=0o700)
            with daemon(binary, home) as probe:
                phase = "authorization"
                probe.check_auth()
                phase = "workload"
                report = asyncio.run(exercise(probe, tmp))
                phase = "cleanup"
        summary.update(report, ok=True)
    except (Exception, KeyboardInterrupt) as exc:
        summary.update(failed_phase=phase, failed_check=failure_check(exc))
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
