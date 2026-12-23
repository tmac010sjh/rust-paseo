#!/usr/bin/env python3
"""RP-7B: one stalled WS, one live WS, and cursor recovery on a real daemon."""
import argparse
import asyncio
from contextlib import asynccontextmanager
import fcntl
import json
import math
from pathlib import Path
import signal
import socket
import struct
import sys
import tempfile
import termios
import time
import uuid

from oracle import MAX_ROWS, PAGE_SIZE, CheckError, after_page, differences, persisted, require, row

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.integrity import atomic_epoch
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.real import PaseoSession, operation_request, validate_rpc
from benchlib.websocket import LocalWebSocket, WebSocketError
from chaos import harness


STREAM_HZ = 64
PAYLOAD_BYTES = 4096
RPC_INTERVAL = 0.05
PAGE_INTERVAL = 0.025
MAX_PAGES = 32


class Subscriber(PaseoSession):
    """Keep the shared request demux running while history pages are in flight."""

    def __init__(self, ws, agent):
        super().__init__(ws, agent)
        self.rows = []
        self.subscription = None
        self.epoch = None

    def _event(self, payload):
        event = payload.get("event")
        if not isinstance(event, dict):
            raise WebSocketError("invalid_stream_event")
        if event.get("type") != "timeline":
            return
        # Live frames can follow the ACK before the requesting task wakes up.
        sub, epoch = payload.get("subscriptionId"), payload.get("epoch")
        if (payload.get("agentId") != self.agent_id or len(self.rows) >= MAX_ROWS
                or not isinstance(sub, str) or not sub or self.subscription not in (None, sub)
                or not isinstance(epoch, str) or not epoch or self.epoch not in (None, epoch)):
            raise WebSocketError("invalid_stream_identity_or_limit")
        self.subscription, self.epoch = sub, epoch
        try:
            self.rows.append(row(payload.get("seq"), event))
        except CheckError as exc:
            raise WebSocketError("invalid_stream_row") from exc

    async def subscribe(self, cursor=None):
        request = {"type": "agent.timeline.set_subscription.request", "agentIds": [self.agent_id]}
        if cursor:
            request["cursors"] = {self.agent_id: cursor}
        ack = await self.request(request)
        sub = ack.get("subscriptionId")
        require(ack["agentIds"] == [self.agent_id] and isinstance(sub, str) and sub
                and self.subscription in (None, sub), "subscription_mismatch")
        self.subscription = sub
        if cursor:
            require(ack["timelines"][self.agent_id] == "behind", "expected_behind")


@asynccontextmanager
async def client(endpoint, token, agent, role):
    # Preserve the slow client's identity across the disconnect, not its socket.
    ws = await LocalWebSocket.connect(endpoint)
    try:
        async with asyncio.timeout(3):
            await ws.send_text(json.dumps({
                "type": "hello", "clientId": f"rejoin-{role}", "clientType": "cli",
                "protocolVersion": 1, "auth": {"kind": "localCredential", "token": token},
                "capabilities": {"all_providers": True, "selective_agent_timeline": True},
            }))
            status = json.loads(await ws.receive_text())["message"]
            require(status["type"] == "status" and status["payload"]["status"] == "server_info",
                    "hello_failed")
    except BaseException:
        await ws.close()
        raise
    session = Subscriber(ws, agent)
    try:
        yield session
    finally:
        await session.close()


def latency(samples):
    values = sorted(samples)
    return {"count": len(values), "max_ms": round(values[-1], 3), **{
        f"p{p}_ms": round(values[math.ceil(len(values) * p / 100) - 1], 3)
        for p in (50, 95, 99)}}


async def timed_request(session, request, timeout):
    start = time.monotonic()
    result = await session.request(request, timeout=timeout)
    return result, (time.monotonic() - start) * 1000


async def inspect(fast):
    result, ms = await timed_request(fast, operation_request("inspect", fast.agent_id), 1)
    validate_rpc("inspect", result, fast.agent_id)
    return ms


async def probe(fast, report, phase, count):
    """No reconnects, retries or parallel control requests on the fast socket."""
    report["phase"] = phase
    before = len(fast.rows)
    samples = []
    for _ in range(count):
        await asyncio.sleep(RPC_INTERVAL)
        samples.append(await inspect(fast))
    progress = len(fast.rows) - before
    report["fast_rpc"][phase] = latency(samples) | {"live_rows": progress}
    require(progress > 0, "fast_stream_stalled")
    if phase == "paused":
        require(progress > PAGE_SIZE, "insufficient_stalled_window")


async def recover(session, fast, cursor, report):
    await session.subscribe(cursor)
    async with asyncio.timeout(2):
        while not session.rows:
            require(not session.failed, "rejoined_stream_failed")
            await asyncio.sleep(0.005)
    # Bound the last page by the first new live seq. No sorting or de-duplication
    # at the join: an overlap or gap must remain visible to the JSONL oracle.
    target = session.rows[0].seq - 1
    require(session.epoch == cursor["epoch"] and target - cursor["seq"] > PAGE_SIZE,
            "invalid_rejoin_boundary")
    recovered, pages, controls = [], [], []
    before = len(fast.rows)
    for page_number in range(1, MAX_PAGES + 1):
        if page_number > 1:
            await asyncio.sleep(PAGE_INTERVAL)
        limit = min(PAGE_SIZE, target - cursor["seq"])
        request = {"type": "fetch_agent_timeline_request", "agentId": session.agent_id,
                   "direction": "after", "projection": "canonical", "cursor": cursor,
                   "limit": limit}
        # Measure both sockets concurrently; the pacing delay is not RPC latency.
        (payload, page_ms), control_ms = await asyncio.gather(
            timed_request(session, request, 2), inspect(fast))
        pages.append(page_ms)
        controls.append(control_ms)
        recovered.extend(after_page(payload, session.agent_id, cursor, limit))
        cursor = payload["endCursor"]
        if cursor["seq"] == target:
            progress = len(fast.rows) - before
            report["fast_rpc"]["rejoin"] = latency(controls) | {"live_rows": progress}
            report.update(pages=page_number, recovered_rows=len(recovered), first_live=target + 1,
                          history_rpc=latency(pages), page_interval_ms=1000 * PAGE_INTERVAL)
            require(progress > 0, "fast_stalled_while_paging")
            return recovered
    raise CheckError("page_limit")


async def start_stream(fast, root):
    result = await fast.request({"type": "send_agent_message_request", "agentId": fast.agent_id,
                                 "messageId": "rejoin-start", "text": "bench-stream:0"})
    require(result["accepted"] is True, "provider_not_started")
    state = root / "peer-state-0.json"
    async with asyncio.timeout(3):
        while not state.exists():
            await asyncio.sleep(0.01)
    peer = json.loads(state.read_text())
    require(peer["phase"] == "waiting" and peer["thread_alive"] and not peer["emitted"],
            "offline_peer_not_waiting")
    atomic_epoch(root, time.monotonic())


async def settle(fast, joined, root, report):
    report["phase"] = "settle"
    stopped = await fast.request({"type": "cancel_agent_request", "agentId": fast.agent_id})
    require(stopped["agentId"] == fast.agent_id, "cancel_failed")
    state = root / "peer-state-0.json"
    async with asyncio.timeout(3):
        while (peer := json.loads(state.read_text()))["phase"] == "emitting":
            await asyncio.sleep(0.01)
    require(peer["phase"] == "stopped" and peer["emitted"] > 0, "offline_peer_not_stopped")
    report["peer_emitted"] = peer["emitted"]
    # Give both readers time to drain, including the initial user message. The
    # final JSONL, not an in-flight peer write racing cancellation, is authoritative.
    deadline = time.monotonic() + 1
    while min(fast.rows[-1].seq, joined.rows[-1].seq) < peer["emitted"] + 1:
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(0.01)
    require(not fast.failed and not joined.failed, "unexpected_stream_close")


async def exercise(root, endpoint, token, report):
    agent = str(uuid.uuid4())
    async with client(endpoint, token, agent, "fast") as fast:
        created = await fast.request({"type": "agent.create.request", "agentId": agent,
                                      "config": {"provider": "pi", "cwd": str(root)}})
        require(created["agent"]["id"] == agent, "create_failed")
        await fast.subscribe()
        async with client(endpoint, token, agent, "slow") as slow:
            await slow.subscribe()
            await start_stream(fast, root)
            await probe(fast, report, "baseline", 5)
            require(len(slow.rows) >= 3 and slow.epoch == fast.epoch, "no_common_stream")
            writer = slow.socket.writer
            sock = writer.get_extra_info("socket")
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            writer.transport.pause_reading()
            cursor = {"epoch": slow.epoch, "seq": slow.rows[-1].seq}
            report["saved_seq"] = cursor["seq"]
            await probe(fast, report, "paused", 30)
            pending, = struct.unpack("I", fcntl.ioctl(sock, termios.FIONREAD, bytes(4)))
            report["unread_bytes"] = pending
            require(pending and not slow.failed and slow.rows[-1].seq == cursor["seq"]
                    and not writer.transport.is_reading(), "slow_reader_not_stalled")
        await probe(fast, report, "offline", 5)
        report["phase"] = "rejoin"
        report["offline_head"] = fast.rows[-1].seq
        start = time.monotonic()
        async with client(endpoint, token, agent, "slow") as joined:
            history = await recover(joined, fast, cursor, report)
            report["catch_up_ms"] = round((time.monotonic() - start) * 1000, 3)
            require(joined.subscription != slow.subscription, "subscription_reused")
            require(report["first_live"] > report["offline_head"], "replayed_old_live_frame")
            live = len(joined.rows)
            await probe(fast, report, "resumed", 5)
            require(len(joined.rows) > live, "slow_not_resumed")
            await settle(fast, joined, root, report)
    return agent, {"fast": fast.rows, "slow": slow.rows + history + joined.rows}


async def run(binary, root, report):
    runner = harness.IsolatedRun(binary, seed=0, burst_size=1)
    port = harness.reserve_loopback_port()
    home = root / "paseo"
    env = isolated_env(root)
    runner._install_offline_pi_peer(root)
    (root / "stream-epoch").unlink()  # Hold the source until BOTH subscriptions ACK.
    (root / "stream-config.json").write_text(json.dumps({
        "agents": 1, "stream_hz": STREAM_HZ, "payload_bytes": PAYLOAD_BYTES}))
    env.update(PATH=f"{root}:/usr/bin:/bin", PI_COMMAND=str(root / "pi"))
    listen = f"127.0.0.1:{port}"
    child = await spawn_owned([runner.binary, "--home", home, "daemon", "start", "--foreground",
                               "--listen", listen, "--json"], root, env)
    try:
        async with asyncio.timeout(10):
            pid_file = home / "paseo.pid"
            while not (pid_file.exists() and json.loads(pid_file.read_text()).get("listen")):
                require(child.returncode is None, "daemon_exited")
                await asyncio.sleep(0.02)
        info = harness.read_owned_daemon(home, port)
        require(info["pid"] == child.pid and info["listen"] == listen, "wrong_daemon")
        token = (home / "local-credential").read_text().strip()
        require(len(token) == 43, "credential_format")
        report["phase"] = "subscribe"
        async with asyncio.timeout(15):
            agent, streams = await exercise(root, f"ws://{listen}/ws", token, report)
        report["phase"] = "cleanup"
        require(child.returncode is None, "daemon_exited")
    finally:
        await stop_child(child)
        log = root / "peer-processes.jsonl"
        peers = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        pids = {event["pid"] for event in peers if event["kind"] == "spawn"}
        report["daemon_exit"] = child.returncode
        report["cleanup"] = child.returncode is not None and all(
            harness._proc_identity(pid) is None for pid in pids)
    require(pids and report["cleanup"], "process_cleanup_failed")
    require(child.returncode == 0, "daemon_shutdown_failed")
    # Read once the daemon has exited: no moving tail or partial final line.
    report["phase"] = "compare"
    expected = persisted(home / "timelines" / f"{agent}.jsonl", PAYLOAD_BYTES)
    report["durable_rows"] = len(expected)
    for name, rows in streams.items():
        report[name] = {"rows": len(rows), **differences(expected, rows)}
    require(all(rows == expected for rows in streams.values()), "timeline_mismatch")


def interrupt(signum, frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupt)
    report = {"ok": False, "phase": "startup", "fast_rpc": {},
              "stream_hz": STREAM_HZ, "payload_bytes": PAYLOAD_BYTES}
    try:
        with tempfile.TemporaryDirectory(prefix="ws-rejoin-", dir="/tmp") as temp:
            asyncio.run(run(args.binary, Path(temp), report))
        report.update(ok=True, phase="complete")
    except (CheckError, WebSocketError) as exc:
        report["error"] = str(exc)
    except (Exception, KeyboardInterrupt) as exc:
        report["error"] = type(exc).__name__  # Never print raw frames, paths or provider logs.
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
