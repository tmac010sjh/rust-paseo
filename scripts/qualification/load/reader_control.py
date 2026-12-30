#!/usr/bin/env python3
"""Reproduce a reader failure on a known failed local ELF. Never a load gate."""
import argparse
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import time

from verify import (ROOT, extract_archive, measured_failures, native_target, package_native,
                    sha256, verification_guard)
from benchlib.integrity import ERROR_CODES, StreamIntegrity
from benchlib.model import BenchConfig, OPERATIONS
from benchlib.release import PEER, ReleaseTarget
from benchlib.websocket import WebSocketError
from observe import DescendantError, live_executable


def require(condition):
    if not condition:
        raise ValueError("reader_control_mismatch")


def failed_package(path, root):
    """Rebuild only the tar container, check against both archived digests before exec."""
    digest = sha256(path)
    target, _ = native_target()
    matches = [r for r in measured_failures() if r["package_binary_sha256"] == digest and r["target"] == target]
    require(len(matches) == 1)
    record = matches[0]
    archive = root / "failed.tar.gz"
    package_native(path, ROOT, record["sha"], target, archive)
    binary, bundle, extracted = extract_archive(archive, record["sha"], target, root)
    require(bundle == record["archive_sha256"] and extracted == digest)
    return binary, {"sha": record["sha"], "target": target, "archive_sha256": bundle,
                    "package_binary_sha256": extracted}


async def reader_fault(target, result):
    cfg = target.config
    blocked, healthy = await target.connect(0), await target.connect(0)
    session = blocked.session
    transport = session.socket.writer.transport
    events = StreamIntegrity(cfg)
    await target.begin_streams()
    epoch = float((target.root / "stream-epoch").read_text())
    events.started = time.monotonic()
    event_timeout = max(1, 5 / cfg.stream_hz)  # benchlib.load.consume after the first record

    def mark(name):
        result[name] = round(time.monotonic() - epoch, 4)
        # This snapshot updates once per second. It is a lower bound on output.
        source = target.source_diagnostics()["0"]
        result.setdefault("snapshots", {})[name] = {
            "source_emitted": source["emitted"], "source_healthy": source["healthy"],
            "source_age_ms": source.get("state_age_ms"),
            "readers": [{"last_seq": events.last.get(i), "queued": reader.session.events.qsize(),
                         "pending": len(reader.session.pending)} for i, reader in enumerate((blocked, healthy))],
        }

    async def read(index, subscriber):
        while True:
            timeout = asyncio.timeout(event_timeout)
            try:
                async with timeout:
                    event = await subscriber.next_event()
            except TimeoutError:
                if index != 0 or not timeout.expired():
                    mark("unexpected_event_timeout_s")
                    result["unexpected_timeout_reader"] = index
                    raise
                mark("reader_timeout_s")
                result["pending_at_reader_timeout"] = len(session.pending)
                # The default shared driver abandons this consumer on timeout.
                return
            except WebSocketError as error:
                mark("unexpected_event_error_s")
                result["unexpected_error_reader"] = index
                result["event_error"] = str(error) if str(error) in ERROR_CODES else "unknown"
                raise
            events.observe(index, event)

    async def workspace_timeout():
        before = session.counter
        deadline = asyncio.timeout(cfg.timeout)
        try:
            async with deadline:
                await blocked.request("workspace_ls", 0)
        except TimeoutError:
            require(deadline.expired() and session.counter == before + 1 and not session.pending)
            mark("workspace_timeout_s")
            return
        raise ValueError("workspace_did_not_time_out")

    async with asyncio.timeout(cfg.timeout):
        for index, subscriber in enumerate((blocked, healthy)):
            events.observe(index, await subscriber.next_event())
    require(await events.wait_first())
    async with asyncio.TaskGroup() as group:
        other_reader = group.create_task(read(1, healthy))
        # Only pause incoming bytes on the first client. Its WS request can still be sent.
        transport.pause_reading()
        try:
            mark("paused_s")
            async with asyncio.TaskGroup() as paused:
                paused.create_task(read(0, blocked))
                paused.create_task(workspace_timeout())
                async with asyncio.timeout(cfg.timeout), asyncio.TaskGroup() as checks:
                    checks.create_task(healthy.request("workspace_ls", 0))
                    checks.create_task(target.cli("workspace_ls", 0))
                result["other_ws_and_cli_workspace_valid"] = True
            require(session.failed is None and result["pending_at_reader_timeout"] == 1)
            result["queued_before_resume"] = session.events.qsize()
        finally:
            transport.resume_reading()
        mark("resumed_s")
        # Let the real WS reader fill the undrained event queue at the peer's normal cadence.
        try:
            await asyncio.wait_for(asyncio.shield(session.reader_task), session.events.maxsize / cfg.stream_hz + 5)
        finally:
            result.update(queue_depth=session.events.qsize(), queue_capacity=session.events.maxsize,
                          last_seq=[events.last.get(0), events.last.get(1)])
        require(session.failed == "stream_queue_full" and session.events.full())
        mark("queue_failure_observed_s")
        result["reader_error"] = session.failed
        rejected = []
        validated = []
        result.update(local_rejections=rejected, other_ws_validated=validated)
        for op in OPERATIONS:
            before = session.counter
            try:
                await blocked.request(op, 0)
            except WebSocketError as error:
                # PaseoSession.request increments counter before sending any request.
                require(str(error) == session.failed and session.counter == before and not session.pending)
                rejected.append(op)
            async with asyncio.timeout(cfg.timeout):
                await healthy.request(op, 0)
            validated.append(op)
        require(tuple(rejected) == OPERATIONS and healthy.session.failed is None)
        other_reader.cancel()
    require(not events.stats.errors and events.last[1] > events.last[0] and events.stats.counts == events.last)
    require(all(s["source_healthy"] is True for s in result["snapshots"].values()))
    result["last_seq"] = [events.last[0], events.last[1]]
    result["sequence_errors"] = events.stats.errors


async def stop_control(target, result):
    try:
        # This control leaves a producer streaming after a deliberately broken reader.
        # Cancel that turn through the independent control WS before stopping the daemon.
        if target.prompt_pids:
            reply = await target.control.request({"type": "cancel_agent_request", "agentId": target.agent_id})
            require(reply.get("agentId") == target.agent_id)
            result["cancel_acknowledged"] = True
    finally:
        try:
            await target.stop()
            result["peers_reaped"] = len(target.peer_pids)
        finally:
            result.update(daemon_reaped=target.process is not None and target.process.returncode is not None,
                          probe_root_removed=target.root is not None and not target.root.exists())


async def run_control(binary, result):
    target = ReleaseTarget("rust", rust_executable=binary)
    try:
        async with asyncio.timeout(60):
            await target.start(replace(BenchConfig(), connections=2, agents=1))
            _, live = live_executable(target.pid, binary)
            require(live == result["package_binary_sha256"])
            require(sha256(PEER) == target.peer_hash)
            result.update(live_binary_sha256=live, peer_sha256=target.peer_hash)
            await reader_fault(target, result)
            require(target.process.returncode is None and sha256(binary) == live)
    finally:
        await stop_control(target, result)
    require(result["daemon_reaped"] and result["probe_root_removed"] and result["peers_reaped"] > 0)


def failure_names(error):
    if isinstance(error, BaseExceptionGroup):
        return [name for child in error.exceptions for name in failure_names(child)]
    return [type(error).__name__]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    result = {"kind": "injected_reader_pause", "admissible": False, "eligible": False, "reproduced": False}
    try:
        with verification_guard():
            try:
                with tempfile.TemporaryDirectory(prefix="rp13e-reader-", dir="/tmp") as tmp:
                    binary, identity = failed_package(args.binary, Path(tmp))
                    result.update(identity)
                    asyncio.run(run_control(binary, result))
            except (Exception, KeyboardInterrupt) as error:
                result["control_errors"] = failure_names(error)
        result.update(reproduced="control_errors" not in result, no_orphans=True)
    except (Exception, KeyboardInterrupt) as error:
        result["error"] = type(error).__name__
        if isinstance(error, DescendantError):
            result.update(no_orphans=False, orphan_counts=error.counts)
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result["reproduced"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
