#!/usr/bin/env python3
"""RP-7I: a bounded read-only rolling switch on two private Rust daemons."""
import argparse
import asyncio
from contextlib import AsyncExitStack
import json
import os
from pathlib import Path
import secrets
import signal
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from upgrade_drain.loopback import Router, launch, require
from upgrade_drain.probes import Samples, connect, probe, reason


class Drill:
    def __init__(self, router, old, candidate, token, report):
        self.router = router
        self.old = old
        self.candidate = candidate
        self.token = token
        self.report = report
        self.phase = "baseline"
        self.expected = old
        self.stop = False
        self.boundary = asyncio.Lock()
        self.successes = {}
        self.samples = {name: Samples() for name in ("fresh", "held_old", "held_candidate")}

    async def fresh_connections(self):
        # One sequential canary, never a batch of parallel connection attempts.
        while not self.stop:
            async with self.boundary:
                phase = self.phase
                try:
                    with self.samples["fresh"].measure():
                        async with asyncio.timeout(2):
                            others = await probe(self.router.endpoint, self.token, self.expected)
                            if self.expected is self.old or phase == "post_exit":
                                require(others >= 1, "held_socket_not_visible")
                except Exception:
                    # Keep measuring until recovery. Even a single failure fails the run.
                    pass
                else:
                    self.successes[phase] = self.successes.get(phase, 0) + 1
            await asyncio.sleep(0.02)

    async def observe(self, phase):
        self.phase = phase
        async with asyncio.timeout(3):
            while self.successes.get(phase, 0) < 2:
                await asyncio.sleep(0.01)

    async def promote(self, timeout):
        try:
            async with asyncio.timeout(timeout):
                await probe(self.candidate.endpoint, self.token, self.candidate)
        except TimeoutError:
            return False
        # Linearize the flip between fresh probes so their expected backend is
        # unambiguous. Neither the readiness RPC nor held sockets take this lock.
        async with self.boundary:
            self.router.target = self.candidate
            self.expected = self.candidate
            self.phase = "overlap"
        return True

    async def hold(self, stack, backend):
        with self.samples["held_" + backend.name].measure():
            client = await stack.enter_async_context(connect(self.router.endpoint, self.token, backend))
            await client.read()
            return client

    async def roll(self, old_stack, new_stack, held):
        await self.observe("baseline")
        with self.candidate.paused():
            self.phase = "unready"
            promoted = await self.promote(0.4)
            require(not promoted and self.router.target is self.old, "unready_promoted")
            self.report["expected_readiness_timeouts"] = 1
            require(self.successes.get("unready"), "no_sample_during_gate")
            await self.observe("fallback")
            with self.samples["held_old"].measure():
                await held.read()

        require(await self.promote(3), "candidate_not_ready")
        old_admissions = self.router.accepted["old"]
        survivor = await self.hold(new_stack, self.candidate)
        await self.observe("overlap")
        await self.router.wait_count(self.old, 1)
        with self.samples["held_old"].measure():
            require(await held.read() == 0, "unexpected_old_sockets")
        with self.samples["held_candidate"].measure():
            await survivor.read()

        self.phase = "draining"
        start = time.monotonic()
        await old_stack.aclose()  # Voluntary WS close, not a forced proxy disconnect.
        await self.router.wait_count(self.old, 0)
        others = await probe(self.old.endpoint, self.token, self.old)
        require(others == 0, "old_not_drained")
        self.report["drain"] = {"old_tunnels_before": 1, "old_tunnels_after": 0,
                                "other_active_sockets": others,
                                "elapsed_ms": round(1000 * (time.monotonic() - start), 3)}
        await self.old.retire()
        await self.observe("post_exit")
        with self.samples["held_candidate"].measure():
            await survivor.read()
        require(self.router.accepted["old"] == old_admissions, "new_admission_to_old")

    async def run(self):
        try:
            async with AsyncExitStack() as old_stack, AsyncExitStack() as new_stack:
                held = await self.hold(old_stack, self.old)
                monitor = asyncio.create_task(self.fresh_connections())
                try:
                    await self.roll(old_stack, new_stack, held)
                finally:
                    self.stop = True
                    await monitor
        finally:
            end = time.monotonic()
            streams = {name: samples.report(end) for name, samples in self.samples.items()}
            self.report.update(phase=self.phase, fresh_successes=self.successes, streams=streams,
                               failures=sum(s["failures"] for s in streams.values()),
                               longest_unavailable_ms=max(s["longest_unavailable_ms"]
                                                          for s in streams.values()))
        require(self.report["failures"] == 0, "routed_probe_failure")


async def exercise(binary, candidate_binary, root, report):
    token = secrets.token_urlsafe(32)
    exits = report["daemon_exits"]
    async with (launch(binary, root / "old", token, exits) as old,
                launch(candidate_binary, root / "candidate", token, exits) as candidate):
        require(old.endpoint != candidate.endpoint and old.server_id != candidate.server_id,
                "non_distinct_daemons")
        same_binary = os.path.samefile(f"/proc/{old.process.pid}/exe", f"/proc/{candidate.process.pid}/exe")
        await probe(old.endpoint, token, old)
        report["phase"] = "routing"
        async with Router(old) as router:
            try:
                await Drill(router, old, candidate, token, report).run()
                await router.wait_count(candidate, 0)
            finally:
                report.update(admissions=router.accepted, forward_errors=router.errors)
            require(not router.tunnels and not router.errors, "forwarding_failure")
        report["phase"] = "cleanup"
        await candidate.retire()
        report["versions"] = {"old": old.version, "candidate": candidate.version}
        report["scope"] = ("same_binary" if same_binary else
                           "same_version_distinct_files" if old.version == candidate.version else
                           "cross_version_pair")
        report["cross_version_tested"] = old.version != candidate.version
    require(exits == {"old": 0, "candidate": 0}, "cleanup_failed")


async def run(args, report):
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, interrupt)
    binary = args.binary.resolve(strict=True)
    candidate = args.candidate.resolve(strict=True) if args.candidate else binary
    async with asyncio.timeout(30):
        with tempfile.TemporaryDirectory(prefix="upgrade-drain-") as directory:
            root = Path(directory)
            await exercise(binary, candidate, root, report)
        require(not root.exists(), "tempdir_not_removed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="trusted local rust-paseo executable")
    parser.add_argument("--candidate", type=Path, help="optional second trusted rust-paseo build")
    report = {"ok": False, "phase": "startup", "daemon_exits": {},
              "expected_readiness_timeouts": 0, "cross_version_tested": False}
    try:
        asyncio.run(run(parser.parse_args(), report))
    except (Exception, asyncio.CancelledError, KeyboardInterrupt) as error:
        report["error"] = reason(error)
    else:
        report.update(ok=True, phase="complete")
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
