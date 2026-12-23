"""Local positive control: one ACK per change to the live child's FD table."""
import os
import socket
import sys
import tempfile
import time
from contextlib import ExitStack


def worker():
    with ExitStack() as held:
        print("ready", flush=True)
        for command in sys.stdin.buffer:
            if command == b"hold\n":
                held.enter_context(tempfile.TemporaryFile())
                for fd in os.pipe():
                    held.callback(os.close, fd)
                for sock in socket.socketpair():
                    held.enter_context(sock)
            elif command == b"release\n":
                held.close()
            elif command == b"quit\n":
                return
            else:
                sys.exit(2)
            print("ok", flush=True)


async def calibrate(child):
    from sampling import KINDS, classify, fd_set, recover, require, snapshot, timed, verdict

    async def change(command):
        child.stdin.write(command + b"\n")
        await child.stdin.drain()
        require(await child.stdout.readline() == b"ok\n", "control_ack")

    require(await child.stdout.readline() == b"ready\n", "control_start")
    base = snapshot(child)
    step = {"socket": 2, "pipe": 2, "file": 1}
    rows = []
    for n in range(1, 4):
        before = snapshot(child)
        await change(b"hold")
        live = snapshot(child)
        require(all(live[k] - base[k] == n * step.get(k, 0) for k in KINDS), "control_delta")
        start = time.monotonic()
        result = await recover(child, base, start, timed(child, start))
        require(result["tail"] == live, "unexpected_release")
        rows.append({"before": before, "live": live, **result})
    negative = verdict(base, rows, 3, snapshot(child))
    require(not negative["ok"] and negative["retained"] == 3
            and set(negative["growth"]) == step.keys(), "growth_not_detected")

    # Make the release deterministic: only after sampling the still-held handles.
    start = time.monotonic()
    first = timed(child, start)
    stale = fd_set(child)
    await change(b"release")
    require(classify(child, stale) is None, "partial_table_accepted")
    released = await recover(child, base, start, first)
    require(released["state"] == "transient" and released["tail"] == base, "release_not_seen")
    child.stdin.write(b"quit\n")
    await child.stdin.drain()
    await child.wait()
    require(child.returncode == 0, "control_exit")
    return {"held_totals": [r["tail"]["total"] for r in rows], "growth": negative["growth"],
            "rejected": not negative["ok"], "baseline": base, "released": released}


if __name__ == "__main__":
    worker()
