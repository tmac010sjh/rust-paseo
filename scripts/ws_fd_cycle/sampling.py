"""Linux child-only descriptor snapshots and post-disconnect barriers."""
import asyncio
from itertools import groupby
import os
import stat
import time


KINDS = ("socket", "pipe", "anon_inode", "file", "other")
INTERVAL = 0.03
STABLE = 3
BUDGET = 1.0


class CheckError(Exception):
    """Only constant diagnostic codes may be reported."""


def require(condition, code):
    if not condition:
        raise CheckError(code)


def validate(counts):
    require(isinstance(counts, dict) and counts.keys() == {*KINDS, "total"}
            and all(type(n) is int and n >= 0 for n in counts.values())
            and counts["total"] == sum(counts[k] for k in KINDS) > 0, "invalid_counts")


def kind(path):
    mode = os.stat(path).st_mode
    if stat.S_ISSOCK(mode):
        return "socket"
    if stat.S_ISFIFO(mode):
        return "pipe"
    if stat.S_ISREG(mode):
        return "file"
    if os.readlink(path).startswith("anon_inode:"):
        return "anon_inode"
    return "other"


def fd_set(child):
    require(child.returncode is None and child.pid != os.getpid(), "not_live_child")
    names = set(os.listdir(f"/proc/{child.pid}/fd"))
    require(names, "empty_table")
    return names


def classify(child, names):
    """None means proven table churn, never a usable partial sample."""
    counts = dict.fromkeys(KINDS, 0)
    for name in names:
        try:
            counts[kind(f"/proc/{child.pid}/fd/{name}")] += 1
        except FileNotFoundError:
            if name not in fd_set(child):
                return None
            raise
    if names != fd_set(child):
        return None
    counts["total"] = len(names)
    validate(counts)
    return counts


def snapshot(child):
    # Closing sockets can disappear between getdents and stat. Restart only
    # on confirmed membership changes, within this barrier's original clock.
    try:
        for _ in range(3):
            counts = classify(child, fd_set(child))
            if counts is not None:
                return counts
    except OSError:
        raise CheckError("incomplete_snapshot") from None
    raise CheckError("unstable_table")


def timed(child, start):
    counts = snapshot(child)
    return time.monotonic() - start, counts


def stable(base, polls):
    return len(polls) >= STABLE and all(counts == base for _, counts in polls[-STABLE:])


def summarize(base, polls, budget):
    validate(base)
    require(len(polls) >= STABLE, "missing_polls")
    previous = -1
    for elapsed, counts in polls:
        validate(counts)
        require(0 <= elapsed < float("inf") and elapsed > previous, "invalid_clock")
        previous = elapsed
    elapsed, tail = polls[-1]
    recovered = stable(base, polls) and elapsed <= budget
    require(recovered or elapsed >= budget, "truncated_window")
    return {
        "immediate": polls[0][1], "tail": tail, "samples": len(polls),
        "elapsed_ms": round(elapsed * 1000, 3),
        "recovery_ms": round(polls[-STABLE][0] * 1000, 3) if recovered else None,
        "state": ("retained" if not recovered else
                  "transient" if any(c != base for _, c in polls) else "clean"),
    }


async def recover(child, base, start, first, budget=BUDGET):
    # Take the immediate sample at the actual close/hold barrier, not after sleeping.
    polls = [first]
    while polls[-1][0] < budget and not stable(base, polls):
        await asyncio.sleep(INTERVAL)
        polls.append(timed(child, start))
    return summarize(base, polls, budget)


def verdict(base, rounds, expected, final):
    """Online sockets are a positive control, never part of the growth trend."""
    validate(base)
    validate(final)
    require(len(rounds) == expected > 0, "missing_round")
    for row in rounds:
        for barrier in ("before", "live", "immediate", "tail"):
            validate(row.get(barrier))
        require(row["live"]["socket"] > base["socket"], "no_live_socket")
        require(type(row.get("samples")) is int and row["samples"] >= STABLE
                and row.get("state") in ("retained", "transient", "clean"), "missing_window")
        elapsed = row.get("elapsed_ms")
        require(type(elapsed) in (int, float) and 0 < elapsed < float("inf")
                and "recovery_ms" in row, "missing_timing")
        recovery = row["recovery_ms"]
        if row["state"] == "retained":
            require(recovery is None, "unexpected_recovery")
        else:
            require(type(recovery) in (int, float) and 0 <= recovery <= elapsed, "missing_recovery")
    growth = []
    for key in KINDS:
        # A leak in just one alternating mode gives a staircase, not a ramp.
        ends = [n for n, _ in groupby(row["tail"][key] for row in rounds)]
        if any(base[key] < a < b < c for a, b, c in zip(ends, ends[1:], ends[2:])):
            growth.append(key)
    retained = sum(row["state"] == "retained" for row in rounds)
    idle = all(row["before"] == row["tail"] == base for row in rounds) and final == base
    return {"ok": idle and not retained, "growth": growth, "retained": retained,
            "transient": sum(row["state"] == "transient" for row in rounds)}
