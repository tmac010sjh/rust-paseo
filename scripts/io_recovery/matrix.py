"""Deterministic site -> expected visible state, independent of the child."""

import json

from oracle import append, private, recover
from probe import Fault, check, digest

WRITE = ("error", "short", "partial", "torn")
STEP = ("error", "before", "after")
ACK = Fault("ack", "after")


def atomic_steps(name):
    return tuple(f"{name}.{op}" for op in ("write", "sync", "rename", "dir"))


def faults(steps):
    for site in steps:
        for mode in WRITE if site.endswith(".write") else STEP:
            yield Fault(site, mode)


def atomic_sites(name):
    yield from faults(atomic_steps(name))


def published(fault):
    return (fault.acknowledged or fault.site.endswith(".dir") or
            (fault.site.endswith(".rename") and fault.mode == "after"))


def basic_cases():
    for operation in ("atomic", "replace"):
        for fault in (*atomic_sites(operation), ACK):
            yield operation, fault
    for op in ("append.dir", "append.write", "append.sync", "index.truncate",
               "index.record", "index.header", "index.sync", "index.dir"):
        for mode in WRITE if op.endswith(("write", "record", "header")) else STEP:
            yield "append", Fault(op, mode)
    for fault in (*atomic_sites("integrity"), ACK):
        yield "append", fault


def remnants(probe, fault):
    temps = [p for directory in (probe.home, probe.data) for p in directory.glob(".*")
             if p.name.startswith((".paseo-", ".archive-", ".trim-"))]
    for path in temps:
        private(path)
    check(fault.killed or not temps, "normal error leaked temporary")
    return len(temps)


def run_basic(probe, op, fault):
    append(probe, "seed", 130, 0)
    if op == "atomic":
        path = probe.home / "state.json"
        old = {"generation": 1, "payload": [3, 4]}
        new = {"generation": 2, "payload": [9, 8, 7, 6]}
        probe.call("atomic", state=old)
        probe.call("atomic", fault, state=new)
        private(path)
        expected = new if published(fault) else old
        check(path.read_text() == json.dumps(expected, indent=2) + "\n", "torn or wrong atomic state")
        result = recover(probe)
        check(json.loads(path.read_text()) == expected, "atomic state changed on reopen")
        result["generation"] = expected["generation"]
    elif op == "replace":
        index = probe.data / "agent.index"
        original = digest(index)
        damaged = index.read_bytes()[:-11]
        index.write_bytes(damaged)
        reply = probe.call("index", fault)
        if fault.acknowledged:
            check(reply == 130, "incorrect rebuild reply")
        if published(fault):
            check(digest(index) == original, "replacement not complete")
        else:
            check(index.read_bytes() == damaged, "old index changed before rename")
        result = recover(probe, rebuild=not published(fault))
        check(digest(index) != original, "index not updated by follow-up")
    else:
        hot = probe.data / "agent.jsonl"
        integrity = probe.data / "agent.integrity"
        before = hot.read_bytes()
        # Steady appends atomically publish a disposable hint after JSONL
        # sync. Only a locked rescan durably replaces it. Force that path
        # before the append when testing the file and directory barriers.
        repairing = fault.site in ("integrity.sync", "integrity.dir")
        if repairing:
            integrity.write_bytes(b"stale")
        old_stamp = integrity.read_bytes()
        append(probe, "inflight", 3, 130, fault)
        prefix, torn = None, b""
        if not fault.acknowledged:
            prefix = 3
            if repairing or fault.site == "append.dir" or fault == Fault("append.write", "error"):
                prefix = 0
            elif fault.site == "append.write":
                prefix, torn = 1, b'{"seq":'
        # Check the crash image before any opener can repair it. The stamp
        # commits separately from the bytes and must never bless a partial row.
        raw = hot.read_bytes()
        check(raw.startswith(before), "acknowledged JSONL prefix changed")
        suffix = raw[len(before):]
        check(suffix.count(b"\n") == (3 if prefix is None else prefix) and
              suffix.rsplit(b"\n", 1)[-1] == torn, "wrong crash suffix")
        if repairing:
            check(raw == before, "append ran before integrity recovery finished")
            private(integrity)
        stamp_committed = (fault.acknowledged or fault.site.startswith("index.") or
                           (fault.site.startswith("integrity.") and published(fault)))
        check((integrity.read_bytes() != old_stamp) == stamp_committed, "wrong integrity generation")
        stale = prefix not in (None, 0) and fault.site not in ("index.sync", "index.dir")
        result = recover(probe, prefix=prefix, torn=torn, rebuild=stale)
        result["unconfirmed_prefix"] = prefix
    result["temps"] = remnants(probe, fault)
    return result
