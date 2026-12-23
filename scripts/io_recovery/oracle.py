"""The parent owns the expected events. Never build expectations from storage output."""

import json
from pathlib import Path
import stat

from probe import check, digest


def entries(label, count):
    return [{"timestamp": "offline", "item": {"type": "assistant_message",
             "text": f"{label}/{i}\n离线"}, "turnId": f"{label}-{i}"} for i in range(count)]


def rows(items, head=0):
    return [{"seq": head + n, **entry} for n, entry in enumerate(items, 1)]


def append(probe, label, count, head, fault=None):
    batch = entries(label, count)
    reply = probe.call("append", fault, head=head, entries=batch)
    if fault is None or fault.acknowledged:
        check(reply == {"head": head + count, "rows": rows(batch, head)}, "bad append receipt")


def expected(ledger, prefix):
    records = [json.loads(line) for line in ledger.read_text().splitlines()]
    check(len(records) > 0 and len(records) % 2 == 0, "incomplete parent ledger")
    confirmed = 0
    events = []
    for send, recv in zip(records[::2], records[1::2], strict=True):
        request = send["request"]
        check(recv["op"] == request["op"], "ledger order")
        if request["op"] != "append":
            continue
        check(request["head"] == len(events), "unexpected request head")
        batch = request["entries"]
        if recv["ack"]:
            confirmed += len(batch)
            events.extend(batch)
        else:
            check(prefix is not None and 0 <= prefix <= len(batch), "unclassified append")
            events.extend(batch[:prefix])
            prefix = None
    check(confirmed > 0 and prefix is None, "missing confirmed events or incorrect classification")
    return rows(events), confirmed


def match(actual, wanted, source):
    ids = [item["turnId"] for item in actual]
    check(len(ids) == len(set(ids)), f"{source}: duplicate event")
    check(len(actual) >= len(wanted), f"{source}: lost event")
    check(actual == wanted, f"{source}: unexpected event, order or content")


def private(path: Path):
    check(path.is_file() and not path.is_symlink() and stat.S_IMODE(path.stat().st_mode) == 0o600,
          "not a private regular file")


def inspect(probe, prefix, cold, cut, *, stable=False, rebuild=False):
    wanted, confirmed = expected(probe.ledger, prefix)
    result = probe.call("inspect")
    match(result["scan"], wanted, "snapshot")
    match(result["range"], wanted, "range")
    match(result["cold"], wanted[:cold], "archive")
    hot = probe.data / "agent.jsonl"
    index = probe.data / "agent.index"
    private(hot)
    private(index)
    raw = hot.read_bytes()
    check(raw.endswith(b"\n"), "incomplete JSONL")
    match([json.loads(line) for line in raw.splitlines()], wanted[cut:], "disk")
    check(result["head"] == len(wanted), "wrong snapshot head")
    check(result["indexed"] == len(wanted) - cut and result["bytes"] == len(raw), "index coverage")
    if stable:
        check(not result["rebuilt"] and not result["incremental"], "index not reusable")
    if rebuild:
        check(result["rebuilt"], "expected index repair")
    check(not (probe.data / "agent.trim.wal").exists(), "unresolved WAL")
    return {"confirmed": confirmed, "visible": len(wanted), "cold": cold, "cut": cut,
            "rebuilt": result["rebuilt"], "raw_sha256": digest(hot), "index_sha256": digest(index)}


def recover(probe, *, prefix=None, cold=0, cut=0, rebuild=False, torn=b"", cleanup=False):
    first = inspect(probe, prefix, cold, cut, rebuild=rebuild)
    second = inspect(probe, prefix, cold, cut, stable=True)
    check({**first, "rebuilt": False} == second, "second reopen changed state")
    copies = list(probe.data.glob("agent.jsonl.corrupt.*"))
    check(len(copies) == int(bool(torn)), "unexpected quarantine count")
    if torn:
        private(copies[0])
        check(copies[0].read_bytes() == torn, "wrong quarantined suffix")
    report = None
    if cleanup:
        report = probe.call("cleanup")
        check(report["complete"] and not report["busy"] and not report["errors"], "cleanup failed")
    append(probe, "after", 1, first["visible"])
    last = inspect(probe, prefix, cold, cut, stable=True)
    check(last["confirmed"] == first["confirmed"] + 1, "follow-up not acknowledged")
    check(len(list(probe.data.glob("agent.jsonl.corrupt.*"))) == len(copies), "repeated repair")
    return {"first": first, "after": last["visible"], "cleanup": report}
