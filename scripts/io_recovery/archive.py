"""Archive publication, trim decision, WAL recovery and TTL sweep cases."""

import hashlib
import json

from matrix import ACK, STEP, WRITE, atomic_sites, atomic_steps, faults, published, remnants
from oracle import append, private, recover
from probe import Fault, check, digest

BASE = 9
NEXT = 141  # crosses the 128-event sparse index boundary, even after BASE
TOTAL = 150

# Expected publication order. A short write with a receipt completed all steps.
TRIM = ("suffix.write", "suffix.sync", *atomic_steps("receipt"), "trim.rename", "trim.dir")
ADVANCE = ("advance.prepare", *atomic_steps("wal"), "advance.rename", "advance.dir",
           *atomic_steps("manifest"), *atomic_steps("receipt"), "wal.clear", "wal.dir_clear")


def crossed(steps, fault, boundary):
    if fault.acknowledged:
        return True
    if fault.site == boundary:
        return fault.mode == "after"
    return steps.index(fault.site) > steps.index(boundary)


def cases():
    for name in ("segment", "cold_index"):
        for op in ("write", "sync", "rename"):
            for mode in WRITE if op == "write" else STEP:
                yield "compact", Fault(f"{name}.{op}", mode)
    for mode in STEP:
        yield "compact", Fault("archive.dir", mode)
    for fault in (*atomic_sites("manifest"), ACK):
        yield "compact", fault
    for site in ("packed.frame", "packed.directory"):
        for mode in WRITE:
            yield "pack", Fault(site, mode)
    for op in ("pack", "extend"):
        for fault in (Fault("segment.sync", "error"), Fault("segment.rename", "after"),
                      Fault("manifest.rename", "before"), Fault("manifest.rename", "after"), ACK):
            yield op, fault
    for op, steps in (("trim", TRIM), ("advance", ADVANCE)):
        for fault in (*faults(steps), ACK):
            yield op, fault
    for site in ("cleanup.protect", "cleanup.unlink", "cleanup.sync"):
        for mode in STEP:
            yield "cleanup", Fault(site, mode)


def verify_root(probe, cold):
    path = probe.data / "agent.archive.json"
    private(path)
    root = json.loads(path.read_bytes())
    check(root["agent_id"] == "agent", "archive agent")
    segments = root.get("segments", [root])
    start = 1
    for segment in segments:
        check(segment["first_seq"] == start and segment["rows"] == segment["last_seq"] - start + 1,
              "archive segment seam")
        start = segment["last_seq"] + 1
        if "archive_path" in segment:
            path = probe.data / segment["archive_path"].split("/")[-1]
            sha = path.stem.split("-")[-1]
        else:
            sha = segment["sha256"]
            ext = "zarc" if segment.get("packed") else "cold"
            path = probe.data / f"agent.archive-{sha}.{ext}"
        private(path)
        if path.suffix == ".zarc":
            # Packed names bind the directory, not the compressed bytes. The
            # real range and snapshot reads separately verify frame payloads.
            raw = path.read_bytes()
            frames = int.from_bytes(raw[-8:], "little")
            check(0 < frames <= 8192 and raw[-64:-56] == b"PSZDIR01", "packed directory")
            check(hashlib.sha256(raw[-64 - frames * 56:]).hexdigest() == sha, "packed digest")
        else:
            check(digest(path) == sha, "referenced segment digest")
        if index := segment.get("index_sha256"):
            path = probe.data / f"agent.archive-{index}.cidx"
            private(path)
            check(digest(path) == index, "referenced index digest")
    check(start == cold + 1, "wrong archive generation")


def run_cleanup(probe, fault):
    for end in (129, NEXT):
        check(probe.call("compact", through=end) == end, "cleanup preparation")
    old = set(probe.data.glob("agent.archive-*"))
    check(len(old) == 4, "expected two segments and two indexes")
    report = probe.call("cleanup", fault)
    removed = {"cleanup.protect": 0, "cleanup.unlink": int(fault.mode != "before"),
               "cleanup.sync": 2}[fault.site]
    if not fault.killed:
        check(report["removed"] + report["indexes"] == removed, "cleanup counts")
    check(len(old - set(probe.data.glob("agent.archive-*"))) == removed, "unsafe unlink")
    verify_root(probe, NEXT)
    result = recover(probe, cold=NEXT, cleanup=True)
    check(result["cleanup"]["removed"] + result["cleanup"]["indexes"] == 2 - removed,
          "cleanup did not resume")
    verify_root(probe, NEXT)
    return result


def run(probe, op, fault):
    append(probe, "seed", TOTAL, 0)
    if op == "cleanup":
        return run_cleanup(probe, fault)
    check(probe.call("compact", through=BASE) == BASE, "seed archive")
    root = probe.data / "agent.archive.json"
    prior = root.read_bytes()
    hot = probe.data / "agent.jsonl"
    source = hot.read_bytes().splitlines(keepends=True)
    if op == "advance":
        check(probe.call("trim", through=BASE) > 0, "initial cut")
    before = hot.stat().st_ino
    reply = probe.call(op, fault, through=BASE if op == "trim" else NEXT)
    if fault.acknowledged:
        check(reply == NEXT if op != "trim" else reply > 0, "incorrect publication receipt")
    # Read the crash image before index_stats can replay/roll back the WAL.
    cut, cold, initial_root, version, pending = 0, BASE, BASE, 0, False
    if op == "trim":
        cut = BASE if crossed(TRIM, fault, "trim.rename") else 0
        version = int(crossed(TRIM, fault, "receipt.rename"))
    elif op == "advance":
        cold = cut = NEXT if crossed(ADVANCE, fault, "advance.rename") else BASE
        initial_root = NEXT if crossed(ADVANCE, fault, "manifest.rename") else BASE
        version = 2 if crossed(ADVANCE, fault, "receipt.rename") else 1
        pending = crossed(ADVANCE, fault, "wal.rename") and not crossed(ADVANCE, fault, "wal.clear")
    elif fault.acknowledged or (fault.site.startswith("manifest.") and published(fault)):
        cold = initial_root = NEXT
    check((hot.stat().st_ino != before) == (cut > (BASE if op == "advance" else 0)),
          "incorrect hot rename decision")
    check(hot.read_bytes() == b"".join(source[cut:]), "torn or wrong hot suffix")
    if initial_root == BASE:
        check(prior == root.read_bytes(), "old root replaced prematurely")
    verify_root(probe, initial_root)
    receipt = probe.data / "agent.trim.json"
    check(receipt.exists() == bool(version), "wrong trim receipt presence")
    if version:
        private(receipt)
        check(json.loads(receipt.read_bytes())["cut"]["version"] == version, "wrong trim receipt")
    wal = probe.data / "agent.trim.wal"
    check(wal.exists() == pending, "wrong WAL lifetime")
    if pending:
        private(wal)
    temps = remnants(probe, fault)
    result = recover(probe, cold=cold, cut=cut, cleanup=True)
    verify_root(probe, cold)
    if op in ("pack", "compact") and cold == NEXT:
        check(result["cleanup"]["removed"] == 1, "obsolete segment not reclaimed")
    result.update(temps=temps, initial_root=initial_root, receipt_version=version, pending_wal=pending)
    return result
