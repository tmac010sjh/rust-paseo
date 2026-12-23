#!/usr/bin/env python3
"""Real, offline storage crash matrix. Deliberately no case filter in this gate."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import archive
from matrix import basic_cases, run_basic
from oracle import append, inspect
from probe import BUILD, ROOT, SHARED, Fault, Mismatch, Probe, build, check, digest, validate_reply


def negative_controls(binary, work):
    rejected = []
    for kind in ("lost event", "duplicate event", "false success"):
        with TemporaryDirectory(prefix="io-recovery-", dir=work) as tmp:
            probe = Probe(binary, Path(tmp))
            append(probe, "seed", 3, 0)
            path = probe.data / "agent.jsonl"
            if kind == "lost event":
                path.write_bytes(b"".join(path.read_bytes().splitlines(keepends=True)[:-1]))
            elif kind == "duplicate event":
                # Valid next sequence, repeated application identity.
                row = json.loads(path.read_bytes().splitlines()[-1])
                with path.open("a") as stream:
                    stream.write(json.dumps({**row, "seq": 4}) + "\n")
            else:
                fault = Fault("append.sync", "error")
                append(probe, "unconfirmed", 3, 3, fault)
                trace = probe.trace[-1]
            try:
                if kind == "false success":
                    # Mutate just the receipt of a real, hit EIO. All bytes can
                    # be visible in this case, so replay alone cannot catch it.
                    validate_reply("append", fault, trace["exit"],
                                   trace["hits"] + [{"op": "append", "ok": True}])
                else:
                    inspect(probe, None, 0, 0)
            except Mismatch as error:
                check(kind in str(error), f"negative control failed for wrong reason: {error}")
                rejected.append(kind)
            else:
                raise Mismatch(f"negative control undetected: {kind}")
    check(len(rejected) == 3, "incomplete negative controls")
    return rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record", action="store_true", help="retain sanitized results alongside this script")
    args = parser.parse_args()
    cases = [*basic_cases(), *archive.cases()]
    expected = {"atomic": 14, "append": 41, "replace": 14, "compact": 37,
                "advance": 55, "trim": 27, "pack": 13, "extend": 5, "cleanup": 9}
    check(Counter(op for op, _ in cases) == expected and len(set(cases)) == len(cases),
          "incomplete or duplicated matrix")
    source = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    with TemporaryDirectory(prefix="rp12c-", dir=Path(__file__).parent) as work:
        binary = build(Path(work))
        command = ["$CARGO_TARGET_DIR" if arg == SHARED else arg for arg in BUILD]
        report = {"source": source, "command": command, "binary": digest(binary), "samples": []}
        report["rejected"] = negative_controls(binary, work)
        for op, fault in cases:
            name = f"{op}/{fault.site}/{fault.mode}"
            with TemporaryDirectory(prefix="io-recovery-", dir=work) as tmp:
                probe = Probe(binary, Path(tmp))
                try:
                    runner = run_basic if op in {"atomic", "replace", "append"} else archive.run
                    result = runner(probe, op, fault)
                except Exception:
                    print(f"FAIL {name}: {probe.trace}", flush=True)
                    raise
                report["samples"].append({"case": name, **result, "trace": probe.trace})
                print(f"PASS {name}", flush=True)
        check(len(report["samples"]) == sum(expected.values()), "missing results")
        samples = report.pop("samples")
        report.update({"counts": expected, "processes": sum(len(r["trace"]) for r in samples),
                       "sigkill": sum(s["exit"] < 0 for r in samples for s in r["trace"]),
                       "checked_acks": sum(r["first"]["confirmed"] + 1 for r in samples)})
        print(json.dumps(report, sort_keys=True))
        if args.record:
            output = Path(__file__).with_name("evidence.jsonl")
            report["columns"] = ["case", "exit", "errno", "ack", "short_bytes", "confirmed_before_followup",
                                 "visible", "cold", "cut", "rebuilt", "after", "temporary_files", "generation",
                                 "initial_root", "receipt_version", "pending_wal"]
            # No local paths, timestamps, data, PIDs, or generated filenames.
            lines = []
            for sample in samples:
                target, = [step for step in sample["trace"] if step["hits"]]
                first = sample["first"]
                lines.append(json.dumps([sample["case"], target["exit"], target["errno"], target["ack"],
                                         target["hits"][0]["bytes"],
                                         first["confirmed"], first["visible"], first["cold"], first["cut"],
                                         first["rebuilt"], sample["after"], sample.get("temps", 0),
                                         sample.get("generation"), sample.get("initial_root"),
                                         sample.get("receipt_version"), sample.get("pending_wal")]))
            output.write_text("\n".join([json.dumps(report), *lines]) + "\n")


if __name__ == "__main__":
    main()
