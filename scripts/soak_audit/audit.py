#!/usr/bin/env python3
"""Audit saved v1 chaos checkpoints offline. Supply reused-seed experiments separately."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path

if __package__:
    from . import trends
else:
    import trends


# _campaign_report counts only the first four; run_once emits all six.
COUNTED = ("agent_create_cancel_burst", "corrupt_timeline_recovery",
           "sigkill_restart", "slow_consumer_storm")
PHASES = COUNTED + ("daemon_cleanup", "resource_leak_check")
STATUSES = ("passed", "failed", "skipped")


class Invalid(ValueError):
    def __init__(self, code: str, **counts):
        self.issue = {"code": code, **counts}


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise Invalid("duplicate_json_key")
    return obj


def read_checkpoint(path: Path) -> dict:
    doc = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_keys)
    if not isinstance(doc, dict) or type(doc.get("schema_version")) is not int or doc["schema_version"] != 1:
        raise Invalid("unsupported_schema")
    if "error" in doc:
        raise Invalid("campaign_error")
    seed = doc.get("seed")
    hours = trends.number(doc.get("duration_hours_requested"))
    if (type(seed) is not int or hours is None or hours > 168 or
            ("run_id" in doc and not (isinstance(doc["run_id"], str) and doc["run_id"]))):
        raise Invalid("invalid_run_key")
    declared, rows = doc.get("iterations"), doc.get("reports")
    if type(declared) is not int or declared < 1 or not isinstance(rows, list):
        raise Invalid("invalid_checkpoint")
    present = sum(isinstance(r, dict) and isinstance(r.get("scenarios"), list) for r in rows)
    if declared != len(rows) or present != declared:
        raise Invalid("round_count_mismatch", declared=declared, present=present,
                      missing_rounds=max(0, declared - present))
    # Legacy v1 snapshots did not record the plan or the monotonic elapsed time.
    if {"iterations_requested", "campaign_elapsed_seconds", "complete"} & doc.keys():
        requested = trends.number(doc.get("iterations_requested"), integer=True)
        elapsed = trends.number(doc.get("campaign_elapsed_seconds"))
        if (not requested or elapsed is None or
                doc.get("complete") is not (declared >= requested and elapsed >= hours * 3600)):
            raise Invalid("invalid_campaign_progress")
    for index, row in enumerate(rows, 1):
        if (not isinstance(row.get("resources", {}), dict) or
                any(not isinstance(p, dict) or not isinstance(p.get("name"), str)
                    for p in row["scenarios"])):
            raise Invalid("invalid_round", round=index)
        for entry in (row, *row["scenarios"]):
            if "seed" in entry and (type(entry["seed"]) is not int or entry["seed"] != seed):
                raise Invalid("seed_mismatch", round=index)
    return doc


def summary_matches(doc: dict) -> bool:
    counts = Counter()
    skipped = set()
    passed = True
    for row in doc["reports"]:
        for phase in row["scenarios"]:
            name, status = phase["name"], phase.get("status")
            counts[name] += 1
            if status == "skipped":
                skipped.add(name)
            if status != "passed":
                passed = False
    reported = doc.get("scenario_counts")
    eligible = passed and doc.get("complete", True)
    return (doc.get("passed") is passed and doc.get("acceptance_eligible") is eligible
            and doc.get("skipped_scenarios") == sorted(skipped)
            and isinstance(reported, dict) and set(reported) == set(COUNTED)
            and all(type(reported[k]) is int and reported[k] == counts[k] for k in COUNTED))


def inspect_rounds(rows: list[dict]) -> dict:
    coverage = {name: dict.fromkeys((*STATUSES, "missing", "duplicate", "invalid"), 0)
                for name in PHASES}
    unknown = 0
    elapsed = []
    groups = defaultdict(trends.Group)
    for index, row in enumerate(rows, 1):
        seconds = trends.number(row.get("elapsed_seconds"))
        if seconds is not None:
            elapsed.append(seconds)
        by_name = defaultdict(list)
        for phase in row["scenarios"]:
            if phase["name"] in coverage:
                by_name[phase["name"]].append(phase)
            else:
                unknown += 1
        sources = {"resources": row.get("resources", {})}
        for name, counts in coverage.items():
            entries = by_name[name]
            if not entries:
                counts["missing"] += 1
            if len(entries) > 1:
                counts["duplicate"] += 1
            for phase in entries:
                status = phase.get("status")
                if status not in STATUSES or (status == "passed" and phase.get("errors", 0) != 0):
                    counts["invalid"] += 1
                    continue
                counts[status] += 1
                if len(entries) == 1 and status != "skipped":
                    sources[name] = phase
        groups[trends.workload(sources)].add(index, sources)
    complete = bool(rows) and not unknown and all(
        counts["passed"] == len(rows) and sum(counts.values()) == len(rows)
        for counts in coverage.values())
    return {"rounds": len(rows), "scenarios": coverage, "unknown_scenarios": unknown,
            "scenarios_ok": complete, "timed_rounds": len(elapsed),
            "round_elapsed_seconds_sum": math.fsum(elapsed) if elapsed else None,
            "wall_seconds": None, "resource_groups": trends.summarize(groups)}


def digest(obj) -> bytes:
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(canonical.encode()).digest()


class Campaign:
    """Keep one row per position and cut at the earliest contested position."""
    def __init__(self):
        self.inputs = []
        self.seen = set()
        self.lengths = set()
        self.rows = []
        self.hashes = []
        self.fork_at = None
        self.bad_summaries = []
        self.plans = set()
        self.completed_at = set()

    def add(self, ordinal: int, doc: dict) -> None:
        rows = doc["reports"]
        hashes = [digest(row) for row in rows]
        header = digest({k: v for k, v in doc.items() if k != "reports"})
        snapshot = sha256(header + b"".join(hashes)).digest()
        self.inputs.append(ordinal)
        if not summary_matches(doc):
            self.bad_summaries.append(ordinal)
        if "iterations_requested" in doc:
            self.plans.add(doc["iterations_requested"])
            if doc["complete"]:
                self.completed_at.add(len(rows))
        if snapshot in self.seen:
            return
        self.seen.add(snapshot)
        self.lengths.add(len(rows))
        for index, (old, new) in enumerate(zip(self.hashes, hashes), 1):
            if old != new:
                if self.fork_at is None or index < self.fork_at:
                    self.fork_at = index
                break
        if len(rows) > len(self.rows):
            self.rows, self.hashes = rows, hashes

    def summary(self, hours: float, expected: int | None) -> dict:
        end = self.fork_at - 1 if self.fork_at else len(self.rows)
        data = inspect_rounds(self.rows[:end])
        required = max(expected or 0, max(self.plans, default=0))
        missing = max(0, required - len(self.rows))
        # A valid prefix may accompany a final snapshot, in either input order.
        complete = not self.plans or (len(self.plans) == 1 and end in self.completed_at)
        previous = 0
        gaps = []
        for n in sorted(self.lengths):
            if n > previous + 1:
                gaps.append([previous + 1, n - 1])
            previous = n
        ok = (complete and not self.fork_at and not self.bad_summaries and not missing
              and data["scenarios_ok"] and data["timed_rounds"] == end)
        return {"ok": ok, "inputs": self.inputs, "duration_hours_requested": hours,
                "campaign_complete": complete if self.plans else None,
                "duplicate_checkpoints": len(self.inputs) - len(self.seen),
                "missing_checkpoint_ranges": gaps, "summary_mismatch_inputs": self.bad_summaries,
                "fork_at_round": self.fork_at, "disputed_rounds": len(self.rows) - end,
                "missing_rounds": missing, **data}


def audit(paths: list[Path], expect_rounds: int | None = None) -> dict:
    runs = defaultdict(Campaign)
    issues = []
    for index, path in enumerate(paths, 1):
        try:
            doc = read_checkpoint(path)
            key = (doc["seed"], doc["duration_hours_requested"], doc.get("run_id"))
            runs[key].add(index, doc)
        except Invalid as error:
            issues.append({"input": index, **error.issue})
        except OSError:
            issues.append({"input": index, "code": "unreadable"})
        except (ValueError, RecursionError):
            issues.append({"input": index, "code": "invalid_json"})
    summaries = [run.summary(key[1], expect_rounds) for key, run in runs.items() if run.inputs]
    return {"ok": not issues and bool(summaries) and all(r["ok"] for r in summaries),
            "expect_rounds": expect_rounds, "input_issues": issues, "runs": summaries}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect-rounds", type=int, help="minimum rounds per campaign")
    parser.add_argument("files", type=Path, nargs="+")
    args = parser.parse_args()
    if args.expect_rounds is not None and args.expect_rounds < 1:
        parser.error("--expect-rounds must be positive")
    result = audit(args.files, args.expect_rounds)
    print(json.dumps(result, allow_nan=False, sort_keys=True))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
