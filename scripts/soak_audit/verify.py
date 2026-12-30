#!/usr/bin/env python3
"""Real harness writer -> temporary JSON files -> offline CLI. No daemon or model."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from chaos import harness

CANARY = "PRIVATE_FIXTURE_NOT_FOR_OUTPUT"
SEED = 947310285


def row(index=1, *, seed=SEED, burst=8, consumers=4):
    phases = [
        dict(name="agent_create_cancel_burst", requested=burst, created=burst, cancelled=burst),
        dict(name="corrupt_timeline_recovery", partial_tail_repaired=True),
        dict(name="sigkill_restart", daemon_fd_after_recovery=21, restart={"note": CANARY}),
        dict(name="slow_consumer_storm", requested_consumers=consumers, connected_consumers=consumers,
             timeline_growth_bytes=10000 * index, daemon_fd_before=21, daemon_fd_peak=24, daemon_fd_after=15),
        dict(name="daemon_cleanup"),
        dict(name="resource_leak_check", harness_fd_delta=0),
    ]
    for phase in phases:
        phase.update(seed=seed, status="passed", iterations=1, errors=0, elapsed_seconds=0.01)
    return dict(seed=seed, elapsed_seconds=0.25, scenarios=phases,
                resources=dict(harness_fd_before=4, harness_fd_after=4, harness_fd_delta=0,
                               cli_commands=10, peak_cli_children=burst))


def report(rows, hours=168):
    # Preserve the historical v1 corpus, where no plan or elapsed time was recorded.
    doc = harness._campaign_report(SimpleNamespace(seed=rows[0]["seed"]), len(rows), 0, rows)
    doc["duration_hours_requested"] = hours
    for field in ("iterations_requested", "campaign_elapsed_seconds", "complete"):
        del doc[field]
    return doc


class Files:
    def __init__(self, root):
        self.root = root
        self.writes = self.calls = 0

    def write(self, document, path=None):
        self.writes += 1
        path = path or self.root / f"{self.writes}.json"
        harness.write_report(path, document)
        assert path.stat().st_mode & 0o777 == 0o600
        assert json.loads(path.read_bytes()) == document
        return path

    def run(self, *paths, ok=True, expected=None):
        self.calls += 1
        cmd = [sys.executable, "-B", str(HERE / "audit.py")]
        if expected is not None:
            cmd.extend(["--expect-rounds", str(expected)])
        proc = subprocess.run([*cmd, *paths], cwd=self.root, capture_output=True, text=True, timeout=60)
        assert not proc.stderr and proc.returncode == (0 if ok else 1)
        assert all(marker not in proc.stdout for marker in (CANARY, str(SEED), str(self.root)))
        output = json.loads(proc.stdout)
        assert output["ok"] is ok
        return output


def checkpoints(files):
    # Equal rounds at different positions must survive; saved copies must not.
    rows = [row() for _ in range(5)]
    one = files.write(report(rows[:1]))
    three = files.write(report(rows[:3]))
    latest = files.write(report(rows[:3]))
    files.write(report(rows), latest)  # same replacement as the live writer
    duplicate = files.write(report(rows))
    run, = files.run(latest, three, duplicate, one, expected=5)["runs"]
    assert run["rounds"] == 5 and run["duplicate_checkpoints"] == 1
    assert run["missing_checkpoint_ranges"] == [[2, 2], [4, 4]] and run["missing_rounds"] == 0
    assert run["duration_hours_requested"] == 168 and run["round_elapsed_seconds_sum"] == 1.25
    assert run["wall_seconds"] is None and run["timed_rounds"] == 5
    group, = run["resource_groups"]
    assert group["rss_status"] == "unknown" and not group["rss"]
    assert group["fd"]["resources.harness_fd_delta"]["samples"] == 5
    assert group["fd"]["slow_consumer_storm.daemon_fd_peak"]["max"] == 24
    assert files.run(one, latest, expected=7, ok=False)["runs"][0]["missing_rounds"] == 2

    branch = deepcopy(rows[:3])
    branch[1]["resources"]["harness_fd_after"] = 100
    fork = files.write(report(branch))
    for order in [(latest, fork, three), (fork, three, latest)]:
        run, = files.run(*order, ok=False)["runs"]
        assert run["fork_at_round"] == 2 and run["disputed_rounds"] == 4
        assert run["rounds"] == 1 and run["round_elapsed_seconds_sum"] == 0.25
        assert run["resource_groups"][0]["fd"]["resources.harness_fd_after"]["max"] == 4
    other = files.write(report([row(seed=SEED + 1)]))
    shorter = files.write(report(rows[:2], hours=0))
    labelled = files.write(dict(report(rows[:3]), run_id=CANARY))
    runs = files.run(other, latest, shorter, labelled, one)["runs"]
    assert [r["rounds"] for r in runs] == [1, 5, 2, 3]
    return {"fork_at_round": run["fork_at_round"], "shared_rounds": run["rounds"], "runs": len(runs)}


def coverage(files):
    sample = row()
    sample["scenarios"][3]["status"] = "skipped"
    skip = files.write(report([sample]))
    run, = files.run(skip, ok=False)["runs"]
    assert run["scenarios"]["slow_consumer_storm"]["skipped"] == 1
    assert not run["summary_mismatch_inputs"]
    fd = run["resource_groups"][0]["fd"]["slow_consumer_storm.daemon_fd_peak"]
    assert fd["samples"] == 0 and fd["trend"] == "unknown"

    broken = row()
    phases = broken["scenarios"]
    phases[0]["status"] = "failed"
    phases[1]["status"] = CANARY
    phases.append(dict(phases[2]))
    phases.append(dict(name=CANARY, status="passed"))
    del phases[4]
    del broken["elapsed_seconds"]
    forged = dict(report([sample, broken]), passed=True, acceptance_eligible=True, skipped_scenarios=[])
    run, = files.run(skip, files.write(forged), ok=False)["runs"]
    assert run["summary_mismatch_inputs"] == [2] and run["unknown_scenarios"] == 1
    assert run["timed_rounds"] == 1 and run["round_elapsed_seconds_sum"] == 0.25
    counts = run["scenarios"]
    assert counts["agent_create_cancel_burst"]["failed"] == 1
    assert counts["corrupt_timeline_recovery"]["invalid"] == 1
    assert counts["sigkill_restart"]["duplicate"] == counts["daemon_cleanup"]["missing"] == 1
    # A missing phase can leave the writer's own all(...) true.
    missing = row()
    missing["scenarios"].pop()
    run, = files.run(files.write(report([missing])), ok=False)["runs"]
    assert not run["scenarios_ok"] and not run["summary_mismatch_inputs"]
    return {"skipped": counts["slow_consumer_storm"]["skipped"],
            "failed": counts["agent_create_cancel_burst"]["failed"]}


def partial(files):
    good = files.write(report([row()]))
    cut = files.root / "partial.json"
    cut.write_bytes(good.read_bytes()[:100])
    failure = files.write(dict(schema_version=1, seed=SEED, passed=False, error=CANARY, message=CANARY))
    short = files.write(dict(report([row()]), iterations=3))
    hole = files.write(dict(report([row(), row()]), reports=[None, row()]))
    wrong_seed = files.write(dict(report([row()]), seed=SEED + 1))
    unsupported = files.write(dict(report([row()]), schema_version=2))
    output = files.run(good, cut, failure, short, hole, wrong_seed, unsupported, files.root / CANARY, ok=False)
    issues = output["input_issues"]
    assert [i["code"] for i in issues] == ["invalid_json", "campaign_error", "round_count_mismatch",
                                            "round_count_mismatch", "seed_mismatch", "unsupported_schema", "unreadable"]
    assert [i["missing_rounds"] for i in issues[2:4]] == [2, 1]
    assert len(output["runs"]) == 1 and output["runs"][0]["rounds"] == 1
    assert not files.run(cut, ok=False)["runs"]
    return {"rejected_files": len(issues), "retained_rounds": output["runs"][0]["rounds"]}


def resources(files):
    rows = []
    for index in range(1, 8):
        record = row(index, burst=8 if index % 2 else 16)
        stats = record["resources"]
        if index % 2:
            stats.update(daemon_rss_mib=100 - index, harness_rss_bytes=2000,
                         harness_fd_before=4 + index, harness_fd_after=4 + index)
            record["scenarios"][2]["daemon_fd_after_recovery"] = 50 - index
            record["scenarios"][3]["daemon_rss_mib"] = 10 + index
        else:
            stats.update(daemon_rss_kib=1024 * index)
        rows.append(record)
    rows[2]["resources"]["daemon_rss_mib"] = None
    rows[2]["resources"]["harness_fd_after"] = True
    rows[4]["resources"]["harness_fd_after"] = -1
    del rows[0]["resources"]["harness_fd_delta"]
    rows[1]["resources"]["daemon_rss_kib"] = False
    rows[3]["resources"]["daemon_rss_kib"] = "4096"
    rows.append(row(consumers=2))
    run, = files.run(files.write(report(rows)))["runs"]
    a, b, c = run["resource_groups"]
    assert [g["rounds"] for g in (a, b, c)] == [4, 3, 1]
    assert b["load"]["requested"] == 16 and c["load"]["connected_consumers"] == 2
    fd = a["fd"]
    assert fd["resources.harness_fd_before"]["slope_per_round"] == 1
    assert fd["resources.harness_fd_after"]["trend"] == "unknown"
    assert fd["resources.harness_fd_delta"]["samples"] == 4
    assert fd["sigkill_restart.daemon_fd_after_recovery"]["slope_per_round"] == -1
    rss = a["rss"]["resources.daemon_rss_mib"]
    assert rss["samples"] == 3 and rss["missing"] == 1 and rss["delta"] == -6
    assert rss["slope_per_round"] == -1 and rss["trend"] == "falling"
    assert a["rss"]["slow_consumer_storm.daemon_rss_mib"]["trend"] == "rising"
    assert a["rss"]["resources.harness_rss_bytes"]["trend"] == "flat"
    sparse = b["rss"]["resources.daemon_rss_kib"]
    assert sparse["samples"] == 1 and sparse["slope_per_round"] is None
    assert b["rss_status"] == c["rss_status"] == "unknown"
    return {"load_groups": len(run["resource_groups"]), "sparse_rss": sparse["trend"]}


def thousand(files):
    rows = [row(i) for i in range(1, 1001)]
    snapshots = [files.write(report(rows[:n])) for n in (500, 1, 1000, 100, 1000)]
    run, = files.run(*snapshots, expected=1000)["runs"]
    assert run["rounds"] == 1000 and run["duplicate_checkpoints"] == 1
    assert run["round_elapsed_seconds_sum"] == 250 and run["wall_seconds"] is None
    assert all(c["passed"] == 1000 for c in run["scenarios"].values())
    group, = run["resource_groups"]
    assert len(group["fd"]) == 7 and all(s["samples"] == 1000 and s["trend"] == "flat"
                                         for s in group["fd"].values())
    return {"rounds": run["rounds"], "duplicates": run["duplicate_checkpoints"],
            "fd_series": len(group["fd"]), "rss": group["rss_status"],
            "requested_hours": run["duration_hours_requested"], "wall_seconds": run["wall_seconds"]}


def main():
    if not __debug__:
        raise SystemExit("verification requires assertions")
    with TemporaryDirectory(dir=HERE, prefix=CANARY) as temp:
        files = Files(Path(temp))
        checks = {}
        for case in (checkpoints, coverage, partial, resources, thousand):
            try:
                checks[case.__name__] = case(files)
            except Exception:
                raise SystemExit(f"soak audit regression failed: {case.__name__}") from None
    print(json.dumps(dict(ok=True, mode="offline_fixture", writer_calls=files.writes,
                          cli_calls=files.calls, checks=checks)))


if __name__ == "__main__":
    main()
