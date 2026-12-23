"""Read the committed ledger independently of the runner and check the v1 export."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos_resume.checkpoint import encode
from soak_audit import audit

SEED = 7107
BURST = audit.PHASES[0]


def require(condition, code):
    if not condition:
        raise RuntimeError(code)


@dataclass(frozen=True)
class Ledger:
    config: str
    run_id: str
    count: int
    digest: str
    records: tuple[tuple[int, str], ...]

    @classmethod
    def read(cls, directory):
        path = directory / "state.sqlite3"
        require(directory.stat().st_mode & 0o777 == 0o700 and path.stat().st_mode & 0o777 == 0o600,
                "checkpoint_permissions")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            db.execute("BEGIN")
            require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "sqlite_integrity")
            meta, = db.execute("SELECT config,run_id,rounds,digest FROM campaign")
            rows = tuple(db.execute("SELECT number,report FROM rounds ORDER BY number"))
        return cls(*meta, rows)

    def check_commits(self, build, failed, events, marker):
        plan = json.loads(self.config)
        require(plan["binary_sha256"] == build and plan["seed"] == SEED and plan["burst_size"] == 2
                and plan["duration_hours"] == 0 and plan["iterations"] == self.count == 2
                and [n for n, _ in self.records] == [1, 2], "wrong_campaign")
        digest = hashlib.sha256(encode([self.run_id, plan]).encode())
        expected, elapsed, commands = [], 0, 0
        for number, raw in self.records:
            digest.update(raw.encode())
            row = json.loads(raw)
            bad = failed and number == 1
            check_round(row, number, bad)
            elapsed += round(row["elapsed_seconds"] * 1000)
            commands += row["resources"]["cli_commands"]
            expected.extend([{"event": "started", "number": number},
                             {"event": "committed", "number": number, "elapsed_ms": elapsed,
                              "failed": [BURST] if bad else []}])
        require(digest.hexdigest() == self.digest, "wrong_checkpoint_digest")
        require(events == expected, "unexpected_round_events")
        require(marker["cli"] == commands and marker["daemon_starts"] == 2 * self.count
                and marker["rejected"] is failed, "unexpected_launches_or_fault")

    def check_report(self, path, failed):
        require(path.stat().st_mode & 0o777 == 0o600, "report_permissions")
        doc = audit.read_checkpoint(path)
        rows = doc.pop("reports")
        for number, raw in self.records:
            require(encode(rows[number - 1]) == raw, f"export_differs_at_round_{number}")
        expected = {"schema_version": 1, "run_id": self.run_id, "seed": SEED,
                    "duration_hours_requested": 0.0, "iterations": self.count,
                    "scenario_counts": dict.fromkeys(audit.COUNTED, self.count),
                    "passed": not failed, "acceptance_eligible": not failed, "skipped_scenarios": []}
        require(encode(doc) == encode(expected), "export_summary_mismatch")
        result = audit.audit([path], expect_rounds=self.count)
        require(not result["input_issues"] and len(result["runs"]) == 1, "unreadable_export")
        run = result["runs"][0]
        require(result["ok"] is (not failed) and run["scenarios_ok"] is (not failed)
                and not run["summary_mismatch_inputs"] and run["unknown_scenarios"] == 0
                and run["timed_rounds"] == run["rounds"] == self.count, "audit_verdict")
        for name, counts in run["scenarios"].items():
            failures = int(failed and name == BURST)
            require(counts["failed"] == failures and counts["passed"] == self.count - failures
                    and sum(counts.values()) == self.count, "audit_lost_scenario")
        return {"audit_ok": result["ok"], "failed_bursts": run["scenarios"][BURST]["failed"]}


def check_round(row, number, bad):
    require(row["round"] == number and row["seed"] == SEED and row["elapsed_seconds"] > 0,
            "wrong_round")
    phases = row["scenarios"]
    require(tuple(p["name"] for p in phases) == audit.PHASES, "wrong_phases")
    for phase in phases:
        fault = bad and phase["name"] == BURST
        require(phase["seed"] == SEED and phase["status"] == ("failed" if fault else "passed")
                and phase["errors"] == int(fault), f'round_{number}_{phase["name"]}_verdict')
    burst, recovery, restart, slow = phases[:4]
    require(burst["requested"] == 2 and burst["created"] == burst["cancelled"] == 2 - int(bad)
            and not burst.get("child_process_leak"), "unexpected_burst_result")
    require(recovery["offline_append_verified"] and slow["timeline_growth_bytes"] > 0, "no_stream")
    restart = restart["restart"]
    host, port = restart["listen"].rsplit(":", 1)
    require(host == "127.0.0.1" and 0 < int(port) <= 65535 and int(port) != 6767, "bad_listener")
    require(restart["old_pid"] != restart["new_pid"] and all(
        not Path(f'/proc/{restart[key]}').exists() for key in ("old_pid", "new_pid")), "daemon_left")
    r = row["resources"]
    require(r["offline_peers"] > 0 and r["offline_prompts"] > 0 and r["cli_commands"] > 0
            and r["active_cli_children_after"] == r["descendants_after"] == 0
            and r["reaped_children"] >= 2, "offline_or_cleanup_evidence_missing")
