#!/usr/bin/env python3
"""Audit one complete private cadence checkpoint. Only the final summary is a verdict."""
from __future__ import annotations

import argparse
from contextlib import closing
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos import harness
from chaos_resume.checkpoint import Campaign, CheckpointError, encode, locked_directory
from chaos_cadence.metrics import Invalid, Timing, measure, natural, require


def evidence(number, report):
    """Check the run_round envelope, not just v1's scenario verdict."""
    row = Timing(**report['cadence'])
    require(natural(report['round']) and report['round'] == row.number == number, 'wrong_round')
    elapsed = report['elapsed_seconds']
    # run_once rounds to milliseconds. The outer interval also includes final reaping.
    require(type(elapsed) in (int, float) and 0 < elapsed
            and elapsed * 1e9 <= row.end_ns - row.start_ns + 500_001,
            'duration_mismatch')
    phases = report['scenarios']
    for phase in phases:
        seconds = phase['elapsed_seconds']
        require(natural(phase['errors']) and type(seconds) in (int, float)
                and math.isfinite(seconds) and 0 <= seconds <= elapsed,
                'invalid_phase')
    burst, recovery, restart, slow, _, leak = phases
    info = restart['restart']
    host, port = info['listen'].rsplit(':', 1)
    require(host == '127.0.0.1' and 0 < int(port) <= 65535 and int(port) != harness.PRODUCTION_PORT
            and all(natural(info[k]) and info[k] > 1 for k in ('old_pid', 'new_pid'))
            and info['old_pid'] != info['new_pid'], 'bad_restart_evidence')
    resources = report['resources']
    require(all(natural(resources[k]) and resources[k] > 0
                for k in ('offline_peers', 'offline_prompts', 'cli_commands', 'reaped_children'))
            and resources['reaped_children'] >= 2
            and all(natural(resources[k]) and resources[k] == 0
                    for k in ('descendants_after', 'active_cli_children_after')),
            'no_isolation_evidence')
    if all(p['status'] == 'passed' and not p['errors'] for p in phases):
        require(burst['created'] == burst['cancelled'] == burst['requested']
                and not burst.get('child_process_leak') and recovery['offline_append_verified'] is True
                and recovery['partial_tail_repaired'] is True and slow['timeline_growth_bytes'] > 0
                and slow['requested_consumers'] == slow['connected_consumers'] > 0
                and leak['harness_fd_delta'] <= 1 and leak['active_cli_children_after'] == 0,
                'no_workload_evidence')
    return row


def inspect(db, on_batch=None):
    # One snapshot for both the resume reader's digest scan and our timing scan.
    db.execute('BEGIN')
    db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 1024 * 1024)
    (raw,), = db.execute('SELECT config FROM campaign')
    plan = json.loads(raw)
    require(all(natural(plan[k]) and plan[k] == 1 for k in ('version', 'cadence_version'))
            and type(plan['duration_hours']) is float and plan['duration_hours'] == 0.0
            and natural(plan['seed']) and natural(plan['burst_size']) and 1 <= plan['burst_size'] <= 64
            and all(re.fullmatch('[0-9a-f]{64}', plan[k]) for k in
                    ('binary_sha256', 'peer_sha256', 'harness_sha256')), 'bad_config')
    campaign = Campaign(db, plan, True)
    require(campaign.complete and campaign.count == plan['iterations'], 'incomplete_campaign')
    require(re.fullmatch('[0-9a-f]{32}', campaign.run_id), 'invalid_run_id')

    def records():
        for number, raw_report in campaign.records():
            report = json.loads(raw_report)
            require(encode(report) == raw_report, 'noncanonical_report')
            yield evidence(number, report)

    metrics = measure(records(), plan['iterations'], plan['period_ns'], plan['timeout_ns'], on_batch)
    return dict(scope='observed_batches', run_id=campaign.run_id, binary_sha256=plan['binary_sha256'],
                scenarios_ok=campaign.passed, ok=campaign.passed and metrics['cadence_ok'], **metrics)


def audit(directory: Path, on_batch=None):
    try:
        with locked_directory(directory, True) as root:
            path = root / 'state.sqlite3'
            info = path.stat()
            require(path.is_file() and info.st_uid == os.getuid() and info.st_nlink == 1
                    and not info.st_mode & 0o077, 'unsafe_database')
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
                return inspect(db, on_batch)
    except Invalid:
        raise
    except (OSError, CheckpointError, sqlite3.Error, ValueError, TypeError, OverflowError, KeyError,
            IndexError, AttributeError, RecursionError) as exc:
        raise Invalid('invalid_checkpoint') from exc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('checkpoint', type=Path)
    args = parser.parse_args()
    try:
        result = audit(args.checkpoint, lambda part: print(encode({'event': 'batch', **part})))
    except Invalid as exc:
        print(encode({'event': 'error', 'ok': False, 'code': str(exc)}))
        return 2
    print(encode({'event': 'summary', **result}))
    return 0 if result['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
