#!/usr/bin/python3
"""Validate W2.3 measurement evidence without spawning any provider."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, default=HERE / 'w23_results.json')
    parser.add_argument('--allow-threshold-failure', action='store_true',
                        help='validate retained failed runs without treating the threshold miss as a verifier error')
    args = parser.parse_args()
    evidence = json.loads(args.input.read_text())
    assert evidence['schema'] == 1 and evidence['oracle_equal'] is True
    assert evidence['rounds'] == 3
    threshold_failures = []
    turns = evidence['turns_per_process']
    assert isinstance(turns, int) and turns > 0
    records = evidence['records']
    assert len(records) == 12
    assert len({(r['round'], r['shape'], r['implementation']) for r in records}) == 12
    for round_number in range(1, 4):
        for shape in ['stream', 'done_only']:
            for driver in ['rust', 'node']:
                r, = [r for r in records if (r['round'], r['shape'], r['implementation']) == (round_number, shape, driver)]
                assert r['turns'] == turns
                assert len(r['latencies_ms']) == turns
                assert all(math.isfinite(value) and value >= 0 for value in r['latencies_ms'])
                assert r['p99_turn_ms'] == sorted(r['latencies_ms'])[math.ceil(turns * .99) - 1]
                assert 0 < r['elapsed_ms'] < r['wall_ms']
                if driver == 'rust':
                    assert r['pending_count'] == 0
                    if r['p99_turn_ms'] >= 50 or r['hwm_kib'] >= 35 * 1024:
                        threshold_failures.append({'round': round_number, 'shape': shape,
                                                   'p99_turn_ms': r['p99_turn_ms'], 'hwm_kib': r['hwm_kib']})
    assert evidence['thresholds_passed'] == (not threshold_failures)
    assert evidence['threshold_failures'] == threshold_failures
    for name, digest in evidence['sha256'].items():
        assert hashlib.sha256((CRATE / name).read_bytes()).hexdigest() == digest, name
    for driver in ['rust', 'node']:
        rows = [r for r in records if r['implementation'] == driver]
        for field, recorded in evidence['medians'][driver].items():
            assert statistics.median(r[field] for r in rows) == recorded
    med = evidence['medians']
    assert evidence['median_wall_speedup'] == med['node']['wall_ms'] / med['rust']['wall_ms']
    assert evidence['median_parent_hwm_reduction_pct'] == (1 - med['rust']['hwm_kib'] / med['node']['hwm_kib']) * 100
    print(json.dumps({'oracle_equal': True, 'thresholds_passed': not threshold_failures,
                      'serial_processes': len(records), 'validated_turns': len(records) * turns,
                      'rust_median_wall_ms': med['rust']['wall_ms'], 'rust_median_hwm_mib': med['rust']['hwm_kib'] / 1024,
                      'median_wall_speedup': evidence['median_wall_speedup'],
                      'parent_hwm_reduction_pct': evidence['median_parent_hwm_reduction_pct']}, indent=2))
    if threshold_failures and not args.allow_threshold_failure:
        raise SystemExit('Raw evidence verified, but measurement thresholds were not met.')


if __name__ == '__main__':
    main()
