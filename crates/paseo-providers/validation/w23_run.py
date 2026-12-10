#!/usr/bin/python3
"""Core PRD §5.2: 3 serial synthetic comparisons; no real agy or API access."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
TARGET = Path('/home/ubuntu/ws/project/rust-paseo/target/wt-rp-2c-provider-antigravity')
EXPECTED = {'text': 'Hello 🌏\u2028\n done', 'thinking': '', 'tools': 1,
            'tool_results': 1, 'permissions': 0, 'outcome': 'completed'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rust-bin', type=Path, default=TARGET / 'release/examples/w23_probe')
    parser.add_argument('--turns', type=int, default=200)
    parser.add_argument('--output', type=Path, default=HERE / 'w23_results.json')
    args = parser.parse_args()
    binary = args.rust_bin.resolve(strict=True)
    node = shutil.which('node')
    assert node and args.turns > 0
    records = []
    threshold_failures = []
    for round_number in range(1, 4):
        for shape in ['stream', 'done_only']:
            summaries = {}
            # Alternate ordering to reduce a systematic first-process advantage.
            implementations = ['rust', 'node'] if round_number % 2 else ['node', 'rust']
            for implementation in implementations:
                with tempfile.TemporaryDirectory(prefix='w23-offline-') as home:
                    peer = Path(home) / 'fake_agy'
                    shutil.copyfile(CRATE / 'tests/fixtures/fake_agy.py', peer)
                    peer.chmod(0o700)
                    command = [str(binary)] if implementation == 'rust' else [node, str(HERE / 'w23_oracle.mjs')]
                    command += [str(peer), home, str(args.turns), shape]
                    env = {key: home for key in ['HOME', 'TMPDIR', 'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'XDG_CACHE_HOME']}
                    env.update(PATH='/usr/bin:/bin', PYTHONDONTWRITEBYTECODE='1')
                    started = time.perf_counter()
                    result = subprocess.run(command, cwd=home, env=env, text=True, capture_output=True, timeout=40)
                    wall_ms = (time.perf_counter() - started) * 1000
                    if result.returncode:
                        raise RuntimeError(f'{implementation}/{shape} failed ({result.returncode}): {result.stderr[-3000:]}')
                    record = json.loads(result.stdout)
                    summaries[implementation] = record.pop('summaries')
                    assert summaries[implementation] == [EXPECTED] * args.turns, (implementation, shape)
                    assert len(record['latencies_ms']) == args.turns
                    sorted_latencies = sorted(record['latencies_ms'])
                    assert record['p99_turn_ms'] == sorted_latencies[(args.turns * 99 + 99) // 100 - 1]
                    record.update(round=round_number, wall_ms=wall_ms, implementation=implementation,
                                  host_load_1m=os.getloadavg()[0])
                    if implementation == 'rust':
                        assert record['pending_count'] == 0
                        if record['p99_turn_ms'] >= 50 or record['hwm_kib'] >= 35 * 1024:
                            threshold_failures.append({'round': round_number, 'shape': shape,
                                                       'p99_turn_ms': record['p99_turn_ms'], 'hwm_kib': record['hwm_kib']})
                    records.append(record)
                    print(f"round={round_number} {implementation:4} {shape:6} wall={wall_ms:.2f}ms "
                          f"p99={record['p99_turn_ms']:.3f}ms parent_HWM={record['hwm_kib']/1024:.2f}MiB", flush=True)
            assert summaries['rust'] == summaries['node']
    grouped = {name: [r for r in records if r['implementation'] == name] for name in ['rust', 'node']}
    medians = {name: {field: statistics.median(r[field] for r in rows)
                      for field in ['wall_ms', 'elapsed_ms', 'p99_turn_ms', 'hwm_kib']}
               for name, rows in grouped.items()}
    report = {
        'schema': 1, 'prd': 'docs/prd/rust-paseo-core.md#52-w23', 'rounds': 3,
        'turns_per_process': args.turns, 'oracle_equal': True, 'normalized_sample': EXPECTED,
        'thresholds_passed': not threshold_failures, 'threshold_failures': threshold_failures,
        'environment': {'platform': platform.platform(), 'cpu_count': os.cpu_count(),
                        'node': subprocess.check_output([node, '--version'], text=True).strip()},
        'sha256': {str(p.relative_to(CRATE)): hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in [CRATE / 'tests/fixtures/fake_agy.py', HERE / 'w23_oracle.mjs',
                             CRATE / 'examples/w23_probe.rs', CRATE / 'src/antigravity.rs',
                             CRATE / 'src/antigravity_catalog.rs', CRATE / 'src/runtime.rs']},
        'medians': medians,
        'median_wall_speedup': medians['node']['wall_ms'] / medians['rust']['wall_ms'],
        'median_parent_hwm_reduction_pct': (1 - medians['rust']['hwm_kib'] / medians['node']['hwm_kib']) * 100,
        'records': records,
        'scope': 'Independent hand-written Node NDJSON driver vs release Rust ProviderRegistry/AntigravityCodec, using identical local fake_agy. '
                 'The Node driver projects result.response and terminal tool steps independently of the Rust delta algorithm. '
                 'This is a documented-protocol semantic Oracle, NOT an installed Node Antigravity provider or native agy wire capture. '
                 'Wall includes parent startup, mock startup, turns and cleanup. Latencies include mock I/O, not model inference. '
                 'Native print mode has no interactive permission callbacks. '
                 'HWM comes from each parent /proc/self/status and excludes the identical Python child. '
                 'All 12 processes run serially (3 rounds x 2 shapes x 2 drivers), on a shared host without exclusive CPU reservation. '
                 'P99 uses nearest rank. No production HOME, listeners, real agy executable or network APIs are used.'
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(f"Matched {len(records) * args.turns} completed synthetic turns; evidence: {args.output}")
    if threshold_failures:
        raise SystemExit('Rust measurement thresholds failed; raw evidence has been preserved.')


if __name__ == '__main__':
    main()
