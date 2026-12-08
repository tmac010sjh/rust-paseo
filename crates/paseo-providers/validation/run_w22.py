#!/usr/bin/python3
"""Three serial offline comparisons, using one isolated peer per process.

Build the release example first. This script only reads the installed Node baseline.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
DEFAULT_MODULES = Path('/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules')
EXPECTED = {'text': 'Hello 🌏\u2028\n done', 'thinking': 'reason', 'tools': 1, 'permissions': 1, 'outcome': 'completed'}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--rust-bin', type=Path, required=True)
    parser.add_argument('--node-modules', type=Path, default=DEFAULT_MODULES)
    parser.add_argument('--turns', type=int, default=100)
    parser.add_argument('--output', type=Path, default=HERE / 'w22-results.json')
    args = parser.parse_args()
    binary = args.rust_bin.resolve(strict=True)
    node = shutil.which('node')
    assert node and args.turns > 0
    versions = {package: json.loads((args.node_modules / package / 'package.json').read_text())['version']
                for package in ['@getpaseo/server', '@anthropic-ai/claude-agent-sdk']}
    records = []
    for round_number in range(1, 4):
        for provider in ['claude', 'codex']:
            pair = {}
            for implementation in ['rust', 'node']:
                with tempfile.TemporaryDirectory(prefix='w22-offline-') as home:
                    peer = Path(home) / 'mock-provider'
                    shutil.copyfile(CRATE / 'tests/support/mock_peer.py', peer)
                    peer.chmod(0o700)
                    env = {'HOME': home, 'CODEX_HOME': home, 'TMPDIR': home, 'PATH': '/usr/bin:/bin',
                           'MOCK_PROVIDER': provider, 'MOCK_SCENARIO': 'mixed_context' if provider == 'codex' else 'normal',
                           'PYTHONDONTWRITEBYTECODE': '1', 'PASEO_NODE_MODULES': str(args.node_modules.resolve())}
                    command = [str(binary)] if implementation == 'rust' else [node, str(HERE / 'node_oracle.mjs')]
                    command += [provider, str(peer), home, str(args.turns)]
                    start = time.perf_counter()
                    result = subprocess.run(command, env=env, cwd=home, text=True, capture_output=True, timeout=45)
                    if result.returncode:
                        raise RuntimeError(f'{implementation}/{provider} failed: {result.stderr[-6000:]}')
                    measured = json.loads(result.stdout)
                    measured['wall_ms'] = (time.perf_counter() - start) * 1000
                    assert measured['summaries'] == [EXPECTED] * args.turns, (implementation, provider, measured['summaries'][:2])
                    pair[implementation] = measured.pop('summaries')
                    measured.update(round=round_number, implementation=implementation)
                    records.append(measured)
                    checkpoint = args.output.with_suffix('.partial.json')
                    checkpoint.parent.mkdir(parents=True, exist_ok=True)
                    checkpoint.write_text(json.dumps({'versions': versions, 'completed_processes': len(records), 'records': records}, ensure_ascii=False, indent=2) + '\n')
                    print(f"round {round_number} {implementation:4} {provider:6} wall={measured['wall_ms']:.2f}ms "
                          f"P99={measured['p99_turn_ms']:.3f}ms RSS={measured['hwm_kib']/1024:.2f}MiB", flush=True)
            assert pair['rust'] == pair['node']
    report = {'schema': 1, 'versions': versions, 'turns_per_process': args.turns, 'rounds': 3,
              'oracle_equal': True, 'normalized_sample': EXPECTED, 'records': records,
              'scope': 'Claude: installed SDK ProcessTransport/Query; Codex: installed Paseo CodexAppServerClient. '
                       'Semantic projection of each completed turn; isolated Python mock only, no real API. '
                       'Wall includes process startup/imports/spawn/turns/close; HWM is adapter process only, excludes identical mock child. '
                       'Not a full Node daemon or full Paseo AgentSession comparison.'}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    args.output.with_suffix('.partial.json').unlink(missing_ok=True)
    print(f'Oracle matched all turns; evidence: {args.output}')


if __name__ == '__main__':
    main()
