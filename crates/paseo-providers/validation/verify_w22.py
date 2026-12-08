#!/usr/bin/python3
"""Reproduce all W2.2 checks with isolated targets and an offline Node Oracle."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
CRATE = HERE.parent
ROOT = CRATE.parent.parent
DEBUG_TARGET = '/dev/shm/rust-paseo-wt-rp-2b-provider-claude-codex'
RELEASE_TARGET = '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-2b-provider-claude-codex'


def main():
    report = {'checks': [], 'source_sha256': {}, 'all_passed': False}
    for folder in ['src', 'tests', 'examples', 'validation']:
        for path in sorted((CRATE / folder).rglob('*')):
            if path.is_file() and path.suffix in {'.rs', '.py', '.mjs'}:
                report['source_sha256'][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    cases = [
        (['cargo', 'fmt', '-p', 'paseo-providers', '--', '--check'], DEBUG_TARGET),
        (['cargo', 'test', '-p', 'paseo-providers'], DEBUG_TARGET),
        (['cargo', 'clippy', '-p', 'paseo-providers', '--all-targets', '--', '-D', 'warnings'], DEBUG_TARGET),
        (['cargo', 'test', '-p', 'paseo-providers', '--release'], RELEASE_TARGET),
        (['cargo', 'build', '-p', 'paseo-providers', '--release', '--example', 'w22_probe'], RELEASE_TARGET),
        ([sys.executable, str(HERE / 'run_w22.py'), '--rust-bin', str(Path(RELEASE_TARGET) / 'release/examples/w22_probe'), '--turns', '1000'], RELEASE_TARGET),
    ]
    for command, target in cases:
        print('Running:', ' '.join(command), flush=True)
        env = dict(os.environ, CARGO_INCREMENTAL='0', CARGO_TARGET_DIR=target, CARGO_BUILD_JOBS='2')
        start = time.monotonic()
        result = subprocess.run(command, cwd=ROOT, env=env)
        report['checks'].append({'command': command, 'target': target, 'exit_code': result.returncode,
                                 'wall_seconds': time.monotonic() - start})
        report['all_passed'] = len(report['checks']) == len(cases) and result.returncode == 0
        (HERE / 'w22-checks.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
        if result.returncode:
            return result.returncode
    return 0


if __name__ == '__main__':
    sys.exit(main())
