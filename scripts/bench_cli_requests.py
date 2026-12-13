#!/usr/bin/env python3
"""Three serial rounds of real CLI startup + authenticated ls + exit / child max RSS.

Measures the 2x2 CLI/daemon matrix on isolated homes and ephemeral listeners.
The Node daemon uses upstream deterministic test providers, no external models.
Linux wait4 reports each CLI child's peak RSS without a timing wrapper.
"""
import argparse
import json
import math
import os
from pathlib import Path
import select
import shutil
import socket
import statistics
import subprocess
import tempfile
import time
from datetime import datetime, timezone

UPSTREAM = Path('/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli')


def stats(values):
    ordered = sorted(values)
    def pct(n):
        return round(ordered[max(0, math.ceil(len(ordered) * n / 100) - 1)], 3)
    return {'p50': pct(50), 'p95': pct(95), 'p99': pct(99), 'min': round(min(values), 3), 'max': round(max(values), 3)}


def run_sample(command, env, cwd):
    # A real file prevents pipe capacity from affecting a directory response.
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        started = time.perf_counter_ns()
        child = subprocess.Popen(command, env=env, cwd=cwd, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
        _, status, usage = os.wait4(child.pid, 0)
        elapsed = (time.perf_counter_ns() - started) / 1_000_000
        child.returncode = os.waitstatus_to_exitcode(status)
        if child.returncode:
            stderr.seek(0)
            try:
                code = json.load(stderr).get('error', {}).get('code', 'non-JSON-error')
            except (ValueError, AttributeError):
                code = 'non-JSON-error'
            raise RuntimeError(f'CLI benchmark failed, exit {child.returncode}, code {code}')
        stdout.seek(0)
        data = json.load(stdout)
        if data != []:
            raise RuntimeError('Expected an empty isolated directory')
        return elapsed, usage.ru_maxrss / 1024


def proc_rss(pid):
    for line in Path(f'/proc/{pid}/status').read_text().splitlines():
        if line.startswith('VmRSS:'):
            return round(int(line.split()[1]) / 1024, 3)
    raise RuntimeError('Cannot read daemon RSS')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--iterations', type=int, default=30)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 3 <= args.iterations <= 200:
        parser.error('--iterations must be 3..200')
    binary = str(args.binary.resolve(strict=True))
    node = shutil.which('node')
    script = Path(__file__).resolve().with_name('cli_live_oracle.mjs')
    report = {
        'scope': 'cold CLI process + discovery/authenticated hello + empty ls --all --global --json + exit; warm filesystem cache; no agent/model work',
        'rounds': 3, 'samples_per_case_per_round': args.iterations, 'warmup_per_case_per_round': 3,
        'all_samples_serial': True, 'rss_method': 'Linux wait4 child ru_maxrss; daemon /proc VmRSS after each round',
        'cli_time_ms_includes_process_creation': True, 'build_profile': 'release',
        'node_baseline': '0.18.2; isolated actual Node daemon with upstream deterministic providers',
        'results': [],
    }
    with tempfile.TemporaryDirectory(prefix='rp-3c-cli-bench-') as tmp:
        root = Path(tmp)
        (root / 'tmp').mkdir()
        (root / 'static').mkdir()
        rust_home = root / 'rust-home'
        node_home = root / '.paseo'
        env = {'PATH': str(Path(node).parent) + ':/usr/bin:/bin', 'HOME': tmp, 'TMPDIR': str(root / 'tmp'),
               'XDG_CONFIG_HOME': str(root / 'xdg'), 'NO_COLOR': '1'}
        daemon = subprocess.Popen([node, str(script), '--serve-node', tmp], env=env, cwd=tmp,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        try:
            if not select.select([daemon.stdout], [], [], 30)[0]:
                raise RuntimeError('Node daemon startup timeout')
            ready = json.loads(daemon.stdout.readline())
            node_home = Path(ready['home'])
            node_home.mkdir(parents=True, exist_ok=True)
            (node_home / 'paseo.pid').write_text(json.dumps({
                'pid': ready['pid'],
                'startedAt': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
                'hostname': socket.gethostname(),
                'uid': os.getuid(),
                'listen': ready['endpoint'],
            }))
            os.chmod(node_home / 'paseo.pid', 0o600)
            started = subprocess.run([binary, '--home', str(rust_home), 'daemon', 'start', '--timeout', '10', '--json'], env=env,
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, cwd=tmp, timeout=20, check=True)
            rust_pid = json.loads(started.stdout)['pid']
            clients = {'rust': [binary], 'node': [node, str(UPSTREAM / 'bin/paseo')]}
            homes = {'rust': rust_home, 'node': node_home}
            for round_id in range(1, 4):
                for server, home in homes.items():
                    for client, prefix in clients.items():
                        command = [*prefix, '--home', str(home), 'ls', '--all', '--global', '--json']
                        try:
                            for _ in range(3):
                                run_sample(command, env, tmp)
                            samples = [run_sample(command, env, tmp) for _ in range(args.iterations)]
                        except RuntimeError as error:
                            raise RuntimeError(f'round {round_id}, CLI {client}, daemon {server}: {error}') from None
                        report['results'].append({'round': round_id, 'daemon': server, 'cli': client,
                            'elapsed_ms': stats([v[0] for v in samples]), 'cli_peak_rss_mib': stats([v[1] for v in samples])})
                report.setdefault('daemon_rss_mib', []).append({'round': round_id, 'rust': proc_rss(rust_pid), 'node': proc_rss(ready['pid'])})
        finally:
            # This invocation can only stop a daemon owned by this CLI under the
            # temporary home. The Node worker is our unreaped Child identity.
            subprocess.run([binary, '--home', str(rust_home), 'daemon', 'stop', '--force', '--timeout', '2', '--json'],
                           env=env, cwd=tmp, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
            if daemon.poll() is None:
                daemon.terminate()
                try:
                    daemon.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.wait(timeout=3)
    own_rust = [row['elapsed_ms']['p50'] for row in report['results'] if row['daemon'] == row['cli'] == 'rust']
    own_node = [row['elapsed_ms']['p50'] for row in report['results'] if row['daemon'] == row['cli'] == 'node']
    rust_rss = [row['cli_peak_rss_mib']['p50'] for row in report['results'] if row['daemon'] == row['cli'] == 'rust']
    node_rss = [row['cli_peak_rss_mib']['p50'] for row in report['results'] if row['daemon'] == row['cli'] == 'node']
    report['summary'] = {'median_round_p50_ms': {'rust': statistics.median(own_rust), 'node': statistics.median(own_node)},
                         'median_round_cli_peak_rss_mib': {'rust': statistics.median(rust_rss), 'node': statistics.median(node_rss)},
                         'speedup': round(statistics.median(own_node) / statistics.median(own_rust), 2),
                         'cli_rss_reduction_pct': round((1 - statistics.median(rust_rss) / statistics.median(node_rss)) * 100, 2)}
    text = json.dumps(report, ensure_ascii=False, indent=2) + '\n'
    args.output.write_text(text)
    print(text, end='')


if __name__ == '__main__':
    main()
