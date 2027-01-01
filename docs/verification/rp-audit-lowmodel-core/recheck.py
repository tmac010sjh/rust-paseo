#!/usr/bin/env python3
"""Offline observations for c0942d97. Run with python3 -B, without Cargo."""
import argparse
import ast
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / 'scripts'))
from chaos import harness


def child(home):
    def spawn():
        proc = subprocess.Popen([sys.executable, '-I', '-B', '-c', 'import sys; sys.stdin.buffer.read(1)'],
                                cwd=home, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, env={'HOME': str(home), 'PATH': os.defpath})
        return threading.get_native_id(), proc

    def sample(start):
        before = harness.child_process_count(os.getpid())
        tid, proc = start()
        try:
            task = Path('/proc/self/task') / str(tid) / 'children'
            assert str(proc.pid) in task.read_text().split()
            assert int(Path(f'/proc/{proc.pid}/stat').read_text().rsplit(')', 1)[1].split()[1]) == os.getpid()
            during = harness.child_process_count(os.getpid())
            assert proc.poll() is None
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
        assert proc.returncode == 0 and harness.child_process_count(os.getpid()) == before
        assert before is not None and during is not None
        return during - before

    leader = sample(spawn)
    with ThreadPoolExecutor(max_workers=1) as executor:
        # Keep the spawning thread alive until after the last sample.
        worker = sample(lambda: executor.submit(spawn).result(timeout=5))
    assert leader == 1
    return dict(leader_delta=leader, worker_delta=worker, kernel_worker_child=True, reaped=2)


def tail(home):
    # Use the exact audited predicate on real files, never execute source text.
    tree = ast.parse(Path(harness.__file__).read_text())
    method, = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)
               and n.name == 'corrupt_timeline_recovery']
    test, = [n.value for n in method.body if isinstance(n, ast.Assign)
             and ast.unparse(n.targets[0]) == 'repaired']
    marker = ast.literal_eval(test.operand.args[0])
    check = ast.parse('not timeline.read_bytes().endswith(' + repr(marker) + ')', mode='eval')
    assert ast.dump(test) == ast.dump(check.body) and marker == b'{"seq":999,"item":'
    prefix = b'{"seq":1,"timestamp":"offline","item":{}}\n'
    good = prefix + b'{"seq":2,"timestamp":"offline","item":{}}\n'
    timeline = home / 'rows.jsonl'
    result = {}
    for name, data in [('unchanged', prefix + marker), ('newline', prefix + marker + b'\n'),
                       ('empty', b''), ('good', good)]:
        timeline.write_bytes(data)
        repaired = not timeline.read_bytes().endswith(marker)
        try:
            rows = [json.loads(line) for line in timeline.read_bytes().splitlines()]
            valid = data.startswith(prefix) and [row['seq'] for row in rows] == [1, 2]
        except ValueError:
            valid = False
        result[name] = [repaired, valid]
    return result


def checkpoint(home):
    # Exercise run_campaign's callback with a measured local FD check only.
    # No daemon round or provider result is simulated here.
    class ResourceRun:
        seed = 17

        def run_once(self):
            before = harness.fd_count()
            with (home / 'sample').open('wb') as output:
                output.write(b'local')
                assert harness.fd_count() == before + 1
            delta = harness.fd_count() - before
            return {'scenarios': [{'name': 'resource_leak_check', 'harness_fd_delta': delta,
                                   'status': 'passed' if delta == 0 else 'failed'}]}

    def record(report):
        harness.write_report(home / 'checkpoint.json', report)
        saved = json.loads((home / 'checkpoint.json').read_bytes())
        # Compare with a campaign that actually requested only this many rounds.
        if not states:
            one = harness._campaign_report(ResourceRun(), 1, 0, saved['reports'])
            comparisons.append(one == saved)
        states.append([saved['iterations'], saved['passed'], saved['acceptance_eligible']])

    states = []
    comparisons = []
    final = harness.run_campaign(ResourceRun(), 2, 0, on_iteration=record)
    assert final['iterations'] == 2 and len(states) == 2
    # Separate cross-check with the repository's six-phase *format fixture*.
    # Drive the actual offline reader in a subprocess. This never runs a daemon.
    from soak_audit import verify
    files = verify.Files(home)
    partial = harness._campaign_report(ResourceRun(), 2, 0, [verify.row(seed=ResourceRun.seed)])
    document = files.write(partial)
    reader = ROOT / 'scripts/soak_audit/audit.py'

    def verdict(document, *args):
        cli = subprocess.run([sys.executable, '-B', reader, *args, document], cwd=home,
                             env={'HOME': str(home), 'TMPDIR': str(home), 'PATH': os.defpath},
                             stdin=subprocess.DEVNULL, capture_output=True, timeout=15)
        assert cli.returncode in (0, 1) and not cli.stderr
        result = json.loads(cli.stdout)
        assert result['ok'] == (cli.returncode == 0)
        return result['ok']

    incomplete = dict(eligible=partial['acceptance_eligible'], default_ok=verdict(document),
                      expected_two_ok=verdict(document, '--expect-rounds', '2'))
    both = harness._campaign_report(ResourceRun(), 2, 0, [
        verify.row(index=i, seed=ResourceRun.seed) for i in (1, 2)])
    complete = files.write(both)
    assert both['acceptance_eligible'] and verdict(complete) and verdict(complete, '--expect-rounds', '2')
    assert final['passed'] and final['acceptance_eligible'] and states[-1][0] == 2
    return dict(requested=2, persisted=states, first_equals_one_round=comparisons[0],
                format_fixture=incomplete, complete_fixture_ok=True)


def golden(home):
    fixtures = ROOT / 'crates/paseo-protocol/tests/fixtures'
    oracle = json.loads((fixtures / 'golden.json').read_bytes())
    manifest = oracle['manifest']
    assert manifest['positive_fixtures'] == len(oracle['fixtures'])
    assert manifest['negative_fixtures'] == len(oracle['negatives'])
    counts = Counter((f['schema'], f['case']) for f in oracle['fixtures'])
    result = {}
    for side in ['client', 'daemon']:
        tags = manifest[side + '_session_types']
        assert len(tags) == len(set(tags))
        keys = [(side.title() + 'Message', f'{tag}-{size}-envelope')
                for tag in tags for size in ('minimal', 'populated')]
        assert all(counts[k] == 1 for k in keys)
        result[side] = dict(tags=len(tags), unique_envelopes=len(keys))
    return result


def corpus(home):
    # Count positive JSON candidates in the Rust test's 64-bit generator.
    source = (ROOT / 'crates/paseo-protocol/tests/fuzz_regressions.rs').read_text()
    for fragment in ('x ^= x << 13;', 'x ^= x >> 7;', 'x ^= x << 17;',
                     'let len = rng.range(JSON_INPUT_LIMIT + 1);', 'bytes.push(rng.byte());'):
        assert fragment in source
    cases = int(re.search(r'const CASES: usize = (\d+);', source)[1])
    limit = int(re.search(r'const JSON_INPUT_LIMIT: usize = (\d+);', source)[1])
    state = int(re.search(r'let mut rng = Rng\((0x[0-9a-f_]+)\);', source)[1], 16)
    mask = (1 << 64) - 1

    def draw():
        nonlocal state
        state ^= (state << 13) & mask
        state ^= state >> 7
        state ^= (state << 17) & mask
        return state

    size = utf8 = parsed = objects = 0
    for _ in range(cases):
        data = bytes(draw() & 255 for _ in range(draw() % (limit + 1)))
        size += len(data)
        try:
            text = data.decode('utf-8')
            utf8 += 1
            value = json.loads(text)
            parsed += 1
            objects += isinstance(value, dict)
        except ValueError:
            pass
    return dict(cases=cases, bytes=size, utf8=utf8, json=parsed, objects=objects)


def onboard(home):
    # Only --help. The shared executable is an independent observation, not a HEAD build.
    tools = Path('/home/ubuntu/ws/project/.tools/node')
    cli = tools / 'lib/node_modules/@getpaseo/cli'
    assert json.loads((cli / 'package.json').read_bytes())['version'] == '0.18.2'
    rust = ROOT.parents[4] / 'shared-dev/debug/rust-paseo'
    src = (ROOT / 'crates/paseo-cli/src/onboard.rs').read_bytes()
    literal = src.split(b'pub const HELP: &str = r#"', 1)[1].split(b'"#;', 1)[0]
    env = dict(PATH=os.defpath, HOME=str(home), TMPDIR=str(home), LANG='C.UTF-8',
               PASEO_HOME=str(home / 'local'), XDG_CONFIG_HOME=str(home / 'config'), NO_COLOR='1')

    def help_bytes(argv):
        out = subprocess.run([*argv, 'onboard', '--help'], env=env, cwd=home, timeout=15,
                             stdin=subprocess.DEVNULL, capture_output=True, check=True)
        assert not out.stderr and out.stdout
        return out.stdout

    upstream = help_bytes([tools / 'bin/node', '--disable-warning=DEP0040', cli / 'bin/paseo'])
    current = help_bytes([rust])
    return dict(upstream_bytes=len(upstream), upstream_sha256=hashlib.sha256(upstream).hexdigest(),
                literal_matches=literal == upstream, shared_matches=current == upstream)


if __name__ == '__main__':
    probes = {f.__name__: f for f in (child, tail, checkpoint, corpus, golden, onboard)}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('probe', choices=['all', *probes], nargs='?', default='all')
    parser.add_argument('--require-worker-count', action='store_true', help='regression gate for child')
    parser.add_argument('--require-complete', action='store_true', help='regression gate for checkpoint')
    args = parser.parse_args()
    if not __debug__ or (args.require_worker_count and args.probe != 'child') or (
            args.require_complete and args.probe != 'checkpoint'):
        parser.error('use normal Python assertions and match the gate to its probe')
    for name, probe in probes.items():
        if args.probe in ('all', name):
            with tempfile.TemporaryDirectory(dir=HERE, prefix='.observe-') as tmp:
                data = probe(Path(tmp))
            print(name, json.dumps(data, sort_keys=True), flush=True)
            if args.require_worker_count and data['worker_delta'] != 1:
                sys.exit('worker child was not counted')
            if args.require_complete and (data['persisted'][0][2] or data['first_equals_one_round']
                                          or any(data['format_fixture'].values())):
                sys.exit('incomplete campaign was not distinguished from completed work')
