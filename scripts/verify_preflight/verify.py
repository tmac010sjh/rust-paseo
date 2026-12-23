#!/usr/bin/env python3
"""Black-box acceptance for the preflight CLI, using a real linked Git worktree."""

from collections import Counter
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile


CLI = Path(__file__).resolve().with_name('preflight.py')
CANARY = 'rp6a_private_example'


def require(condition, label):
    if not condition:
        raise AssertionError(label)


def verify(home):
    env = {'HOME': str(home), 'PATH': os.defpath, 'TMPDIR': str(home),
           'GIT_CONFIG_NOSYSTEM': '1', 'GIT_CONFIG_GLOBAL': os.devnull}
    source, work = home / 'repo', home / 'linked'
    marker = home / 'unexpected-execution'
    shell = '#!/bin/sh\ntouch ' + shlex.quote(str(marker)) + '\n'
    python = f'from pathlib import Path\nPath({str(marker)!r}).touch()\n'

    def git(at, *args):
        return subprocess.run(
            ['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', *args],
            cwd=at, env=env, check=True, stdin=subprocess.DEVNULL, capture_output=True,
            text=True, timeout=20,
        ).stdout.strip()

    scripts = source / 'scripts'
    scripts.mkdir(parents=True)
    git(source, 'init', '-q', '--template=', '-b', 'main')
    (source / '.gitignore').write_text('/scripts/cargo-queued\n/scripts/forced.py\n')
    (scripts / '.gitignore').write_text('skip-*\n!skip-keep.py\n')
    (scripts / 'run.sh').write_text(shell)
    (scripts / 'run.sh').chmod(0o755)
    (scripts / 'plain.sh').write_text(shell)
    (scripts / 'test file.py').write_text(python)
    (scripts / 'forced.py').write_text(python)
    (scripts / 'test.mjs').write_text('export {};\n')
    (scripts / 'link').symlink_to('run.sh')
    (source / 'alias').symlink_to('scripts')
    git(source, 'add', '-f', '.')
    git(source, 'commit', '-qm', 'base')
    git(source, 'worktree', 'add', '-q', '--detach', str(work), 'HEAD')
    require((work / '.git').is_file(), 'linked_worktree')

    # The linked worktree, its index and the main branch now all disagree.
    (source / '.gitignore').write_text('/scripts/new-rule.py\n')
    (scripts / 'next.py').write_text(python)
    git(source, 'add', '.')
    git(source, 'commit', '-qm', 'next')
    next_tree = git(source, 'rev-parse', 'main^{tree}')
    (work / 'scripts/cargo-queued').write_text(shell)
    (work / 'scripts/cargo-queued').chmod(0o755)
    (work / 'scripts/local.py').write_text(python)
    git(work, 'add', 'scripts/local.py')
    (work / 'scripts/plain.sh').chmod(0o755)
    (work / 'scripts/run.sh').chmod(0o644)
    (work / '.gitignore').write_text('scripts/next.py\n')
    before = git(work, 'status', '--porcelain')
    counts = Counter()

    def probe(label, code, *args, ref='HEAD', data=''):
        result = subprocess.run(
            [sys.executable, '-B', CLI, '--repo', work, '--tree', ref, *args],
            input=data, cwd=home, env={**env, 'GIT_DIR': str(home / 'unrelated')},
            text=True, capture_output=True, timeout=30,
        )
        require(not marker.exists(), 'command_was_executed')
        require(not result.stderr and not any(value in result.stdout for value in
                (CANARY, str(home), 'scripts/', '/home/', '--token')), 'redaction')
        require(result.returncode == code, label + '_exit')
        report = json.loads(result.stdout)
        counts.update(row['status'] for row in report.get('checks', []))
        return report

    ok = probe('available', 0,
               '--command', f'KEY="{CANARY} value" exec python3 -B "scripts/test file.py" --token {CANARY}',
               '--command', 'env X=1 bash -e scripts/plain.sh&&node scripts/test.mjs',
               '--command', './scripts/run.sh && python3 scripts/forced.py')['checks']
    require([(r['command'], r['step'], r['kind'], r['mode']) for r in ok] == [
        (1, 1, 'python', '100644'), (2, 1, 'bash', '100644'), (2, 2, 'node', '100644'),
        (3, 1, 'direct', '100755'), (3, 2, 'python', '100644'),
    ] and all(r['status'] == 'ok' for r in ok), 'mode_and_step')

    failures = ['scripts/plain.sh', './scripts', 'python3 scripts/local.py',
                'python3 scripts/next.py', 'scripts/cargo-queued test',
                'sh ./scripts/cargo-queued', 'python3 scripts/skip-test.py',
                'python3 scripts/skip-keep.py', f'node scripts/{CANARY}.mjs',
                "python3 ':scripts/cargo-queued'", "python3 ':(glob)abc.py'", 'cargo test']
    rows = probe('absent', 1, '--stdin', data=json.dumps(failures))['checks']
    require([r['status'] for r in rows] == [
        'not_executable', 'not_file', 'missing', 'missing', 'ignored', 'ignored',
        'ignored', 'missing', 'missing', 'missing', 'missing', 'unknown',
    ], 'tracked_vs_ignored')
    require(rows[-1]['kind'] == 'path_cargo', 'path_lookup')
    require(rows[4]['queue'] == rows[5]['queue'] == 'relative', 'relative_queue')

    other = probe('tree_id', 1, '--command', 'python3 scripts/next.py && scripts/cargo-queued',
                  '--command', 'python3 scripts/new-rule.py', ref=next_tree)['checks']
    require([r['status'] for r in other] == ['ok', 'missing', 'ignored'], 'tree_rules')
    probe('branch', 0, '--command', 'python3 scripts/next.py', ref='main')

    queue = home / CANARY / 'cargo-queued'
    queue.parent.mkdir()
    queue.write_text(shell)
    queue.chmod(0o755)
    shared = probe('custom_queue', 2, '--shared-queue', str(queue),
                   '--command', f'{shlex.quote(str(queue))} test')['checks']
    require(shared[0]['status'] == 'shared_queue', 'external_queue')
    default = probe('default_queue', 2, '--command',
                    '/home/ubuntu/ws/project/rust-paseo/scripts/cargo-queued test')['checks']
    require(default[0]['status'] == 'shared_queue', 'default_queue')

    unknown = ['', '   ', 'bash -c "exit 0"', 'python -m unittest', 'node -e "ok"',
               'python3 "unfinished', './scripts/run.sh || true', 'sh scripts/plain.sh | sh',
               'echo hello >file', f'python3 $(touch {marker})', f'`touch {marker}`',
               f'true; touch {marker}', 'python3 $SCRIPT', 'python3 scripts/*.py',
               'cd scripts && ./run.sh', 'node scripts/test.mjs\necho done', 'cargo test',
               'python3 ../unsafe', './.git/config', './scripts/link', 'alias/run.sh',
               f'/{CANARY}/scripts/cargo-queued test', 'python3 scripts/forced.py &&']
    rows = probe('unknown', 2, '--stdin', data=json.dumps(unknown))['checks']
    require([r['status'] for r in rows] == ['unknown'] * len(unknown), 'unsupported_syntax')
    require(probe('bad_ref', 2, '--command', 'scripts/run.sh', ref=CANARY) ==
            {'error': 'tree_check_failed'}, 'git_error')
    require(probe('bad_json', 2, '--stdin', data=CANARY) ==
            {'error': 'invalid_input'}, 'input_error')
    require(probe('bad_args', 2, '--command', 'scripts/run.sh', '--' + CANARY) ==
            {'error': 'invalid_input'}, 'argument_error')
    require(git(work, 'status', '--porcelain') == before, 'worktree_changed')
    return counts


def main():
    try:
        with tempfile.TemporaryDirectory(prefix='rp6a-') as tmp:
            counts = verify(Path(tmp))
    except AssertionError as exc:
        print(json.dumps({'result': 'failed', 'check': str(exc)}))
        return 1
    except (OSError, ValueError, KeyError, TypeError, IndexError, subprocess.SubprocessError):
        print(json.dumps({'result': 'failed', 'check': 'fixture_or_cli'}))
        return 1
    print(json.dumps({'result': 'ok', 'checks': sum(counts.values()), 'statuses': counts},
                     sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
