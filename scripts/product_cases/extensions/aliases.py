"""Explicit parser affordances. No argv is taken from discovery or a report."""
from pathlib import Path
import hashlib
import subprocess
import tempfile

from .profiles import catalog, isolated_program
from oracle import isolated_env


def spellings():
    yield 'allowed-hosts', ['onboard'], '--allowed-hosts', '--hostnames', ['localhost']
    for prefix in ([], ['agent']):
        for name, canonical, values in [('name', '--title', ['offline']), ('detach', '--no-wait', []),
                                         ('background', '--no-wait', [])]:
            yield '.'.join([*prefix, name]), [*prefix, 'run'], '--' + name, canonical, values
    yield 'format-cli', [], '--format=cli', '--format=table', []
    yield 'version-V', [], '-V', '-v', []


def directory_stamp(home):
    # TMPDIR is the parent. A write followed by removal can leave both
    # directories empty, but still changes the containing directory's ctime.
    return tuple((s.st_dev, s.st_ino, s.st_mode, s.st_ctime_ns)
                 for s in (home.parent.lstat(), home.lstat()))


def unchanged(home, before):
    try:
        return (directory_stamp(home) == before and list(home.parent.iterdir()) == [home]
                and not any(home.iterdir()))
    except (FileNotFoundError, NotADirectoryError):
        return False


def check_exit(code):
    if type(code) is not int:
        raise ValueError('invalid parser exit status')
    if code in (126, 127):
        raise ValueError(f'parser launch failed (exit {code})')
    # A launcher can wrap a signal into a positive status (e.g. -15 becomes 241).
    # Only the reviewed help/version outcomes can supply parser evidence.
    if code not in (0, 1, 2):
        raise ValueError(f'unreviewed parser exit status: {code}')


def observe(program, args):
    return observe_argv(program, ['--home', './home', *args])


def observe_argv(program, argv, *, clap_help=False):
    """Run a complete parser input without changing the number or position of selectors."""
    with tempfile.TemporaryDirectory(prefix='rp13l-alias-') as tmp:
        root = Path(tmp)
        home = root / 'home'
        home.mkdir(mode=0o700)
        before = directory_stamp(home)
        env = dict(isolated_env(home), PATH=str(home))
        if clap_help:
            env['RUST_PASEO_HELP_STYLE'] = 'clap'
        out = subprocess.run([*isolated_program(program), *argv], cwd=root, timeout=15,
                             env=env,
                             stdin=subprocess.DEVNULL, capture_output=True)
        check_exit(out.returncode)
        return dict(exit=out.returncode, stdout=hashlib.sha256(out.stdout).hexdigest(),
                    stderr=hashlib.sha256(out.stderr).hexdigest(),
                    clean=unchanged(home, before))


def arguments():
    results = {}
    for name, path, alias, control, values in spellings():
        suffix = [] if name == 'version-V' else ['--help']
        results[name] = [[*path, flag, *values, *suffix] for flag in (alias, control)]
    return results


def cases(profile, binary):
    node, base = profile['oracle']
    results = {}
    for name, args in arguments().items():
        row = dict(args=args, case_sha256=catalog.digest(args))
        for side, program in [('node', [node, base / 'cli/bin/paseo']), ('rust', [binary])]:
            row[side] = [observe(program, argv) for argv in args]
        results[name] = row
    return results
