#!/usr/bin/env python3
"""Offline entrypoint checks against a Git tree. Never run the supplied commands."""

import argparse
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import subprocess
import sys
import tempfile


QUEUE = 'scripts/cargo-queued'
DEFAULT_SHARED = '/home/ubuntu/ws/project/rust-paseo/' + QUEUE
FAILURES = {'missing', 'ignored', 'not_executable', 'not_file'}
FLAGS = {
    'python': {'-B', '-E', '-I', '-O', '-OO', '-S', '-s', '-u'},
    'node': {'--no-warnings', '--enable-source-maps'},
    'sh': {'-e', '-u', '-x', '-eu', '-ex', '-eux'},
    'bash': {'-e', '-u', '-x', '-eu', '-ex', '-eux', '--noprofile', '--norc'},
}
# Only literal words and &&. Keep quotes until after separating operators and
# recognizing unquoted shell assignments. No expansion or shell evaluation.
TOKEN = re.compile(r'''[ \t]+|&&|(?:[\w./:=,+@%-]|'[^']*'|"[^"$`\\]*")+''')
ASSIGN = re.compile(r'[A-Za-z_][A-Za-z_0-9]*=')


def split_steps(text):
    if any(c in text for c in '\r\n\0'):
        return None
    steps = [[]]
    pos = 0
    while pos < len(text):
        match = TOKEN.match(text, pos)
        if not match:
            return None
        pos = match.end()
        token = match[0]
        if token == '&&':
            steps.append([])
        elif token[0] not in ' \t':
            steps[-1].append(token)
    return steps if all(steps) else None


def entry(tokens):
    """Return a fixed kind and literal filename, or no filename if ambiguous."""
    start = 0
    while start < len(tokens) and ASSIGN.match(tokens[start]):
        start += 1
    words = shlex.split(' '.join(tokens[start:]))
    if words[:1] == ['exec']:
        words = words[1:]
    if words[:1] == ['env']:
        words = words[1:]
        if words[:1] == ['--']:
            words = words[1:]
        while words and ASSIGN.match(words[0]):
            words = words[1:]
    if not words or words[0].startswith('-'):
        return 'unknown', None
    name, *args = words
    if name == 'cargo':
        return 'path_cargo', None
    if '/' in name:
        return 'direct', name
    kind = 'python' if re.fullmatch(r'python(?:3(?:\.\d+)?)?', name) else name
    if kind not in FLAGS:
        return 'unknown', None
    while args and args[0] in FLAGS[kind]:
        args = args[1:]
    if args[:1] == ['--']:
        args = args[1:]
    if not args or args[0].startswith('-'):
        return kind, None  # e.g. python -c/-m, bash -c, node -e
    return kind, args[0]


def git(repo, *args, data=b'', allowed=(0,)):
    # Do not inherit a caller's index, worktree, PATH, Git config or helpers.
    result = subprocess.run(
        ['git', '--no-pager', '--no-optional-locks', '--no-replace-objects',
         '-c', 'core.fsmonitor=false', '-c', 'core.hooksPath=/dev/null', *args],
        cwd=repo, input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={'PATH': os.defpath, 'LC_ALL': 'C', 'GIT_CONFIG_NOSYSTEM': '1',
             'GIT_CONFIG_GLOBAL': os.devnull, 'GIT_ALLOW_PROTOCOL': '',
             'GIT_NO_LAZY_FETCH': '1', 'GIT_TERMINAL_PROMPT': '0'}, timeout=30,
    )
    if result.returncode not in allowed:
        raise OSError('git failed')
    return result.stdout


def read_tree(repo, ref):
    if not re.fullmatch(r'[\w][\w./-]*', ref) or '..' in ref:
        raise ValueError('invalid tree')
    # Pin the ref once. A non-empty prefix means repo is not the tree root.
    prefix, oid = git(repo, 'rev-parse', '--show-prefix', '--verify',
                      '--end-of-options', ref + '^{tree}').splitlines()
    if prefix or not re.fullmatch(rb'[0-9a-f]{40}|[0-9a-f]{64}', oid):
        raise ValueError('invalid tree')
    entries = {}
    for row in git(repo, 'ls-tree', '-rtz', '--full-tree', oid).split(b'\0'):
        if row:
            meta, path = row.split(b'\t', 1)
            mode, _, blob = meta.split()
            entries[os.fsdecode(path)] = mode.decode(), blob
    return entries


def ignored_paths(repo, tree, paths):
    """Check only committed ignore rules, not a dirty or different checkout."""
    if not paths:
        return set()
    rules = {parent / '.gitignore' for path in paths for parent in path.parents}
    with tempfile.TemporaryDirectory() as tmp:
        git(tmp, 'init', '-q', '--template=', '.')
        for rule in rules:
            mode, blob = tree.get(str(rule), (None, None))
            if mode in ('100644', '100755'):
                target = Path(tmp) / rule
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(git(repo, 'cat-file', 'blob', blob))
        # Even --stdin treats a leading ':' as pathspec magic without './'.
        data = b''.join(b'./' + os.fsencode(p) + b'\0' for p in paths)
        matches = git(tmp, 'check-ignore', '--no-index', '-z', '--stdin',
                      data=data, allowed=(0, 1))
        return {PurePosixPath(os.fsdecode(p)) for p in matches.split(b'\0') if p}


def inspect_step(tree, kind, name, shared, result):
    """Fill the public diagnostic. Only missing tree paths need ignore checks."""
    result.update(kind=kind, status='unknown')
    if name is None:
        result['reason'] = 'path_lookup' if kind == 'path_cargo' else 'unsupported_syntax'
        return
    if name == shared:
        result['status'] = 'shared_queue'
        return
    path = PurePosixPath(name)
    if (path.is_absolute() or not path.parts or '..' in path.parts or
            '.git' in path.parts or name.endswith(('/', '/.'))):
        result['reason'] = 'unsupported_path'
        return
    if str(path) == QUEUE:
        result['queue'] = 'relative'
    for parent in path.parents:
        mode, _ = tree.get(str(parent), (None, None))
        if mode in ('120000', '160000'):
            result['reason'] = 'link_or_submodule'
            return
        if mode and mode != '040000':
            result['status'] = 'not_file'
            return
    mode, _ = tree.get(str(path), (None, None))
    if not mode:
        result['status'] = 'missing'
        return path
    result['mode'] = mode
    if mode in ('120000', '160000'):
        result['reason'] = 'link_or_submodule'
    elif mode not in ('100644', '100755'):
        result['status'] = 'not_file'
    elif kind == 'direct' and mode != '100755':
        result['status'] = 'not_executable'
    else:
        result['status'] = 'ok'


def check(repo, ref, commands, shared):
    tree = read_tree(repo, ref)
    checks, missing = [], {}
    for number, text in enumerate(commands, 1):
        for step, tokens in enumerate(split_steps(text) or [[]], 1):
            result = {'command': number, 'step': step}
            checks.append(result)
            path = inspect_step(tree, *entry(tokens), shared, result)
            if path:
                missing.setdefault(path, []).append(result)
            if result['kind'] == 'unknown':
                break  # e.g. cd could change how subsequent paths resolve
    for path in ignored_paths(repo, tree, missing):
        for result in missing[path]:
            result['status'] = 'ignored'
    return checks


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError('invalid arguments')  # argparse may echo secrets


def main():
    parser = Parser(prog='preflight.py', description=__doc__, allow_abbrev=False)
    parser.add_argument('--repo', required=True, help='Git root')
    parser.add_argument('--tree', required=True, help='HEAD, simple ref or object ID')
    parser.add_argument('--shared-queue', default=DEFAULT_SHARED, help='exact external queue path')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--command', action='append', help='literal command (repeatable)')
    source.add_argument('--stdin', action='store_true', help='read JSON array of strings')
    try:
        args = parser.parse_args()
        commands = json.load(sys.stdin) if args.stdin else args.command
        if (not isinstance(commands, list) or not commands or
                not all(isinstance(c, str) for c in commands) or
                not PurePosixPath(args.shared_queue).is_absolute()):
            raise ValueError('invalid input')
    except (ValueError, OSError, RecursionError):
        print(json.dumps({'error': 'invalid_input'}))
        return 2
    try:
        checks = check(args.repo, args.tree, commands, args.shared_queue)
    except (ValueError, OSError, subprocess.SubprocessError):
        print(json.dumps({'error': 'tree_check_failed'}))
        return 2
    print(json.dumps({'checks': checks}))
    statuses = {item['status'] for item in checks}
    if statuses & FAILURES:
        return 1
    return 0 if statuses == {'ok'} else 2


if __name__ == '__main__':
    sys.exit(main())
