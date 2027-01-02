"""Use Cargo metadata for targets, native libtest lists for IDs and counts."""
from collections import Counter
from functools import partial
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib

import host_operator
import interop
import line_cases
import provider_evidence
from discover import FULL, rust_inventory, tracked
from ledger import Evidence
from runner import unsupported_output
from runtime import PY, bundle, check, decode

FORMAT = '--message-format=json-render-diagnostics'
SDK = 'sdk/rust/Cargo.toml'
PI_INTEGRATION = 'rust:paseo-providers:test:pi_integration'
LOAD_SHARD = 'rust:paseo-daemon:test:release_load_diag'
LOAD_CASE = 'release_profile_records_rpc_stream_queue_and_disconnect_rss_evidence'
LOAD_GUARD = 'release_diagnostic_rejects_unpinned_package_before_startup'
SUMMARY = re.compile(r'^test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; '
                     r'(\d+) measured; (\d+) filtered out;', re.M)
EVENT = re.compile(r'^test (.+?) \.\.\. (ok|FAILED|ignored)(?:, [^\n]*)?$', re.M)
STATES = {'ok': 'passed', 'FAILED': 'failed', 'ignored': 'skipped'}
LIST_END = re.compile(r'^(\d+) tests?, (\d+) benchmarks?$', re.M)


def listed(text):
    names = re.findall(r'^(.+): (?:test|benchmark)$', text, re.M)
    totals = LIST_END.findall(text)
    check(len(totals) == 1 and sum(map(int, totals[0])) == len(names), 'rust_list_count')
    check(len(set(names)) == len(names), 'rust_list_duplicate')
    return names


def cargo_lists(text):
    """Read the libtest blocks from the original Cargo invocation, including empty ones."""
    result = {}
    start = 0
    for end in LIST_END.finditer(text):
        block = text[start:end.end()]
        # Cargo renders paths relative to the workspace or as absolute paths.
        # The hashed basename must also be unique among the artifact records.
        headers = re.findall(r'^\s*Running .+ \((.+)\)$', block, re.M)
        check(len(headers) == 1, 'missing_cargo_listing_header')
        name = Path(headers[0]).name
        check(name not in result, 'duplicate_cargo_listing')
        result[name] = listed(block)
        start = end.end()
    check(result and not re.search(r'^\s*Running |: (?:test|benchmark)$', text[start:], re.M),
          'truncated_cargo_listing')
    return result


def check_load_lists(machine, names, ignored):
    # Only the digest rejection test may run. The historical load driver
    # must still be ignored by libtest, even on its native architecture.
    arm = machine == 'aarch64'
    check(machine in ('aarch64', 'x86_64') and sorted(names) == ([LOAD_GUARD, LOAD_CASE] if arm else [])
          and ignored == ([LOAD_CASE] if arm else []), 'load_driver_drift')


def check_lists(shard, owners, cargo_names, names, ignored):
    check(sorted(cargo_names) == sorted(names), 'rust_list_mismatch')
    required = {key.partition('#')[2] for key in owners if key.startswith(shard + '#')}
    if shard == LOAD_SHARD:
        check(required == {LOAD_CASE} and owners[shard + '#' + LOAD_CASE] == 'manual historical load diagnostic',
              'load_driver_drift')
        return check_load_lists(os.uname().machine, names, ignored)
    check(required <= set(names), 'missing_reviewed_test')
    if shard == 'rust:paseo-pty:test:compat_cancel_matrix':
        # The ignored placeholder only exists outside Linux.
        required = set()
    check(set(ignored) == required, 'rust_ignore_mismatch')


def observed(code, text, excluded=()):
    totals = SUMMARY.findall(text)
    if len(totals) != 1:
        # A terminated harness may leave an unterminated last line. Retain
        # complete events without inventing a framework execution count.
        events = EVENT.findall(text.rpartition('\n')[0])
        rows = [(name, STATES[state]) for name, state in events if name not in excluded]
        return Evidence(code, 0, rows, 'rust_summary_missing')
    passed, failed, ignored, measured, filtered = map(int, totals[0])
    events = EVENT.findall(text)
    counts = Counter(state for _, state in events)
    valid = (not measured and not filtered and (passed, failed, ignored) ==
             (counts['ok'], counts['FAILED'], counts['ignored']))
    rows = [(name, STATES[state]) for name, state in events if name not in excluded]
    valid &= not set(excluded).difference(name for name, state in events if state == 'ignored')
    valid &= ignored == len(excluded)
    return Evidence(code, passed + failed + ignored - len(excluded), rows,
                    '' if valid else 'rust_summary_or_ignore_mismatch')


def pin(src, dest, cache, *, library=False):
    src = Path(src)
    check(src.resolve().is_relative_to(cache.resolve()) and not src.is_symlink() and
          src.is_file() and (library or os.access(src, os.X_OK)), 'cargo_artifact_path')
    dest.parent.mkdir(exist_ok=True, parents=True)
    check(not os.path.lexists(dest), 'ambiguous_artifact')
    # A linker can truncate a shared output in place. A hard link into the
    # cache would then change the program after Cargo had already listed it.
    with tempfile.TemporaryDirectory(dir=dest.parent) as work:
        private = Path(work) / 'artifact'
        with open(src, 'rb', opener=lambda path, flags: os.open(path, flags | os.O_NOFOLLOW)) as reader:
            before = os.fstat(reader.fileno())
            with private.open('xb') as writer:
                shutil.copyfileobj(reader, writer, 1024 * 1024)
            after = os.fstat(reader.fileno())
            check(before.st_size == after.st_size == private.stat().st_size > 0 and
                  before.st_mtime_ns == after.st_mtime_ns and before.st_ctime_ns == after.st_ctime_ns
                  and os.path.samestat(after, src.lstat()), 'cargo_artifact_changed')
        private.chmod(0o400 if library else 0o500)
        os.link(private, dest)


def list_pinned(cache, stage, source, *args):
    # List the exact inode we retain for independent discovery and execution.
    # A later Cargo invocation can replace or unlink the shared path.
    check(args == ('--list',), 'invalid_runner_args')
    source = Path(source)
    dest = Path(stage) / source.name
    pin(source, dest, Path(cache))
    with dest.with_name(dest.name + '.source').open('x') as receipt:
        receipt.write(str(source))
    os.execv(dest, [str(dest), '--list'])


def take_pinned(stage, executable, dest):
    src = stage / Path(executable).name
    receipt = src.with_name(src.name + '.source')
    check(receipt.is_file() and not receipt.is_symlink() and receipt.read_text() == executable,
          'listing_source_mismatch')
    if dest is not None:
        # Both names are private to this run. Move the listed inode without
        # copying the workspace a second time or replacing an existing file.
        check(src.is_file() and not src.is_symlink() and os.access(src, os.X_OK), 'cargo_artifact_path')
        dest.parent.mkdir(exist_ok=True, parents=True)
        check(not os.path.lexists(dest), 'ambiguous_artifact')
        os.link(src, dest)
    src.unlink()
    receipt.unlink()


def artifacts(text):
    for line in text.splitlines():
        if line.startswith('{"reason":'):
            data = decode(line)
            if data['reason'] == 'compiler-artifact' and data['executable']:
                yield data


PROGRESS_SHARD = 'scenario:scripts/rp-3h-task-progress-repro.py:default'
PROBE_PACKAGES = ('serde', 'serde_json', 'ryu-js')


def probe_libraries(root):
    # Cargo.lock includes optional dependencies. Only retain those actually
    # emitted by this build, never unrelated crates from the shared cache.
    packages = tomllib.loads((root / 'Cargo.lock').read_text())['package']
    edges = {}
    for package in packages:
        edges.setdefault(package['name'], set()).update(
            dep.split()[0] for dep in package.get('dependencies', ()))
    pending = set(PROBE_PACKAGES)
    seen = set()
    while pending:
        name = pending.pop()
        seen.add(name)
        pending.update(edges[name] - seen)
    return {name.replace('-', '_') for name in seen}


def pin_library(tree, staging, row):
    name = row['target']['name']
    for path in map(Path, row['filenames']):
        if path.suffix not in ('.rlib', '.so'):
            continue
        check(path.name.startswith('lib' + name + '-'), 'unexpected_library_name')
        pin(path, staging / path.name, tree.cache / 'debug', library=True)


def publish_libraries(tree, staging):
    # The historical probe globs for the newest rlib. Its private search
    # directory must contain just the dependencies of this Cargo invocation.
    for package in PROBE_PACKAGES:
        name = package.replace('-', '_')
        matches = list(staging.glob('lib' + name + '-*.rlib'))
        check(matches, 'missing_probe_library')
        check(len(matches) == 1, 'ambiguous_probe_library')
    staging.rename(tree.debug / 'deps')


def build(tree, args, names, *, probe=False):
    pending = dict(names)
    libraries = probe_libraries(tree.root) if probe else set()
    staging = tree.base / 'probe-libraries'
    if probe:
        staging.mkdir()
    errors = []

    def preserve(line):
        if not line.startswith(b'{"reason":'):
            return
        row = decode(line)
        if row['reason'] != 'compiler-artifact' or row['profile']['test']:
            return
        name = row['target']['name']
        # Finish collecting independent binaries even if a probe input is
        # missing. Keep the first error and never publish a partial library set.
        try:
            if row['executable'] and name in names:
                check(name in pending, 'ambiguous_artifact')
                check(Path(row['manifest_path']).is_relative_to(tree.root), 'foreign_cargo_source')
                pin(row['executable'], pending.pop(name), tree.cache)
            elif name in libraries and not row['executable']:
                pin_library(tree, staging, row)
        except Exception as error:
            errors.append(error)

    tree.cargo('build', FORMAT, *args, on_line=preserve)
    if errors:
        raise errors[0]
    check(not pending, 'missing_binary')
    if probe:
        publish_libraries(tree, staging)


def auth_profile():
    # Keep the host operator's real password cost and transport deadline.
    return [arg for crate in ('bcrypt', 'blowfish')
            for arg in ('--config', f'profile.dev.package.{crate}.opt-level=2')]


def binaries(tree, *, local=False, probe=True):
    names = {'paseo-daemon': tree.daemon}
    if local:
        names['rust-paseo'] = tree.binary
    args = ['-p', 'paseo-daemon', '--bin', 'paseo-daemon']
    if local:
        args += ['-p', 'paseo-cli', '--bin', 'rust-paseo']
        args += ['-p', 'paseo-providers', '--example', 'w22_probe']
        names['w22_probe'] = tree.debug / 'examples/w22_probe'
    else:
        args = ['--workspace', '--bins', '--examples']
        for name in ('cli_contract', 'structured_contract', 'lifecycle_oracle', 'paseo_tui',
                     'relay_bridge_probe', 'hello_probe', 'oracle_projection', 'w22_probe', 'w23_probe',
                     'pi_identity_probe', 'pi_prepare_probe', 'pi_rewind_probe', 'pi_local_probe',
                     'claude_rewind_probe', 'cutover_probe'):
            names[name] = tree.debug / 'examples' / name
    try:
        with provider_evidence.staged_probe(tree.root):
            build(tree, args + auth_profile(), names, probe=probe)
    finally:
        # Rehearsal uses the pinned daemon even if the probe could not link.
        if not local and tree.daemon.is_file():
            release = tree.target / 'release'
            release.mkdir()
            os.link(tree.daemon, release / tree.daemon.name)


def sdk_example(tree):
    build(tree, ['--manifest-path', SDK, '--example', 'status'], {'status': tree.debug / 'status'})


def extension_fixtures(tree, selector):
    directory = 'scripts/product_cases/extensions/'
    selected = selector.partition('#')[0] if selector else ''
    if selected in {'python:' + directory + name for name in ('test_sdk_status.py', 'test_node_launcher.py')}:
        yield 'fixtures:sdk', partial(sdk_example, tree)
    if not selected or selected in {'python:' + directory + name for name in (
            'test_live_mutations.py', 'test_alias_actions.py', 'test_placements.py', 'test_sdk_repeat.py')}:
        helper = 'rp13l-registration'
        args = ['--manifest-path', directory + 'registration/Cargo.toml', '--bin', helper]
        yield 'fixtures:registration', partial(build, tree, args, {helper: tree.debug / helper})


def w22_example(tree):
    with provider_evidence.staged_probe(tree.root):
        build(tree, ['-p', 'paseo-providers', '--example', 'w22_probe'],
              {'w22_probe': tree.debug / 'examples/w22_probe'})


def fixture_jobs(tree, ledger):
    if ledger.selector is None or ledger.selector.startswith('python:'):
        yield from extension_fixtures(tree, ledger.selector)
        if ledger.selector:
            return
    # A failed historical probe must not prevent building the independent SDK
    # example. A targeted replay should not prepare unrelated probe libraries.
    if ledger.selector and ledger.want(provider_evidence.W22_SHARD):
        yield 'fixtures:workspace', partial(w22_example, tree)
        return
    protocol = 'scenario:' + interop.ENTRY + ':'
    if ledger.selector and any(ledger.want(protocol + name) for name in ('oracle', 'differential')):
        return
    if ledger.selector and (ledger.want(line_cases.QUEUE_SHARD) or
                            any(ledger.want(protocol + name) for name in ('default', 'daemon')) or
                            ledger.selector.startswith('scenario:' + host_operator.PROBE + ':')):
        args = ['-p', 'paseo-daemon', '--bin', 'paseo-daemon', *auth_profile()]
        yield 'fixtures:workspace', partial(build, tree, args, {'paseo-daemon': tree.daemon})
        return
    if ledger.selector and ledger.selector.startswith('scenario:' + str(host_operator.SOURCE) + '/'):
        return
    yield 'fixtures:workspace', partial(binaries, tree, probe=ledger.want(PROGRESS_SHARD))
    if ledger.selector is None or ledger.selector.startswith('sdk:'):
        yield 'fixtures:sdk', partial(sdk_example, tree)


def native_evidence(code, text, excluded):
    """Rejoin serial libtest verdicts split by writes to the inherited file descriptor."""
    stream, heading, tail = text.partition('\nsuccesses:\n')
    output, second, results = tail.rpartition('\nsuccesses:\n')
    start = re.search(r'^running (\d+) tests?$', stream, re.M)
    total = int(start[1]) if start else 0
    rejected = {}
    invalid = False
    lines = []
    pending = None
    body = []
    for line in stream.split('\n'):
        if pending is None:
            prefix = re.fullmatch(r'test (.+?) \.\.\. (.*)', line)
            if prefix and not EVENT.fullmatch(line):
                pending = prefix[1]
                body = [prefix[2]]
            else:
                invalid |= line in ('ok', 'FAILED')
                lines.append(line)
        elif line in ('ok', 'FAILED'):
            # Some tests invoke this same executable with --exact. Its own
            # verdict and filtered summary must never satisfy the parent.
            data = '\n'.join(body)
            child = [item for item in body if item.startswith(('test ', 'running '))]
            if any(item.startswith('test ') for item in child):
                invalid |= (len(child) != 3 or child[:2] != ['running 1 test', f'test {pending} ... ok']
                            or not child[2].startswith('test result: ok. ')
                            or SUMMARY.findall(data) != [('1', '0', '0', '0', str(total - 1))])
            if unsupported_output(data.encode()):
                rejected[pending] = 'rust_unsupported'
            lines.append(f'test {pending} ... {line}')
            pending = None
        else:
            body.append(line)

    # Never synthesize an event from the final successes list.
    if pending is not None and not heading:
        # Removing an unfinished test also removed the newline before it.
        # observed() discards the unterminated tail on a missing summary.
        lines.append('')
    normalized = '\n'.join(lines) + heading + tail
    evidence = observed(code, normalized, excluded)
    if not evidence.error:
        # Empty audits and all-ignored shards have no indented name lines.
        names = results.partition('\n\n')[0].splitlines() if not results.startswith('\n') else []
        successes = ['    ' + name for name, state in evidence.rows if state == 'passed']
        if (invalid or pending is not None or not start or not second or
                not SUMMARY.search(results) or EVENT.search(tail) or
                total != evidence.count + len(excluded) or Counter(names) != Counter(successes)):
            evidence.error = 'rust_event_mismatch'
    blocks = re.split(r'^---- (.+) stdout ----\n', output, flags=re.M)
    rejected.update({name: 'rust_unsupported'
                     for name, body in zip(blocks[1::2], blocks[2::2], strict=True)
                     if unsupported_output(body.encode())})
    evidence.rejected_cases = rejected
    if 'PTY_MATRIX SKIP' in text:
        evidence.error = 'partial_pty_matrix'
    return evidence


def native(tree, binary, cwd, excluded, include, daemon, shard):
    if daemon:
        result = tree.run([*PY, FULL / 'sdk_daemon.py', tree.debug], seconds=140, capture=True)
    else:
        args = [binary, '--test-threads=1', '--format=pretty', '--show-output']
        if include:
            args.append('--include-ignored')
        if shard == PI_INTEGRATION:
            # Match ProviderRuns initialization before Pi spawns. Its own
            # reap_group must collect the children of the fake provider.
            args = [*PY, Path(__file__).resolve(), '--pi-integration', *args]
        extra = tree.opencode_env() if shard == 'rust:paseo-cli:test:opencode_e2e' else None
        result = tree.run(['sh', '-c', 'exec "$@" 2>&1', 'libtest', *args], cwd=cwd, seconds=1200,
                          extra=extra, capture=True)
    text = result.stdout.decode(errors='replace')
    evidence = native_evidence(result.returncode, text, excluded)
    return evidence.with_process(result)


def register_target(tree, ledger, owners, shard, binary, cwd, kind, daemon, cargo_names):
    listing = tree.run([binary, '--list'], cwd=cwd)
    check(listing.returncode == 0, 'rust_list_failed')
    names = listed(listing.stdout.decode())
    ignore = tree.run([binary, '--list', '--ignored'], cwd=cwd)
    check(ignore.returncode == 0, 'rust_ignore_list_failed')
    ignored = listed(ignore.stdout.decode())
    check_lists(shard, owners, cargo_names, names, ignored)
    if shard == LOAD_SHARD:
        ledger.notes[shard] = dict(manual=[LOAD_CASE], listed=names, list_exit=listing.returncode,
                                   ignored=ignored, ignore_list_exit=ignore.returncode)
        if not names:
            return
    excluded, include = [], []
    for name in ignored:
        key = shard + '#' + name
        check(name in names and key in owners, 'unknown_runtime_ignore')
        if owners[key] == 'run':
            include.append(name)
        else:
            excluded.append(name)
    check(not (include and excluded), 'unsafe_mixed_ignore')
    ids = [i for i in names if i not in excluded]
    run = partial(native, tree, binary, cwd, excluded, include, daemon, shard)
    if ids:
        ledger.add(shard, ids, run)
    else:
        check(kind != 'test' or excluded, 'empty_integration')
        ledger.audit(shard, run)


def doc_id(root, name):
    # rustdoc may emit absolute paths for an absolute --manifest-path.
    source, sep, rest = name.partition(' - ')
    if not sep:
        source, sep, rest = name.partition(' (line ')
    path = Path(source)
    if path.is_absolute():
        check(path.is_relative_to(root), 'foreign_doctest_path')
        path = path.relative_to(root)
    check('..' not in path.parts and path.suffix == '.rs' and sep, 'invalid_doctest_id')
    return path.as_posix() + sep + rest


DOC_TAG = '[full-doc:'
DOC_EVENT = re.compile(re.escape(DOC_TAG) + r'(-?\d{1,3}):([01]):([01])\]')
DOC_LINE = re.compile(r'^test (.+?) \.\.\. ' + DOC_EVENT.pattern + r'(?:ok|FAILED)$', re.M)
DOC_EXIT_TAG = '[full-doc-exit:'
DOC_EXIT = re.compile('^' + re.escape(DOC_EXIT_TAG) + r'([0-9]{1,3})\]$', re.M)
COMPILE_ONLY = re.compile(r'(?<=\)) - compile(?: fail)?$')


def docs(text):
    parts = re.split(r'^\s*Doc-tests (\S+)\s*$', text, flags=re.M)
    check(DOC_TAG not in parts[0] and DOC_EXIT_TAG not in parts[0], 'doc_event_mismatch')
    check(len(parts[1::2]) == len(set(parts[1::2])), 'duplicate_doc_target')
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def record_doc_output(binary, *args):
    # A standalone doctest is a program, not a harness. Even --list runs it.
    result = subprocess.run([binary, *args], capture_output=True)
    out, err = unsupported_output(result.stdout), unsupported_output(result.stderr)
    # The wrapper saves rustdoc's stdout as fd 3. subprocess.run closes it
    # in the example. Only the classification goes into the harness stream.
    os.write(3, f'{DOC_TAG}{result.returncode}:{int(out)}:{int(err)}]'.encode())
    return result.returncode


def doc_wrapper(path):
    args = [*PY[1:], Path(__file__).resolve(), '--doc-output']
    flags = ['--test-runtool', PY[0], *[f'--test-runtool-arg={arg}' for arg in args]]
    # Cargo runs one rustdoc per target. Relay its status in the same
    # Doc-tests block, then return it unchanged to Cargo.
    path.write_text(f'''#!/bin/sh
rustdoc "$@" {shlex.join(flags)} 3>&1
status=$?
printf '\\n{DOC_EXIT_TAG}%s]\\n' "$status"
exit "$status"
''')
    path.chmod(0o700)


def doc_command(tree, scope, *, listing):
    args = ['test', *scope, '--doc', '--no-fail-fast', '--color', 'never']
    # Disable edition 2024 merging for both commands. A mixed listing can
    # otherwise present a second libtest summary for compile_fail examples.
    if listing:
        return docs(tree.cargo(*args, '--', '--list', '--show-output'))
    with tempfile.TemporaryDirectory(dir=tree.base) as work:
        wrapper = Path(work) / 'rustdoc-wrapper'
        doc_wrapper(wrapper)
        return tree.cargo(*args, '--config', 'build.rustdoc=' + json.dumps(str(wrapper)),
                          '--', '--test-threads=1', '--show-output', strict=False)


def doc_exit(text):
    codes = DOC_EXIT.findall(text)
    if text.count(DOC_EXIT_TAG) == len(codes) == 1 and int(codes[0]) <= 255:
        return int(codes[0])
    return None


def doc_evidence(root, code, text):
    # Single-threaded pretty output flushes the ID before starting the
    # example. Only accept a marker between that ID and its own verdict.
    events = {name: (rc, out, err) for name, rc, out, err in DOC_LINE.findall(text)}
    evidence = observed(code, DOC_EVENT.sub('', text))
    invalid = text.count(DOC_TAG) != len(events)
    rows = []
    for name, state in evidence.rows:
        base = COMPILE_ONLY.sub('', name)
        key = doc_id(root, base)
        rows.append((key, state))
        event = events.pop(name, None)
        if base != name or state == 'skipped':
            invalid |= event is not None
        elif state == 'passed' and not invalid:
            if event is None:
                evidence.rejected_cases[key] = 'doc_event_missing'
            elif event[0] == '0' and '1' in event[1:]:
                # A successful should_panic example exited nonzero. Its
                # expected panic message is not an unsupported declaration.
                evidence.rejected_cases[key] = 'rust_unsupported'
    evidence.rows = rows
    if invalid or events:
        evidence.pass_rejection = 'doc_event_mismatch'
        if not rows and not evidence.error:
            evidence.error = evidence.pass_rejection
    return evidence


def register_docs(tree, ledger, label, scope, packages, *, prepared=None):
    expected = set(packages)
    if ledger.selector:
        # A diagnostic ID selects its entire library shard. Use the package
        # name from metadata, which need not match the rustdoc target name.
        expected = {name for name in packages if ledger.want(f'{label}:doc:{name}')}
        if not expected:
            return
        check(len(expected) == 1 and scope[-1] == '--workspace' and prepared is None,
              'invalid_doc_replay')
        target, = expected
        scope = [*scope[:-1], '-p', packages[target]]
    sources = prepared[0] if prepared else doc_command(tree, scope, listing=True)
    check(sources.keys() == expected and expected, 'missing_doc_target')
    result = prepared[1] if prepared else None
    output, exits = None, {}

    def actual(name):
        nonlocal result, output
        # Even malformed target headers must not cause the next shard to
        # rerun every example in the workspace.
        if result is None:
            result = doc_command(tree, scope, listing=False)
        if output is None:
            ledger.notes[f'{label}:doc'] = dict(cargo_exit_code=result.returncode)
            output = docs(result.stdout.decode(errors='replace'))
            exits.update((target, doc_exit(block)) for target, block in output.items())
        if name not in output:
            return Evidence(result.returncode, 0, [], 'doc_target_mismatch').with_process(result)
        # An absent receipt cannot establish this target's success. Keep
        # the known Cargo status and libtest counts for the failed check.
        code = exits[name]
        evidence = doc_evidence(tree.root, result.returncode if code is None else code, output[name])
        if output.keys() != expected:
            evidence.error = 'doc_target_mismatch'
        elif code is None or (None not in exits.values() and bool(result.returncode) != any(exits.values())):
            evidence.error = 'doc_exit_mismatch'
        return evidence.with_process(result)

    for name, text in sources.items():
        shard = f'{label}:doc:{name}'
        ids = [doc_id(tree.root, key) for key in listed(text)]
        if ids:
            ledger.add(shard, ids, partial(actual, name))
        else:
            ledger.audit(shard, partial(actual, name))
    require_registered(ledger, {f'{label}:doc:{name}' for name in expected})


def require_registered(ledger, targets):
    for shard in targets:
        if not ledger.want(shard):
            continue
        if shard == LOAD_SHARD:
            arm = os.uname().machine == 'aarch64'
            expected = (shard + '#' + LOAD_GUARD,) if arm else None
            check(ledger.notes.get(shard, {}).get('manual') == [LOAD_CASE] and shard not in ledger.audit_plan
                  and ledger.plan.get(shard) == expected and (shard in ledger.jobs) == arm,
                  'unsafe_load_registration')
        else:
            audited = shard in ledger.audit_plan and shard in ledger.audits
            tested = shard in ledger.plan and shard in ledger.jobs
            check(audited or tested, 'missing_native_registration')


def scope_args(sdk, package=None):
    return ['--manifest-path', SDK if sdk else 'Cargo.toml', *(['-p', package] if package else ['--workspace'])]


def check_sources(declarations, by_shard, *, sdk, package=None, test_sources=None):
    """Catch a test module that vanished from both Cargo and native lists."""
    required, actual = Counter(), Counter()
    for file, names in declarations:
        if not names or file.startswith('sdk/rust/') != sdk:
            continue
        crate = 'paseo-client' if sdk else file.split('/')[1]
        if package and package != crate:
            continue
        if file == 'crates/paseo-pty/tests/compat_cancel_matrix.rs':
            # Only the Linux implementation, never its non-Linux placeholder.
            check(names.count('compat_cancel_matrix') == 2, 'pty_placeholder_drift')
            names = list(names)
            names.remove('compat_cancel_matrix')
        if file == 'crates/paseo-daemon/tests/release_load_diag.rs' and os.uname().machine != 'aarch64':
            continue
        # Cargo identifies each integration entry file independently of the
        # libtest output. Nested modules may contribute additional names.
        if test_sources and file in test_sources:
            listed_names = by_shard.get(test_sources[file], ())
            methods = Counter(name.split('::')[-1] for name in listed_names)
            check(Counter(names) <= methods, 'integration_target_mismatch')
        if file == 'crates/paseo-daemon/src/provider_startup_tests.rs':
            expected = sorted('provider_startup_tests::' + name for name in names)
            for suffix in ('lib:paseo_daemon', 'test:provider_startup'):
                listed_names = by_shard.get('rust:paseo-daemon:' + suffix, ())
                check(sorted(n for n in listed_names if n.startswith('provider_startup_tests::')) == expected,
                      'provider_startup_target_missing')
            names = names * 2
        required.update((crate, name) for name in names)
    for shard, names in by_shard.items():
        crate = shard.split(':')[1]
        actual.update((crate, name.split('::')[-1]) for name in names)
    check(required and required == actual, 'rust_declaration_mismatch')


def list_artifacts(tree, stage, *scope):
    """Pin the very executables that Cargo uses to produce each test list."""
    stage.mkdir()
    runner = [*PY, str(Path(__file__).resolve()), str(tree.cache), str(stage)]
    config = f'target.{bundle.native()}.runner=' + json.dumps(runner, ensure_ascii=False)
    text = tree.cargo('test', *scope, '--no-fail-fast', '--color', 'never',
                      '--config', config, FORMAT, '--', '--list')
    return artifacts(text), cargo_lists(text)


def register_targets(tree, ledger, owners, *, sdk=False, package=None):
    label = 'sdk' if sdk else 'rust'
    manifest = SDK if sdk else 'Cargo.toml'
    doc = tree.cargo('metadata', '--manifest-path', manifest, '--no-deps', '--format-version', '1')
    meta, = [decode(line) for line in doc.splitlines() if line.startswith('{')]
    scope = scope_args(sdk, package)
    expected, doctests = {}, {}
    for p in meta['packages']:
        if p['id'] not in meta['workspace_members'] or package and p['name'] != package:
            continue
        for target in p['targets']:
            kind, = target['kind']
            if target['doctest']:
                check(target['name'] not in doctests, 'duplicate_doc_target')
                doctests[target['name']] = p['name']
            check(kind in ('lib', 'bin', 'test', 'example', 'bench'), 'unreviewed_target_kind')
            key = (p['id'], kind, target['name'])
            expected[key] = (f"{label}:{p['name']}:{kind}:{target['name']}", p['manifest_path'], target['src_path'])
    check(expected, 'empty_workspace')
    targets = {shard for shard, _, _ in expected.values()}
    check(len(targets) == len(expected), 'duplicate_native_target')
    test_sources = {Path(path).relative_to(tree.root).as_posix(): shard
                    for (_, kind, _), (shard, _, path) in expected.items() if kind == 'test'}
    stage = tree.base / ('listed-' + label)
    rows, listings = list_artifacts(tree, stage, *scope, '--all-targets')
    pending, by_shard = [], {}
    for row in rows:
        if not row['profile']['test']:
            if row['target']['name'] == tree.interop.name:
                check(Path(row['manifest_path']) == tree.root / 'crates/paseo-relay/Cargo.toml',
                      'foreign_relay_fixture')
                pin(row['executable'], tree.interop, tree.cache)
            continue
        t = row['target']
        key = (row['package_id'], t['kind'][0], t['name'])
        check(key in expected, 'unexpected_cargo_target')
        shard, source, path = expected.pop(key)
        check(source == row['manifest_path'] and path == t['src_path'] and
              Path(path).is_relative_to(tree.root), 'target_source_mismatch')
        executable = Path(row['executable']).name
        check(executable in listings, 'missing_cargo_listing')
        names = listings.pop(executable)
        by_shard[shard] = names
        required_probe = ledger.selector and ledger.selector.startswith('scenario:') and key[1] == 'lib'
        if not (ledger.want(shard) or required_probe):
            take_pinned(stage, row['executable'], None)
            continue
        daemon = sdk and key[1:] == ('test', 'daemon')
        dest = tree.debug / 'daemon' if daemon else tree.base / 'tests' / shard
        take_pinned(stage, row['executable'], dest)
        if required_probe:
            continue
        pending.append((shard, dest, Path(source).parent, key[1], daemon, names))
    check(not expected, 'missing_cargo_target')
    check(not listings, 'extra_cargo_listing')
    check(not any(stage.iterdir()), 'extra_pinned_artifact')
    declarations, _ = rust_inventory(tree.root, tracked(tree.root))
    check_sources(declarations, by_shard, sdk=sdk, package=package, test_sources=test_sources)
    for args in pending:
        register_target(tree, ledger, owners, *args)
    require_registered(ledger, targets)
    if not sdk and package in (None, 'paseo-relay'):
        check(tree.interop.is_file(), 'missing_relay_fixture')
    return label, scope, doctests


def register_rust(tree, ledger, owners, *, sdk=False):
    register_docs(tree, ledger, *register_targets(tree, ledger, owners, sdk=sdk))


if __name__ == '__main__':
    if sys.argv[1:2] == ['--pi-integration']:
        from python_leaf import subreaper
        subreaper(True)
        os.execv(sys.argv[2], sys.argv[2:])
    if sys.argv[1:2] == ['--doc-output']:
        sys.exit(record_doc_output(*sys.argv[2:]))
    list_pinned(*sys.argv[1:])
