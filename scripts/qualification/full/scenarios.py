"""Offline entry points. Each reviewed argument vector is one independent journey."""
from functools import partial
from pathlib import Path
import re
import tempfile

import host_operator
import interop
import line_cases
import matrices
import provider_evidence
import web_evidence
from discover import FULL, signature
from ledger import Evidence
from runner import unsupported_output
from runtime import PY, SmokeError, bundle, check, decode


ADAPTED = {'async_lifetime', 'io_recovery', 'peer_turns', 'tui', 'tui_resize', 'metrics_contract',
           'completions', 'shell_context'}
SHELL_DRIVERS = {'scripts/completions/verify.py', 'scripts/shell_context/verify.py'}


def positive(value):
    return type(value) is int and value > 0 or isinstance(value, (list, dict)) and bool(value)


def completed(data):
    if not isinstance(data, dict) or not data:
        return False
    for field in ('ok', 'compatible', 'verification_complete', 'verificationComplete',
                  'differential_equal', 'probeCompleted'):
        if field in data and data[field] is not True:
            return False
    if 'passed' in data and data['passed'] is not True and not positive(data['passed']):
        return False
    if any(data.get(k) for k in ('failure', 'failed', 'skipped', 'unsupported')):
        return False
    for field in ('status', 'verdict'):
        if str(data.get(field, '')).lower() in ('unsupported', 'skipped', 'failed', 'partial',
                                                  'deviation', 'mismatch', 'error', 'timeout', 'incomplete'):
            return False
    for key in ('cases', 'comparisons', 'tests', 'checks', 'total', 'executed'):
        if key in data and not positive(data[key]):
            return False
    counts = [data[k] for k in ('total', 'executed', 'passed') if type(data.get(k)) is int]
    return len(set(counts)) <= 1


def summary(text):
    try:
        return decode(text)
    except ValueError:
        # Some drivers print progress before their final single-line JSON summary.
        return decode(text.splitlines()[-1])


def failure_reason(code, output):
    # Only expose a fixed reason. The original JSON can contain private fields.
    text = output.decode(errors='replace').strip()
    if re.search(r'(?im)^ *(?:unsupported|not supported)(?:$|[ :])', text):
        return 'scenario_unsupported'
    try:
        data = summary(text)
    except (ValueError, IndexError):
        data = None
    if isinstance(data, dict):
        states = {str(data.get(k, '')).lower() for k in ('status', 'verdict')}
        if 'unsupported' in states or data.get('unsupported'):
            return 'scenario_unsupported'
        if 'partial' in states or 'incomplete' in states:
            return 'scenario_partial'
        if data.get('compatible') is False or states & {'mismatch', 'deviation'}:
            return 'scenario_incompatible'
        if data.get('ok') is False or data.get('passed') is False or 'failed' in states:
            return 'scenario_failed'
    return 'scenario_exit' if code else 'scenario_evidence_missing'


def proof(output, expected):
    text = output.decode().strip()
    if not text or re.search(r"(?im)^[ ]*(?:skip(?:ped)?|unsupported|not supported)(?:$|[ :])", text):
        return False
    data = summary(text)
    if not completed(data):
        return False
    if expected == 'read-only':
        return (data['only_read_requests'] is True and data['source_home_modified'] is False
                and data['json']['latest_items_match'] is True and len(data['pages']) >= 2)
    if expected == 'sdk':
        return data.get('compatible') is True or data.get('passed') is True
    if expected == 'sdk-file':
        return data.get('compatible') is True and data.get('comparisons') == 7
    if expected == 'sdk-workspace':
        return data.get('identityVerified') is True and data['openProject']['compatible'] is True
    if expected == 'history':
        return (data.get('passed') is True or data.get('ok') is True or
                data.get('differential_equal') is True and bool(data.get('results')))
    if expected.startswith('positive:'):
        return positive(data.get(expected[9:]))
    key, literal = expected.split('=', 1)
    value = decode(literal)
    return type(data.get(key)) is type(value) and data[key] == value


def execute(tree, path, spec):
    processes = []

    def run(command, **kwargs):
        result = tree.run(command, capture=True, capture_stderr=True, **kwargs)
        processes.append(result)
        return result

    # Only the driver's stdout proves success. A declaration on either
    # stream of any participating process can invalidate that success.
    evidence = driver_evidence(tree, path, spec, run)
    for result in processes:
        evidence = evidence.with_process(result)
        if not evidence.rows and evidence.error not in ('scenario_evidence_missing', 'web_result_invalid'):
            # A rejected receipt has no successes to revoke. A second parse
            # of malformed output must not discard the original exit code.
            continue
        if unsupported_output(result.stdout) or unsupported_output(result.stderr):
            if any(state == 'passed' for _, state in evidence.rows):
                evidence.pass_rejection = 'scenario_unsupported'
            elif evidence.error in ('scenario_evidence_missing', 'web_result_invalid'):
                evidence.error = 'scenario_unsupported'
    return evidence


def driver_evidence(tree, path, spec, run):
    name = spec['id']
    source = Path(path)
    with tempfile.TemporaryDirectory(dir=tree.base) as directory:
        output = Path(directory) / 'result.json'
        values = dict(debug=tree.debug, cli=tree.binary, daemon=tree.daemon, output=output, release=tree.target / 'release',
                      examples=tree.debug / 'examples', upstream=tree.current / '@getpaseo',
                      playwright=tree.tools / 'playwright/index.mjs', pi=tree.tools / '.bin/pi')
        if any('{digest}' in arg for arg in spec['args']):
            values['digest'] = bundle.sha256(tree.binary)
        args = [arg.format(**values) for arg in spec['args']]
        extra = {}
        shells = path in SHELL_DRIVERS
        if shells:
            extra['PATH'] = f"{tree.shells}:{tree.env['PATH']}"
        if path == 'scripts/cutover_live.py':
            extra['TMPDIR'] = '/tmp'
        if path in ('tests/rp-3i-node-catalog.mjs', 'tests/rp-3g-node-oracle.mjs'):
            target = tree.base / 'wt-merge-integration-main'
            if not target.exists():
                target.symlink_to(tree.target)
            extra.update(CARGO_TARGET_DIR=str(target), RP3I_NATIVE_CATALOG=str(int(name != 'basic')),
                         RP3I_SNAPSHOT_CATALOG=str(int(name == 'snapshot')))
        if '{playwright}' in spec['args']:
            extra.update(tree.browser())
        if path == 'scripts/cli_offline_oracle.mjs':
            projection = run([values['examples'] / 'oracle_projection'])
            if projection.returncode or projection.errors:
                return Evidence(projection.returncode, 0, [], 'projection_failed')
            output.write_bytes(projection.stdout)
        if path in (host_operator.DELIVERY, host_operator.PROBE):
            command = ['node', host_operator.STAGE / source.name]
        elif path == 'scripts/lifecycle_runtime_oracle.mjs':
            command = [*PY, FULL / 'lifecycle_peer.py', path]
        elif source.parent.name in ADAPTED or spec['proof'] == 'read-only':
            command = [*PY, FULL / 'adapt.py', path, tree.debug, tree.base / 'tests']
        else:
            command = [*PY, path] if source.suffix == '.py' else ['node', path]
        if path == 'scripts/rp-3h-task-progress-repro.py':
            extra.update(tree.rust_env())
        if path == 'scripts/release_notices/verify.py':
            extra['CARGO_HOME'] = tree.rust_env()['CARGO_HOME']
        digest = None
        if path == matrices.IO:
            digest = bundle.sha256(tree.base / 'tests/rust:paseo-storage:lib:paseo_storage')
        if path in provider_evidence.TURNS:
            return provider_evidence.execute(tree, path, [*command, *args], output, run)
        if spec['proof'] == 'web-result':
            return web_evidence.execute(tree, path, [*command, *args], extra, run)
        result = run([*command, *args], extra=extra, seconds=1800)
        if spec['proof'] == 'named-lines':
            evidence = line_cases.observed(path, name, result.returncode, result.stdout)
            if shells:
                missing = [s for s in ('bash', 'zsh', 'fish') if not (tree.shells / s).is_file()]
                if missing:
                    evidence.error = 'missing_shell_' + '_'.join(missing)
            return evidence
        if spec['proof'] == 'matrix':
            return matrices.observed(path, result.returncode, result.stdout, tree.sha, digest)
        if path == interop.ENTRY:
            return interop.observed(result.returncode, result.stdout, name, spec['case_ids'])
        if spec['proof'] == 'sdk-trace':
            if result.returncode:
                return Evidence(result.returncode, 0, [], 'scenario_exit')
            # Require one JSON object. In particular, no fallback to the last
            # line, and no Python equality between booleans and integers.
            try:
                matches = signature(decode(result.stdout)) == spec['trace_sha256']
            except (ValueError, RecursionError, SmokeError):
                matches = False
            if not matches:
                return Evidence(0, 0, [], 'sdk_trace_mismatch')
            return Evidence(0, 1, [(name, 'passed')])
        try:
            if spec['proof'] == 'host-operator':
                passed = result.returncode == 0 and host_operator.proof(name, result.stdout)
            else:
                passed = result.returncode == 0 and proof(result.stdout, spec['proof'])
            if passed and path == 'scripts/metrics_contract/verify.py':
                data = decode(result.stdout)
                passed = (data.get('daemon_starts') == 2 and data.get('auth_denials') == 12 and
                          data.get('restart_reset') is True and positive(data.get('offline_tests')) and
                          positive(data.get('windows')))
        except (ValueError, KeyError, TypeError, IndexError):
            passed = False
        if not passed:
            error = failure_reason(result.returncode, result.stdout)
            return Evidence(result.returncode, 0, [], error)
        return Evidence(result.returncode, 1, [(name, 'passed')])


def register_scenarios(tree, ledger, scenarios):
    for path, matrix in scenarios.items():
        checks = interop.declared(tree.root) if path == interop.ENTRY else {}
        for spec in matrix:
            name = spec['id']
            check(re.fullmatch('[a-z0-9_-]+', name) and spec['proof'], 'bad_scenario')
            shard = 'scenario:' + path + ':' + name
            if checks:
                spec = dict(spec, case_ids=checks[name])
            ids = spec.get('case_ids', [name])
            if ledger.want(shard) and '{playwright}' in spec['args'] and tree.browser_env is None:
                try:
                    tree.prepare_browser()
                except Exception:
                    # Each browser journey reports its own missing dependency.
                    tree.browser_env = {}
            ledger.add(shard, ids, partial(execute, tree, path, spec))
