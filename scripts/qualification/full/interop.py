"""Plan individual Node interop checks from source and the reviewed CLI corpus."""
from collections import Counter
import re

from ledger import Evidence
from runtime import SmokeError, check, decode

ENTRY = 'tests/e2e_node_compat.mjs'
ARGUMENTS = {'oracle': ['--oracle'], 'differential': ['--oracle', '--rust-cli', '{cli}'],
             'daemon': ['--daemon-smoke', '{daemon}'], 'default': []}
INTEGRATION_SCOPES = {'default': 'offline-provider-full-lifecycle', 'daemon': 'daemon-smoke'}
PENDING = ['node-client-to-rust-daemon', 'node-cli-to-rust-daemon', 'rust-cli-to-node-daemon']
DIRECTIONS = [*PENDING, 'node-client-protected-relay']
VERSION = '0.18.2'
EXIT_REASONS = {'ASSERTION_FAILED': 'interop_check_failed', 'OPERATION_TIMEOUT': 'interop_operation_timeout',
                'STATE_TIMEOUT': 'interop_state_timeout', 'MISSING_RUST_BINARY': 'interop_missing_binary',
                'BASELINE_MISMATCH': 'interop_baseline_mismatch'}


def require_modes(variants, checks):
    # A digest of the matrix alone could approve a missing mode or a command
    # that updates the golden corpus instead of comparing against it.
    check(isinstance(variants, list) and len(variants) == len(ARGUMENTS) and checks.keys() == ARGUMENTS.keys()
          and all(variants.count(dict(id=name, args=args, proof='interop')) == 1
                  for name, args in ARGUMENTS.items()), 'missing_interop_mode')
    check(all(isinstance(ids, list) and ids and all(isinstance(key, str) and key for key in ids)
              and len(ids) == len(set(ids)) for ids in checks.values()), 'unreviewed_interop_checks')


def declared(root):
    source = (root / ENTRY).read_text()
    helpers = root / 'tests/node_compat'
    golden = decode((root / 'tests/fixtures/node_compat/cli-golden.json').read_bytes())
    vectors = re.findall(r"^    \['([a-z0-9-]+)', \[", source, re.M)
    check(golden['baselineVersion'] == VERSION and vectors
          and vectors == [v['id'] for v in golden['vectors']], 'interop_golden_drift')

    def literals(code):
        ids = re.findall(r"check\(report, '([a-z0-9.-]+)'", code)
        check(ids and len(ids) == code.count('check(report,'), 'unknown_interop_declaration')
        return ids

    def prefixed(code, prefix):
        suffixes = re.findall(r'check\(report, .\$\{prefix\}\.([a-z0-9-]+).,', code)
        check(suffixes and len(suffixes) == code.count('check(report,'), 'unknown_interop_prefix')
        return [prefix + '.' + suffix for suffix in suffixes]

    sdk, cli = (helpers / 'integration.mjs').read_text().split('export async function exerciseLiveCli(')
    client, main = source.split('export function cliVectors(')
    check(main.count('check(report,') == 5 and main.count("check(report, 'reference.packages'") == 3
          and main.count("check(report, 'rust-binaries.available'") == 1, 'interop_modes_drift')
    reference = ['reference.packages']
    oracle = reference + literals(client) + ['node-cli.' + name for name in vectors]
    differential = oracle + ['rust-cli.' + name for name in vectors]
    full = (differential + ['rust-binaries.available'] + prefixed(sdk, 'node-sdk-to-rust')
            + prefixed(cli, 'node-cli-to-rust') + prefixed(cli, 'rust-cli-to-node')
            + literals((helpers / 'relay.mjs').read_text()))
    return {'default': full, 'differential': differential, 'oracle': oracle,
            'daemon': reference + literals((helpers / 'daemon.mjs').read_text())}


def valid_event(row):
    fields = {'id', 'status', 'durationMs'}
    if not (isinstance(row['id'], str) and type(row['durationMs']) is int and row['durationMs'] >= 0):
        return False
    if row['status'] == 'passed':
        return row.keys() == fields
    return (row['status'] == 'failed' and isinstance(row['code'], str) and
            row.keys() <= fields | {'code', 'deadline', 'assertion'})


def complete(data, variant):
    # A non-integration run leaves the three live directions pending by
    # design. Never allow that receipt to stand in for full integration.
    fields = {'schemaVersion', 'baselineVersion', 'referenceVersions', 'mode', 'status',
              'checks', 'summary', 'fullInterop', 'pending', 'metrics'}
    if data['status'] != 'passed' or data['summary']['failed']:
        return False
    if variant == 'default':
        return (data.keys() == fields | {'scope', 'directions', 'adapters', 'excluded'} and
                data['fullInterop'] is True and data['pending'] == [] and
                data['directions'] == dict.fromkeys(DIRECTIONS, 'passed'))
    if data['fullInterop'] is not False or data['pending'] != PENDING:
        return False
    if variant == 'daemon':
        return (data.keys() == fields | {'scope', 'compatibilityGaps', 'daemonVersion', 'adapters'} and
                data['compatibilityGaps'] == [])
    return data.keys() == fields


def observed(code, output, variant, expected):
    try:
        data = decode(output)
        checks = data['checks']
        if not isinstance(checks, list) or not all(valid_event(row) for row in checks):
            return Evidence(code, 0, [], 'interop_report_invalid')
        rows = [(row['id'], row['status']) for row in checks]
        passed, failed = (data['summary'][key] for key in ('passed', 'failed'))
        valid = (data['summary'].keys() == {'passed', 'failed'}
                 and all(type(n) is int and n >= 0 for n in (passed, failed))
                 and Counter(state for _, state in rows) == Counter(passed=passed, failed=failed))
        if not valid:
            return Evidence(code, 0, [], 'interop_summary_mismatch')
        # Both integrations report "integration" and start with the same
        # reference check. Bind even partial results before preserving passes.
        if variant in INTEGRATION_SCOPES:
            # Daemon smoke sets its scope just after loading the reference.
            early = (variant == 'daemon' and code and 'scope' not in data
                     and rows == [('reference.packages', 'failed')])
            matches = data['mode'] == 'integration' and (early or data.get('scope') == INTEGRATION_SCOPES[variant])
        else:
            matches = variant in ARGUMENTS and data['mode'] == variant and 'scope' not in data
        if not matches:
            return Evidence(code, 0, [], 'interop_mode_mismatch')
        trusted = (type(data['schemaVersion']) is int and data['schemaVersion'] == 1 and
                   data['baselineVersion'] == VERSION and
                   data.get('referenceVersions') == dict.fromkeys(('cli', 'client', 'protocol'), VERSION))
        if code:
            # A failed job bypasses complete-set reconciliation. Its events
            # may include cleanup after a failure, but must belong to this run.
            seen = {key for key, _ in rows}
            if data['status'] != 'failed' or len(seen) != len(rows) or not seen.issubset(expected):
                return Evidence(code, 0, [], 'interop_partial_mismatch')
            # Preserve earlier successes on a real failure. Never copy error
            # text, assertion values, or arbitrary third-party codes.
            failure = next((row['code'] for row in checks if row['status'] == 'failed'), None)
            error = EXIT_REASONS.get(failure, 'scenario_exit')
            if trusted or not passed:
                return Evidence(code, passed + failed, rows, error)
        if not trusted or not complete(data, variant):
            return Evidence(code, passed + failed, rows, pass_rejection='interop_incomplete')
        return Evidence(code, passed + failed, rows)
    except (KeyError, TypeError, ValueError, RecursionError, SmokeError):
        return Evidence(code, 0, [], 'interop_report_invalid')
