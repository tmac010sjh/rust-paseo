"""Plan individual Node interop checks from source and the reviewed CLI corpus."""
from collections import Counter
import re

from ledger import Evidence
from runtime import check, decode

ENTRY = 'tests/e2e_node_compat.mjs'
DIRECTIONS = {'node-client-to-rust-daemon', 'node-cli-to-rust-daemon',
              'rust-cli-to-node-daemon', 'node-client-protected-relay'}


def declared(root):
    source = (root / ENTRY).read_text()
    helpers = root / 'tests/node_compat'
    golden = decode((root / 'tests/fixtures/node_compat/cli-golden.json').read_bytes())
    vectors = re.findall(r"^    \['([a-z0-9-]+)', \[", source, re.M)
    check(golden['baselineVersion'] == '0.18.2' and vectors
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


def observed(code, output, variant):
    try:
        data = decode(output)
        rows = [(row['id'], row['status']) for row in data['checks']]
        passed, failed = (data['summary'][key] for key in ('passed', 'failed'))
        valid = (all(type(n) is int and n >= 0 for n in (passed, failed))
                 and all(isinstance(name, str) and isinstance(state, str) for name, state in rows)
                 and Counter(state for _, state in rows) == Counter(passed=passed, failed=failed))
        if not valid:
            return Evidence(code, 0, [], 'interop_summary_mismatch')
        mode = {'default': 'integration', 'daemon': 'integration',
                'differential': 'differential', 'oracle': 'oracle'}[variant]
        valid = (data['baselineVersion'] == '0.18.2' and data['mode'] == mode and data['status'] == 'passed'
                 and not data.get('error') and not data.get('compatibilityGaps') and not data.get('skipped'))
        if variant == 'default':
            valid &= (data['fullInterop'] is True and data['pending'] == []
                      and data['directions'] == dict.fromkeys(DIRECTIONS, 'passed'))
        elif variant == 'daemon':
            valid &= data.get('scope') == 'daemon-smoke' and data.get('compatibilityGaps') == []
        error = 'scenario_exit' if code else '' if valid else 'interop_incomplete'
        return Evidence(code, passed + failed, rows, error)
    except (KeyError, TypeError, ValueError):
        return Evidence(code, 0, [], 'interop_report_invalid')
