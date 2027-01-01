"""Bind the populated CLI host journey to its public plan and both peers' exact observations."""
import json

from .profiles import LEGACY_VERSION, VERSION, catalog, run
import cli_host
import cli_list
from cli_config import encode, fingerprint
from process import result


# Ordered case IDs, arguments, owners, before/after states and retry semantics.
PLANS = {
    VERSION: 'fc7fe3a3cd0710a22d32b10bd1303384e588e3fba6586c4d811fb1185535cf79',
    LEGACY_VERSION: 'cea60a83131875763492739707cbbca9ea814b35be06169de0039f91f522ab82',
}


def cases(version):
    plan = [c for c in cli_list.list_cases(legacy=version == LEGACY_VERSION)
            if c['journey'] == cli_host.JOURNEY]
    if catalog.digest(plan) != PLANS.get(version):
        raise ValueError('unreviewed CLI host journey')
    return plan


def owner_hosts(state):
    hosts = cli_host.hosts(state)
    for host in hosts:
        host['source']['id'] = 'owner'
    return hosts


def rust_file(state):
    # Opening the directory migrates the source in memory only. The first update
    # persists SavedHost with connection immediately after serverId.
    if state in ('initial', 'empty'):
        return fingerprint(cli_host.contents(state)), state
    host, = owner_hosts(state)
    saved = dict(registrationId=host['registrationId'], serverId=host['serverId'], connection=cli_host.UNUSED)
    saved.update(host)
    raw = json.dumps([saved], ensure_ascii=False, separators=(',', ':')).encode()
    return fingerprint(raw), 'other'


def rust_streams(case):
    cmd = case['args'][3]
    if case['expect'] == 'invalid_metadata':
        value = case['args'][case['args'].index('--meta') + 1]
        reason = 'expected key=value' if cmd == 'add' else 'key must not be empty'
        message = (f"error: invalid value '{value}' for '--meta <META>': {reason}\n\n"
                   "For more information, try '--help'.\n")
        return 2, b'', message.encode()
    if case['expect'] == 'host_unknown':
        return 1, b'', encode(dict(error=dict(code='host_unknown', message='Unknown host registration')))
    hosts = owner_hosts(case['before'] if cmd == 'rm' else case['after'])
    return 0, encode(hosts if cmd == 'ls' else hosts[0]), b''


def expected_rows(version):
    rows = []
    for case in cases(version):
        common = cli_list.expected(case)
        node = dict(common, assertion_ok=True, success=common['exit_code'] == 0)
        before, initial = rust_file(case['before'])
        after, final = rust_file(case['after'])
        code, out, err = rust_streams(case)
        # Every Rust step fails the public client-file assertion, even with exit 0.
        rust = dict(common, before_sha256=before, before_value=initial, disk_sha256=after, disk_value=final,
                    exit_code=code, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                    client_before='absent', client_after='absent', client_change='same',
                    assertion_ok=False, success=False)
        rows.append(result(case, node, rust))
    return rows


def checked_rows(version, dual):
    snapshot = run.LEGACY_SHA256 if version == LEGACY_VERSION else run.SNAPSHOT_SHA256
    if (dual.get('upstream_version') != version or dual.get('snapshot_sha256') != snapshot
            or type(dual.get('case_count')) is not int or dual['case_count'] != len(dual['results'])):
        raise ValueError('wrong CLI host execution set')
    # Public results are grouped by command. Restore invocation order without
    # mutating the public report or collapsing duplicate steps.
    rows = [r for r in dual['results'] if r.get('journey') == cli_host.JOURNEY]
    if any(type(r.get('step')) is not int for r in rows):
        raise ValueError('invalid CLI host step')
    rows.sort(key=lambda r: r['step'])
    for row, expected in zip(rows, expected_rows(version), strict=True):
        if catalog.digest(row) != catalog.digest(expected):
            raise ValueError('unreviewed CLI host evidence: ' + expected['case_id'])
    cli_list.check_list_history(cases(version), rows)
    return rows
