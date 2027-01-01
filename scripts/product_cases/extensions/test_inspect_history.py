"""Review closed-agent CLI reads across two ready daemon boots, including known differences."""
import json

from scripts.product_cases.extensions import profiles
from cli_config import encode, fingerprint
import restart_inspect


def rust_receipt(case):
    # The exact internal ID currently returns a record. The later prefix is refused.
    internal = case['scenario'] == 'restart-internal'
    target = dict(case, expect='f000006') if internal else case
    code, out, err = restart_inspect.streams(target)
    fields = []
    if out:
        # Rebuild the ordered CLI bytes from the seeded record and Rust's
        # provider_modes, agent_snapshot and inspect_summary projections.
        data = json.loads(out)
        data.update(Thinking='auto', Mode='auto', AvailableModes=[
            dict(id='auto', label='Default Permissions'),
            dict(id='auto-review', label='Auto-review'),
            dict(id='full-access', label='Full Access'),
        ])
        data['Capabilities'].update(Streaming=True, DynamicModes=True)
        out = encode(data)
        fields = ['unexpected-output'] if internal else ['Thinking', 'Mode', 'Capabilities', 'AvailableModes']
    elif case['scenario'] == 'restart-blank':
        err = encode(dict(error=dict(code='INVALID_REQUEST', message='Agent identifier cannot be empty')))

    # Rust never creates cli-client-id in this journey. Even a zero exit
    # therefore fails the public Node assertion and cannot prove parity.
    receipt = dict(exit_code=code, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                   cwd_substituted=bool(out), inspect_mismatches=fields,
                   client_before='absent', client_after='absent', client_change='same',
                   records_unchanged=True, registries_unchanged=True, config_unchanged=True,
                   cwd_unchanged=True, fallback_unchanged=True, assertion_ok=False, success=False)
    if case['step'] in (1, 7):
        receipt['record_boot'] = 'same'
    if case['step'] in (6, 15):
        receipt['shutdown_unchanged'] = True
    return receipt


def check_inspect_history(cases, dual):
    rows = [r for r in dual['results'] if r['driver'] == 'cli-inspect']
    if not cases and not rows and dual.get('suite') == 'subset':
        return
    run = profiles.run
    version = dual['upstream_version']
    legacy = version == profiles.LEGACY_VERSION
    if (version not in (profiles.VERSION, profiles.LEGACY_VERSION)
            or dual['snapshot_sha256'] != (run.LEGACY_SHA256 if legacy else run.SNAPSHOT_SHA256)):
        raise ValueError('wrong inspect profile')
    restart_inspect.check_batch(cases, legacy)
    checked = run.dispatch.checked_batch(cases, rows)
    for case, row in zip(cases, checked, strict=True):
        delta = run.differences(row['node'], row['rust'], case)
        if (row['node']['assertion_ok'] is not True or not delta or row['differences'] != delta
                or row['status'] != 'different' or run.digest(row['rust']) != run.digest(rust_receipt(case))):
            raise ValueError('unreviewed restart-inspect evidence: ' + case['case_id'])
