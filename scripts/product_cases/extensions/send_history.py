"""Validate the public full-UUID send journey without re-running or relabelling it."""
from . import action_peer
from .profiles import LEGACY_VERSION, VERSION, catalog, run
from cli_config import encode, fingerprint
from process import result
import prompt_file as prompt


# Binds both versions' ordered case IDs, ownership, argv, file sizes, modes and receipts.
PLANS = {
    VERSION: '23d79b69393c4ccfd661cb0dd6e83aed16bd669d2cc88f1cff45bb3ab216cf91',
    LEGACY_VERSION: '435e433551e6f1e0fc1c2b2f43d0197acdf7836fbd5a6187fd73566a5ff8dc3c',
}


def rust_streams(case):
    fields = prompt.receipt(case)
    if not fields['accepted']:
        return b'', encode(dict(error=dict(code='DAEMON_REQUEST_FAILED', message=fields['error'])))
    data = dict(agentId=prompt.AGENT[:7], status=case['receipt'],
                message=fields.get('guidance', 'Message sent, not waiting for completion'))
    if 'activeTurnBehavior' in fields:
        data['activeTurnBehavior'] = fields['activeTurnBehavior']
    return encode(data), b''


def expected_rows(version):
    cases = list(prompt.cases(version == LEGACY_VERSION))
    if catalog.digest(cases) != PLANS.get(version):
        raise ValueError('unreviewed prompt-file plan')
    rows = []
    for case in cases:
        common = prompt.expected(case)
        node = dict(common, assertion_ok=True, success=case['receipt'] != 'rejected')
        # The public peer normalizes the process-bound send ID after the lookup.
        request = dict(type=prompt.SEND, agentId=prompt.AGENT, requestId='cli-$pid-2',
                       messageId='$message', text=prompt.prompt(case).decode())
        if case['mode']:
            request['activeTurnBehavior'] = case['mode']
        out, err = rust_streams(case)
        # valid_ids is the public Node identity predicate, not an RPC success flag.
        rust = dict(common, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                    hello_sha256=catalog.digest(action_peer.hello(version, 'rust')),
                    request_sha256=catalog.digest(request), sequence=[prompt.LOOKUP, prompt.SEND],
                    client_before='absent', client_after='absent', client_change='same',
                    valid_ids=False, assertion_ok=False, success=False)
        rows.append(result(case, node, rust))
    return rows


def checked_rows(version, dual):
    snapshot = run.LEGACY_SHA256 if version == LEGACY_VERSION else run.SNAPSHOT_SHA256
    if dual.get('upstream_version') != version or dual.get('snapshot_sha256') != snapshot:
        raise ValueError('wrong prompt-file profile')
    rows = [r for r in dual['results'] if r['driver'] == 'cli-send']
    for row, expected in zip(rows, expected_rows(version), strict=True):
        if catalog.digest(row) != catalog.digest(expected):
            raise ValueError('unreviewed prompt-file evidence: ' + expected['case_id'])
    return rows


def blocked(version, dual):
    return any(row['differences'] for row in checked_rows(version, dual))
