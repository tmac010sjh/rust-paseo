"""Check the original public host ls greeting separately from completed directories."""
from hashlib import sha256
import json
import unittest

from scripts.product_cases.extensions import cli_peer, profiles
import extension_lists
from scripts.product_cases.extensions import render_history


def expected_rejections():
    status = dict(type='status', payload=dict(status='server_info', protocolVersion=1, version='0.21.0'))
    message = ('CLI stopped before the host request. '
               'Update the managing daemon to use connected hosts (connectedHosts).')
    error = dict(error=dict(code='unsupported_capability', message=message))
    rows = []
    for name, args, stderr in (('default', [], 'Error: ' + message),
                               ('json', ['-o', 'json'], json.dumps(error, indent=2))):
        rows.append(dict(case_id=f'rp13l.extensions.host.ls.public-{name}.r1',
                         source=f'rp13b.extensions.cli.host.ls.render-{name}.r1',
                         args=['host', 'ls', *args], status_sha256=profiles.catalog.digest(status),
                         exit_code=1, trace=[], unchanged=True, assertion_ok=False,
                         stdout_sha256=sha256(b'').hexdigest(),
                         stderr_sha256=sha256((stderr + '\n').encode()).hexdigest()))
    return rows


def check_public_list(rows):
    if profiles.catalog.digest(rows) != profiles.catalog.digest(expected_rejections()):
        raise ValueError('wrong public host list refusals')


def completed_list(records):
    # HostSummary declaration order matters for stdout. The peer and regression
    # formatter must not be able to redefine the expected JSON together.
    hosts = []
    for row in records:
        rid = row['registrationId']
        hosts.append(dict(registrationId=rid, serverId=row['serverId'], label=row['label'],
                          source=dict(id='local', key=rid), metadata={}, enabled=row['enabled'],
                          status=row['status'], targetDescription='local fixture',
                          lastOnlineAt=None, nextRetryAt=None, error=None))
    manager = 'rp13l-server'
    directory = dict(self=dict(serverId=manager, label='manager'), hosts=hosts)
    frames = [
        dict(type='status', payload=dict(status='server_info', protocolVersion=1, version='0.21.0',
                                         serverId=manager, features=dict(connectedHosts=True))),
        dict(type='hosts.list.request', requestId='$request-1'),
        dict(type='hosts.list.response', payload=dict(requestId='$request-1', directory=directory)),
    ]
    trace = [dict(type=f['type'], sha256=profiles.catalog.digest(f)) for f in frames]
    stdout = (json.dumps(hosts, indent=2, ensure_ascii=False) + '\n').encode()
    return trace, sha256(stdout).hexdigest()


def check_list_renderings(controls, results, actions):
    """Relate the two public probes to separately checked 0.21.0 host actions."""
    check_public_list(controls)
    sources = [r['source'] for r in controls]
    cases = [c for c in render_history.list_cases() if c[0]['case_id'] in sources]
    rows = [r for r in results if r['case_id'] in sources]
    if [c[0]['case_id'] for c in cases] != sources or [r['case_id'] for r in rows] != sources:
        raise ValueError('incomplete public host list renderings')

    # The public server_info is fixed at 0.21.0, even during a two-version review.
    steps = ('default', 'json', 'dir-public', 'dir-public-owned', 'hello-public')
    ids = [f'rp13l.extensions.host.ls.{step}.v021.r1' for step in steps]
    linked = [r for r in actions if r['case_id'] in ids]
    if [r['case_id'] for r in linked] != ids:
        raise ValueError('misassigned host list actions')
    table, data, brief, owned, refused = linked
    original = refused['rust']
    if (len(original['trace']) != 2 or original['trace'][1]['sha256'] != controls[1]['status_sha256']
            or original['stderr'] != controls[1]['stderr_sha256']):
        raise ValueError('detached public host list handshake')

    # Node prints the public five-field rows even after adding directory.self.
    # A complete directory changes the JSON, while Rust's five table columns stay the same.
    _, _, _, records = render_history.fixture('host')
    frames, full_json = completed_list(records)
    short_json = cases[1][2][1]
    if any(r[side]['trace'][1:] != frames for r in (table, data) for side in ('node', 'rust')):
        raise ValueError('changed host list manager or directory')
    if (any(r['node']['stdout'] != short_json for r in (brief, owned))
            or table['node']['stdout'] == table['rust']['stdout']
            or any(data[side]['stdout'] != full_json for side in ('node', 'rust')) or full_json == short_json):
        raise ValueError('changed host list presentation')

    for control, (meta, _, outputs), row, action, passed in zip(
            controls, cases, rows, (table, data), (True, False), strict=True):
        rust = action['rust']
        expected = dict(meta, exit_code=0, stdout_sha256=rust['stdout'], stderr_sha256=sha256(b'').hexdigest(),
                        trace=['hosts.list.request', 'hosts.list.response'], unchanged=True, assertion_ok=passed)
        if (meta['args'] != control['args'] or type(rust['exit']) is not int or rust['exit'] != 0
                or rust['stderr'] != expected['stderr_sha256'] or (outputs[1] == rust['stdout']) != passed):
            raise ValueError('detached host list rendering')
        expected['evidence_sha256'] = extension_lists.digest(expected)
        if profiles.catalog.digest(row) != profiles.catalog.digest(expected):
            raise ValueError('wrong completed host list rendering')


class PublicList(unittest.TestCase):
    def test_both_reviews_require_each_format_before_rpc(self):
        rows = expected_rejections()
        incomplete = dict(missing=None, empty=[], partial=rows[:1], reversed=rows[::-1], duplicate=[rows[0]] * 2)
        for check in (cli_peer.check_list_rejections, check_public_list):
            check(rows)
            for change, bad in incomplete.items():
                with self.subTest(check=check.__name__, change=change), self.assertRaises(ValueError):
                    check(bad)
            for index, row in enumerate(rows):
                opposite = rows[1 - index]
                status = dict(status='server_info', protocolVersion=1, version='0.21.0', features={})
                for field, value in (
                    ('case_id', opposite['case_id']), ('source', opposite['source']), ('args', opposite['args']),
                    ('status_sha256', profiles.catalog.digest(dict(type='status', payload=status))),
                    ('stderr_sha256', opposite['stderr_sha256']), ('stdout_sha256', row['stderr_sha256']),
                    ('trace', ['hosts.list.request']), ('exit_code', True), ('unchanged', 1),
                    ('assertion_ok', True), ('extra', False),
                ):
                    changed = rows.copy()
                    changed[index] = dict(row, **{field: value})
                    with self.subTest(check=check.__name__, index=index, field=field), self.assertRaises(ValueError):
                        check(changed)
