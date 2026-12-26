"""Historical SDK compatibility must use the old package tree and observations."""
import copy

import run
from catalog import DOMAINS
from process import differences
from sdk import side
from verify_config import check_config_journeys
from verify_folder import check_folder
from verify_lists import check_lists
from verify_connections import check_connections
from verify_signals import NEGATIVE as SIGNAL_ERRORS, check_signals
from verify_browser import check_browser
from verify_schedule import NEGATIVE as SCHEDULE_ERRORS, check_schedule
from verify_workspace_title import check_workspace_title
from verify_workspace_watch import check_workspace_watch


def check_order(cases, rows, rejects):
    by_name = {r['scenario']: r['node'] for r in rows}
    for name, pos in [('round-trip', 0), ('inflight-pair', 1), ('concurrent-unicode', 1),
                      ('edit-release', 1)]:
        case = next(c for c in cases if c['scenario'] == name)
        bad = copy.deepcopy(by_name[name])
        sequence = bad['sequence']
        sequence[pos], sequence[pos + 1] = sequence[pos + 1], sequence[pos]
        rejects('same invalid order ' + name, differences, bad, bad, case)


def check_legacy_sdk(old, binary, oracle, current_oracle, rejects):
    subset = [dict(i, cases=probes) for i in old
              if (probes := [c for c in i['cases'] if c.get('driver') == 'sdk'])]
    cases = [c for i in subset for c in i['cases']]
    if (len(cases) != 137 or {i['domain'] for i in subset} != set(DOMAINS)
            or any(not i['behavior_id'].startswith('legacy:api:client:DaemonClientCore.') for i in subset)
            or any(not c['case_id'].endswith('.v0182.r1') or not c['related']
                   or not all(link == 'legacy:api:client:DaemonClientCore.ping' or
                              link.startswith(('legacy:ws:', 'legacy:config:', 'legacy:api:client:OwnedSubscription.'))
                              for link in c['related'])
                   for c in cases)):
        raise AssertionError('incomplete or cross-version historical SDK probes')
    rejects('historical SDK with new peer tree', side, cases, current_oracle)
    rejects('current WS link in old SDK', side, [dict(cases[0], related=['ws:session.in:ping'])], oracle)
    restart = [c for c in cases if c.get('journey') == 'config-restart']
    rejects('missing historical boot', side, [c for c in restart if c['boot'] == 1], oracle)
    defaults = next(c for c in cases if c['scenario'] == 'default-flags')
    if 'legacy:config:read:relay.enabled' not in defaults['related']:
        raise AssertionError('unlinked legacy daemon flag')
    rows = run.execute(subset, binary, oracle)
    report = run.summarize(subset, 'all', {}, rows, legacy=True, focused=True)
    if any(not r['node']['assertion_ok'] for r in rows):
        raise AssertionError('old SDK contract drift: ' + ', '.join(
            r['scenario'] for r in rows if not r['node']['assertion_ok']))
    negative = {'folder-rename-old', 'folder-delete-old', 'stale-write', 'deleted-file', 'reload-invalid-type',
                'connection-first-b1', 'connection-swap-a1', 'connection-rejoin-a1',
                'agents-bad-cursor', 'history-bad-cursor', 'title-missing', 'watch-bad-cursor', 'watch-missing'} | SIGNAL_ERRORS | SCHEDULE_ERRORS
    if ({r['scenario'] for r in rows if r['kind'] == 'rejection'} != negative
            or not any(r['rust']['success'] for r in rows)):
        raise AssertionError('missing real historical success or rejection')
    check_order(cases, rows, rejects)
    check_folder(old, rows, {}, rejects, legacy=True)
    check_lists(old, rows, oracle, rejects, legacy=True)
    check_connections(old, rows, oracle, rejects, legacy=True)
    check_signals(old, rows, oracle, rejects, legacy=True)
    check_browser(old, rows, oracle, rejects, legacy=True)
    check_schedule(old, rows, rejects, legacy=True)
    check_workspace_title(old, rows, rejects, legacy=True)
    check_workspace_watch(old, rows, rejects, legacy=True)
    check_config_journeys(old, rows, {}, rejects, legacy=True)
    by_name = {r['scenario']: r['node'] for r in rows}
    for layer in ('sdk', 'wire'):
        bad = copy.deepcopy(by_name['default-flags'])
        bad['defaults'][layer][0]['relay'] = 'missing'
        rejects('missing default flag ' + layer, differences, bad, bad, defaults)
    # Even a failed RPC cannot claim a session label unknown to this version.
    bad = dict(by_name['default-flags'], correlated=False, assertion_ok=False, success=False,
               sequence=['in:daemon.clients.list.request', 'out:daemon.clients.list.response'],
               defaults={'sdk': [], 'wire': []}, outcome='error')
    rejects('v021 session on v0182', differences, bad, bad, defaults)
    print(f'real 0.18.2 Node/Rust SDK: {report["matched"]}/{len(rows)} matched; six domains')
