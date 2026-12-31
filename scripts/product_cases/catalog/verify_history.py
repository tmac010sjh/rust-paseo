"""Check both historical inventories and the real send CLI boundary in isolation."""
import copy
import json

import prompt_file
import restart_inspect
from verify_inspect import check_inspect
import regressions
import run
from catalog import validate_plan
from oracle import CATALOG, LEGACY_VERSION, VERSION
from process import differences, result


def check_sources(plan, rejects, legacy):
    spec = json.loads((CATALOG / 'history.json').read_bytes())
    files = regressions.sources()
    prefix = 'legacy:' if legacy else ''
    history = [i for i in plan if i['behavior_id'].startswith(prefix + 'history:')]
    if (len(history) != 39 or sum(len(i['unimplemented']) for i in history) != 42
            or {i['source'] for i in history} != files.keys()):
        raise AssertionError('missing historical obligation')
    index = {i['behavior_id']: i for i in plan}
    reserved = {value for item in history for value in item['pending_case_ids'].values()}
    if (len(reserved) != 42 or any(not name.endswith('.v0182.r1' if legacy else '.v021.r1')
                                   for name in reserved)
            or not reserved.isdisjoint(c['case_id'] for i in plan for c in i['cases'])):
        raise AssertionError('overlapping or unversioned replay IDs')

    def compile_history(data, sources):
        regressions.history_plan(data, sources, index, legacy=legacy)

    first = next(iter(files))
    missing = files.copy()
    missing.pop(first)
    rejects('missing PRD', compile_history, spec, missing)
    rejects('new PRD', compile_history, spec, dict(files, **{'bug-20000101-111111.md': '0' * 64}))
    rejects('changed PRD', compile_history, spec, dict(files, **{first: '0' * 64}))
    rejects('missing PRD pin', compile_history, dict(spec, sources_sha256=missing), files)
    for label in ('duplicate', 'domain', 'command', 'no steps', 'duplicate step', 'version'):
        data = copy.deepcopy(spec)
        entry = data['regressions'][0]
        if label == 'duplicate':
            data['regressions'].append(entry)
        elif label == 'domain':
            entry[1] = 'transport'
        elif label == 'command':
            entry[2] = 'unknown-command'
        elif label == 'no steps':
            del entry[3:]
        elif label == 'duplicate step':
            entry.append(entry[-1])
        else:
            data['versions'].reverse()
        rejects('historical ' + label, compile_history, data, files)

    bug = index[prefix + prompt_file.BUG]
    restart = index[prefix + restart_inspect.BUG]
    if (bug['anchor'] != prefix + 'cli:send' or len(bug['cases']) != 8
            or len(restart['cases']) != 15 or sum(len(i['cases']) for i in history) != 23):
        raise AssertionError('wrong prompt-file association')
    original = [i for i in plan if not i['behavior_id'].startswith(prefix + 'history:')]
    for link in (prefix + 'cli:send', *bug['cases'][0]['related'][1:],
                 prefix + 'cli:agent.inspect', prefix + 'api:client:DaemonClientCore.fetchAgent',
                 prefix + 'ws:session.out:fetch_agent_response'):
        damaged = [i for i in original if i['behavior_id'] != link]
        rejects('missing history association ' + link, lambda: regressions.attach_history(damaged, legacy=legacy))
    snapshot = json.loads((CATALOG / ('legacy/snapshot.json' if legacy else 'snapshot.json')).read_bytes())
    for field, value in [('anchor', prefix + 'cli:logs'), ('unimplemented', []), ('pending_case_ids', {})]:
        changed = [dict(i, **{field: value}) if i is bug else i for i in plan]
        rejects('changed historical ' + field, validate_plan, changed, snapshot)
    send_only = [dict(i, cases=[]) if i is restart else i for i in history]
    return send_only, bug['cases'], restart


def check_history(plan, binary, oracle, rejects, *, legacy=False):
    history, batch, restart = check_sources(plan, rejects, legacy)
    check_inspect(restart, binary, oracle, rejects, legacy)
    rejects('mixed send versions', prompt_file.check_batch, batch, not legacy)
    rejects('wrong installation', prompt_file.check_version, oracle[1], not legacy)
    rejects('missing send step', prompt_file.check_batch, batch[:-1], legacy)
    for field, value in [('args', ['send']), ('length', 16384), ('step', True),
                         ('related', []), ('mode', 'queue'), ('receipt', 'rejected')]:
        changed = [dict(batch[0], **{field: value}), *batch[1:]]
        rejects('changed prompt-file ' + field, prompt_file.check_batch, changed, legacy)

    def report(rows):
        return run.summarize(history, 'all', {}, rows, legacy=legacy, focused=True)

    rows = run.execute(history, binary, oracle)
    summary = report(rows)
    if (summary['unimplemented_count'] != 42 or len(summary['unimplemented']) != 39
            or any(not i.get('anchor') or not i.get('source')
                   or list(i['pending_case_ids']) != i['unimplemented'] for i in summary['unimplemented'])
            or sum(r['node']['success'] for r in rows) != 7
            or any(not r['node']['assertion_ok'] or r['node']['sent_bytes'] != size
                   for r, size in zip(rows, (16383, 16384, 16385, 16385, 32768, 32768, 16385, 16385), strict=True))
            or rows[6]['kind'] != 'rejection'):
        raise AssertionError('historical send CLI or coverage drift')
    rejects('missing execution', report, rows[:-1])
    rejects('duplicate execution', report, [rows[0], *rows[:-1]])
    rejects('unlinked send', report, [dict(rows[0], related=[]), *rows[1:]])

    case, observed = batch[2], rows[2]['node']
    for field, value in [('text_sha256', '0' * 64), ('sent_bytes', 16384), ('closed', 1),
                         ('sequence', [prompt_file.LOOKUP, prompt_file.SEND]), ('receipt_sha256', None),
                         ('valid_ids', False), ('unchanged', False), ('client_before', 'absent'),
                         ('hello_sha256', 'f' * 64), ('request_sha256', 'e' * 64), ('exit_code', False),
                         ('stdout_sha256', 'a' * 64), ('stderr_sha256', 'b' * 64)]:
        wrong = dict(observed, **{field: value})
        rejects('false send success ' + field, differences, wrong, wrong, case)
    # Matching bad data must still fail, including a state break on a failed step.
    wrong = dict(observed, sent_bytes=16384, assertion_ok=False, success=False)
    for change in ('created', 'removed'):
        impossible = dict(wrong, client_change=change)
        rejects('impossible failed send ' + change, differences, impossible, impossible, case)
    if differences(wrong, wrong, case) != ['node.assertion', 'rust.assertion']:
        raise AssertionError('shortened prompt counted as a match')
    changed = rows.copy()
    changed[2] = result(case, dict(wrong, client_before='absent', client_change='created'), rows[2]['rust'])
    rejects('broken client history after a difference', report, changed)
    failed = [result(c, r['node'], dict(r['node'], unchanged=False, assertion_ok=False, success=False))
              if r['kind'] == 'positive' else result(c, r['node'], r['node'])
              for c, r in zip(batch, rows, strict=True)]
    if 'agents' not in report(failed)['no_dual_success']:
        raise AssertionError('send refusal counted as successful action')
    print(f'real {LEGACY_VERSION if legacy else VERSION} CLI prompt file: {summary["matched"]}/8 matched, '
          f'{len(history)} incident sources and {summary["unimplemented_count"]} open replays checked',
          flush=True)
