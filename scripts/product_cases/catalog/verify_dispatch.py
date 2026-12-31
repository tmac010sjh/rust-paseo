"""Break ownership and evidence accounting without synthesizing a successful peer."""
from collections import Counter

import dispatch
import run


def check_dispatch(plan, rejects):
    legacy = dispatch.validate(plan, executing=True)
    suffix = '.v0182.r1' if legacy else '.v021.r1'
    other = '.v021.r1' if legacy else '.v0182.r1'
    root = plan[0]
    first, second = root['cases'][:2]
    history = next(i for i in plan if 'anchor' in i and i['cases'])
    reserved = next(iter(history['pending_case_ids'].values()))
    action = history['cases'][0]
    rejects('missing behavior in full plan', run.select, plan[:-1], 'all')
    rejects('changed behavior order', run.select, [plan[1], plan[0], *plan[2:]], 'all')
    shortened = dict(root, cases=root['cases'][:-1])
    rejects('missing case in full plan', run.select, [shortened, *plan[1:]], 'all')
    ids = [name for i in plan for name in i.get('pending_case_ids', {}).values()]
    # Keep the independent review by source, including all 42 history replays.
    expected = (dict(cli=1028, ws=525, api=709, config=369, history=42) if legacy else
                dict(cli=1055, ws=550, api=853, config=414, history=42))
    counts = Counter(i['behavior_id'].removeprefix('legacy:').split(':', 1)[0]
                     for i in plan for _ in i.get('pending_case_ids', {}))
    if (counts != expected or len(set(ids)) != len(ids)
            or len(ids) != sum(len(i['unimplemented']) for i in plan)
            or not set(ids).isdisjoint(c['case_id'] for i in plan for c in i['cases'])):
        raise AssertionError('pending IDs lost or counted as executed')
    altered = dict(root['pending_case_ids'])
    altered[next(iter(altered))] = 'rp13b.' + root['domain'] + '.pending.changed' + suffix
    rejects('reassigned obligation', run.select, [dict(root, pending_case_ids=altered)], 'all')
    rejects('lost obligation', run.select, [dict(root, pending_case_ids={}, unimplemented=[])], 'all')
    rejects('unreviewed parser expectation', run.select,
            [dict(root, cases=[dict(first, expected='forged')])], 'all')
    rejects('parser cases reordered', run.select, [dict(root, cases=[second, first])], 'all')
    sdk_owner = next(i for i in plan if any(c.get('driver') == 'sdk' for c in i['cases']))
    sdk_case = dict(sdk_owner['cases'][0], related=[('legacy:' if legacy else '') + 'ws:session.out:invented'])
    rejects('unregistered local link', run.select, [dict(sdk_owner, cases=[sdk_case])], 'all')
    for suite in run.DOMAINS:
        if dispatch.validate(run.select(plan, suite), executing=True) != legacy:
            raise AssertionError('suite changed profile')
    rejects('duplicate behavior outside selected suite', run.select, [root, history, history], root['domain'])
    rejects('empty behavior', run.select, [dict(root, cases=[], unimplemented=[])], 'all')
    rejects('repeated obligation', run.select, [dict(root, unimplemented=['action', 'action'])], 'all')
    rejects('foreign domain', run.select, [root, dict(history, domain='elsewhere')], root['domain'])
    rejects('missing reserved replay', run.select, [dict(history, pending_case_ids={})], 'all')
    for key, bad in [('case_id', reserved), ('boot', True), ('step', 1.0), ('step', 2),
                     ('domain', root['domain']), ('driver', 'sdk'), ('driver', 'unreviewed'),
                     ('behavior_id', root['behavior_id']), ('related', action['related'] * 2),
                     ('related', ['cli:root' if legacy else 'legacy:cli:root'])]:
        changed = [dict(action, **{key: bad}), *history['cases'][1:]]
        rejects('wrong action ' + key, run.select, [dict(history, cases=changed)], 'all')
    rejects('gap before execution', run.execute, [dict(history, cases=history['cases'][1:])], None, None)
    for key, bad in [('case_id', second['case_id']), ('scenario', second['scenario']),
                     ('case_id', first['case_id'].removesuffix(suffix) + other),
                     ('driver', 'cli'), ('step', 1), ('assertion', 'unreviewed')]:
        changed = [dict(first, **{key: bad}), second]
        rejects('wrong parser ' + key, run.execute, [dict(root, cases=changed)], None, None)


def check_evidence(items, rows, rejects, *, legacy=False):
    # Use unmodified real rows, including a lazy iterator with a trailing duplicate.
    cases = [c for i in items for c in i['cases']]
    if len(rows) < 2 or dispatch.checked_batch(cases, iter(rows)) != rows:
        raise AssertionError('no real batch for dispatch checks')
    for label, broken in [('missing', rows[:-1]), ('extra', rows + rows[:1]),
                          ('repeated', [rows[0], *rows[:-1]]), ('reversed', rows[::-1])]:
        rejects(label + ' execution', dispatch.checked_batch, cases, iter(broken))
    rejects('unexpected evidence for empty batch', dispatch.checked_batch, [], rows[:1])

    def summarize(plan, evidence):
        return run.summarize(plan, 'all', {}, evidence, legacy=legacy, focused=True)

    rejects('repeated behavior with corresponding evidence', summarize, items * 2, rows * 2)
    duplicate = dict(items[0], cases=[cases[0], *items[0]['cases']])
    rejects('repeated case with corresponding evidence', summarize,
            [duplicate, *items[1:]], [rows[0], *rows])
