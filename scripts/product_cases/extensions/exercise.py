"""Execute the entire bound RP-13B dual plan including reference-only controls."""
from concurrent.futures import ThreadPoolExecutor

from .profiles import VERSION, run
from . import aliases
from .journey import side
from .node_batch import admitted_node
from .root_probe import node_commands, root_help, rust_commands, summary


def batches(plan, *, size=24):
    """Keep all actions together. Split only independent RP-13B parser declarations."""
    actions, parsers = [], []
    count = 0
    for item in plan:
        active = []
        for case in item['cases']:
            if 'driver' in case:
                if not case['driver'] or case['driver'] == 'cli':
                    raise ValueError('invalid action driver')
                active.append(case)
                continue
            if (case.get('assertion') not in ('help','version','rejection')
                    or {'boot','step','journey'} & case.keys()):
                raise ValueError('unsafe parser declaration')
            if count % size == 0:
                parsers.append([])
            batch = parsers[-1]
            if not batch or batch[-1]['behavior_id'] != item['behavior_id']:
                batch.append(dict(item, cases=[]))
            batch[-1]['cases'].append(case)
            count += 1
        if active:
            actions.append(dict(item, cases=active))
    return actions, parsers


def public(profile, binary, identity, version, progress):
    plan, oracle = profile['plan'], profile['oracle']
    run.select(plan, 'all')
    if run.dispatch.validate(plan, executing=True) != (version != VERSION):
        raise ValueError('wrong execution version')
    actions, parsers = batches(plan)
    if not actions or not parsers:
        raise ValueError('missing execution phase')
    cases = [case for item in plan for case in item['cases']]
    seen = {}

    def collect(batch, results):
        expected = [case for item in batch for case in item['cases']]
        for row in run.dispatch.checked_batch(expected, results):
            if row['case_id'] in seen:
                raise ValueError('duplicate execution across batches')
            seen[row['case_id']] = row
        progress(version, f'dual {len(seen)}/{len(cases)}')

    collect(actions, run.execute(actions, binary, oracle))
    with ThreadPoolExecutor(max_workers=2) as pool:
        for start in range(0, len(parsers), 2):
            pair = [(batch, pool.submit(run.execute, batch, binary, oracle))
                    for batch in parsers[start:start+2]]
            for batch, future in pair:
                collect(batch, future.result())
    if len(seen) != len(cases):
        raise ValueError('missing execution after collection')
    rows = [seen[c['case_id']] for c in cases]
    progress(version, 'references')
    return run.summarize(plan, 'all', identity, rows, legacy=version != VERSION,
                         references=run.run_references(plan, oracle))


def extra(profile, binary, version):
    launcher, base = profile['oracle']
    # Both daemons use the Node observer. Queue before any probe deadline starts.
    with admitted_node(launcher) as node:
        local = dict(profile, oracle=(node, base))
        rust = summary(root_help(binary), rust_commands)
        names = summary(root_help(node, base / 'cli/dist/index.js'), node_commands)
        return dict(root=dict(node=names, rust=rust),
                    node=side(version, local), rust=side(version, local, binary),
                    aliases=aliases.cases(local, binary))
