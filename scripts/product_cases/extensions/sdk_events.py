"""Rebuild SDK session traffic independently of static declarations and report verdicts."""
from collections import Counter

from . import evidence, ledger
from .profiles import CATALOG, LEGACY_VERSION, VERSION, catalog, read, run


def ping_order(peer):
    """Identify both pong payloads, not just two identical out:pong labels."""
    # common/sdk.mjs fixes the IDs and checks the four clocks before replacing
    # integer timestamps by $clock. Any other field or shape stays unverified.
    ids = {n: f'rp13b-inflight-pair-{n}' for n in (1, 2)}
    sent = [dict(direction='in', message=dict(type='ping', requestId=key, clientSentAt='$clock'))
            for key in ids.values()]
    for order in ([1, 2], [2, 1]):
        replies = [dict(direction='out', message=dict(type='pong', payload=dict(
            requestId=ids[n], clientSentAt='$clock', serverReceivedAt='$clock', serverSentAt='$clock')))
            for n in order]
        expected = dict(sequence=['in:ping', 'in:ping', 'out:pong', 'out:pong'], requests=2, received=2,
                        outcome='ok', correlated=True, assertion_ok=True, success=True,
                        disk_sha256=None, trace_sha256=catalog.digest(sent + replies))
        if not evidence.delta(expected, peer):
            return order
    return None


def changed_fields(left, right):
    for key in evidence.delta(left, right):
        if isinstance(left.get(key), dict) and isinstance(right.get(key), dict):
            for child in changed_fields(left[key], right[key]):
                yield key + '.' + child
        else:
            yield key


def index_events(version, rows):
    if version not in (VERSION, LEGACY_VERSION):
        raise ValueError('unknown event version')
    old = version == LEGACY_VERSION
    suffix = '.v0182.r1' if old else '.v021.r1'
    prefix = 'legacy:ws:session.' if old else 'ws:session.'
    registered = run.sdk.allowed_messages(old)
    index, changed, fields, batches, orders = {}, {}, {}, {}, {}
    pair = 'rp13b.transport.sdk.ping.inflight-pair' + suffix
    missing, extra = ({'node':{}, 'rust':{}} for _ in range(2))
    execution = ledger.execution(rows)

    def entry(event):
        if not isinstance(event, str) or event not in registered or event in ('in:unknown','out:unknown'):
            raise ValueError('unknown session event or direction')
        return index.setdefault(event, dict(planned=[], node={}, rust={}))

    for row in rows:
        cid = row['case_id']
        if not cid.endswith(suffix):
            raise ValueError('wrong SDK event version')
        if cid == pair:
            orders[cid] = {peer:ping_order(row[peer]) for peer in ('node', 'rust')}
        links = [key for key in row['related'] if key.removeprefix('legacy:').startswith('ws:session.')]
        declared = [key[len(prefix):] for key in links if key.startswith(prefix)]
        if not declared or len(set(declared)) != len(links):
            raise ValueError('empty or duplicate session declaration')
        for event in declared:
            entry(event)['planned'].append(cid)
        for peer in ('node','rust'):
            sequence = row[peer]['sequence']
            for position, event in enumerate(sequence, 1):
                entry(event)[peer].setdefault(cid, []).append(position)
            # Related is a list of distinct registrations, not an ordered trace.
            if absent := sorted(set(declared) - set(sequence)):
                missing[peer][cid] = absent
            if unexpected := sorted(set(sequence) - set(declared)):
                extra[peer][cid] = unexpected
        left, right = row['node']['sequence'], row['rust']['sequence']
        if left != right:
            changed[cid] = 'order' if Counter(left) == Counter(right) else 'events'
        delta = [key for key in changed_fields(row['node'], row['rust']) if key != 'sequence']
        # The paired connection's trace contributes to this shared digest.
        # Report the affected group separately from each individual reply.
        if 'connection.batch_sha256' in delta:
            batches.setdefault(row['node']['connection']['batch'], []).append(cid)
            delta.remove('connection.batch_sha256')
        if delta:
            fields[cid] = delta
    unknown = any(None in peers.values() for peers in orders.values())
    return dict(index=index, execution=execution, changed=changed, fields=fields, batches=batches,
                missing=missing, extra=extra, ping_order=orders,
                blocked=bool(unknown or changed or fields or batches or any(missing.values()) or any(extra.values())))


def contract(version):
    if version not in (VERSION, LEGACY_VERSION):
        raise ValueError('wrong SDK profile')
    old = version == LEGACY_VERSION
    # Rebuild public API order independently of the incoming evidence.
    prefix = 'legacy:api:' if old else 'api:'
    tree = read(CATALOG / ('legacy/api-tree.json' if old else 'api-tree.json'))
    owners = {prefix + item['id']:[] for item in tree}
    if not owners or len(owners) != len(tree):
        raise ValueError('invalid API owners')
    for case in run.sdk.compile_sdk(run.sdk.sdk_specs(old), legacy=old):
        owners[case['behavior_id']].append(case)
    return [case for group in owners.values() for case in group]


def bind(version, rows, entries, index):
    """Link actual traffic (including undeclared replies) to the frozen WS surface."""
    prefix = 'legacy:' if version == LEGACY_VERSION else ''
    ids = {row['case_id'] for row in rows}
    positions = {}
    for entry in entries:
        position = entry['position']
        if entry['surface'] != 'ws' or not position.startswith('session.'):
            continue
        message = position.removeprefix('session.')
        planned = [cid for cid in entry['linked_cases'] if cid in ids]
        if message not in index and not planned:
            continue
        if (message in positions or entry['anchor'] != prefix + 'ws:' + position
                or message not in index or planned != index[message]['planned']
                or entry['case_id'] != ledger.registration_id(version, 'ws', position)):
            raise ValueError('detached SDK session registration')
        positions[message] = entry['case_id']
    if positions.keys() != index.keys():
        raise ValueError('missing SDK session registration')
    return positions


def check(version, dual, entries):
    if (dual['upstream_version'] != version or type(dual.get('case_count')) is not int
            or len(dual['results']) != dual['case_count']):
        raise ValueError('wrong SDK profile')
    if len({r['case_id'] for r in dual['results']}) != dual['case_count']:
        raise ValueError('duplicate case in SDK evidence')
    rows = [row for row in dual['results'] if row['driver'] == 'sdk']
    return check_rows(version, rows, entries)


def check_rows(version, rows, entries):
    cases = contract(version)
    run.dispatch.checked_batch(cases, rows)
    for case, row in zip(cases, rows, strict=True):
        differences = run.differences(row['node'], row['rust'], case)
        if row['differences'] != differences or row['status'] != ('different' if differences else 'matched'):
            raise ValueError('incorrect SDK event verdict')
    run.agent_connections.check_history(rows, catalog.digest)
    run.schedule.check_history(rows, catalog.digest)
    for name in (run.workspace_title.JOURNEY, run.workspace_watch.JOURNEY):
        run.workspace_title.check_history(rows, catalog.digest, name)
    trace = index_events(version, rows)
    if len(trace['ping_order']) != 1:
        raise ValueError('missing concurrent ping observation')
    trace['registrations'] = bind(version, rows, entries, trace['index'])
    return trace
