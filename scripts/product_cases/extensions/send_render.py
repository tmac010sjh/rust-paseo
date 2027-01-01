"""Compare the fixed agent.send rendering cases on both Node releases and one pinned Rust CLI."""
import argparse
import json
import subprocess
import sys

from . import action_peer as peer, cli_peer, evidence, profiles, send_contract
from .profiles import CATALOG, LEGACY_VERSION, VERSION, catalog, legacy, verify_sources
from .send_contract import PLAN, cases
from scripts.artifact_pin.pin import pinned_cli
import extension_actions
import extension_lists


def exchange(listener, proc, version, case, side, client, ids):
    calls = case['calls']
    if not cli_peer.is_queue(calls):
        raise ValueError('unreviewed send action')
    if side == 'node':
        (lookup, _), (send, receipt) = calls
        calls = [(dict(send, agentId=lookup['agentId']), receipt)]
    conn, _ = listener.accept()
    with conn, conn.makefile('rb') as stream:
        conn.settimeout(8)
        peer.upgrade(stream, conn)
        hello, identity = peer.read_hello(stream, proc.pid, version, side, client)
        info = dict(status='server_info', protocolVersion=1, version=version, serverId='rp13l-server',
                    features=dict(nonAgentMessageQueue=True))
        peer.reply(conn, 'status', **info)
        messages = [hello, dict(type='status', payload=info)]
        keys = []
        for index, (request, (kind, fields)) in enumerate(calls, 1):
            frame = peer.receive(stream)
            message = frame['message']
            key = message['requestId']
            valid = peer.UUID.fullmatch(key) if side == 'node' else key == f'cli-{proc.pid}-{index}'
            if not valid or key in ids:
                raise ValueError('invalid send request ID')
            ids.add(key)
            extension_lists.check_request(frame, request, key, None)
            payload = cli_peer.queue_payload(kind, dict(fields, requestId=key), message)
            if payload['requestId'] != key:
                raise ValueError('unbound send request receipt')
            # The lookup is Rust-only. Give the send the same marker on both sides.
            marker = '$lookup'
            normalized = dict(payload)
            if 'messageId' in message:
                keys.append(key)
                marker = '$request-1'
                mid = message['messageId']
                if mid in ids:
                    raise ValueError('reused send message ID')
                ids.add(mid)
                if kind == 'send_agent_message_response':
                    if payload['messageId'] != mid or payload['agentId'] != extension_actions.AGENT:
                        raise ValueError('unbound send message receipt')
                    normalized['messageId'] = '$message'
                message = dict(message, messageId='$message')
            peer.reply(conn, kind, **payload)
            normalized['requestId'] = marker
            messages.extend((dict(message, requestId=marker), dict(type=kind, payload=normalized)))
        if stream.read(1) not in (b'', b'\x88'):
            raise ValueError('extra request after send')
        trace = peer.trace(messages)
        trace[-2]['target'] = 'short' if messages[-2]['agentId'] == 'abcdeff' else 'full'
        return keys, trace, identity


def execute(version, cli):
    if version not in (VERSION, LEGACY_VERSION):
        raise ValueError('unknown send rendering profile')
    old = version == LEGACY_VERSION
    folder = CATALOG / 'legacy' if old else CATALOG
    verify = legacy.verify_legacy_snapshot if old else catalog.verify_snapshot
    snapshot = verify((folder / 'snapshot.json').read_bytes())
    (node, base), _ = verify_sources(snapshot, legacy=old)
    rows, seen_ids = [], set()
    for meta, calls, outputs in cases():
        case = dict(meta, path='agent.send', calls=calls, args=['--home', './home', *meta['args']])
        row = dict(case_id=meta['case_id'], case_sha256=meta['case_sha256'], scenario=meta['scenario'])
        for side, program in [('node', [node, base / 'cli/bin/paseo']), ('rust', [cli])]:
            result, = peer.execute(program, version, side, [case], render_exchange=exchange, seen_ids=seen_ids)
            if not result['trace']:
                raise ValueError('missing send exchange: ' + meta['case_id'])
            result['output_matches_public'] = (result['exit'], result['stdout'], result['stderr']) == outputs
            row[side] = result
        row['differences'] = evidence.delta(row['node'], row['rust'])
        _, row['output_difference'] = send_contract.node_output(meta['scenario'])
        rows.append(row)
    send_contract.blocked(version, rows)
    return dict(snapshot_sha256=profiles.file_hash(folder / 'snapshot.json'), rows=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('rust_cli')
    args = parser.parse_args()
    with pinned_cli(args.rust_cli) as cli:
        results = {v: execute(v, cli.path) for v in (VERSION, LEGACY_VERSION)}
        print(json.dumps(dict(rust_sha256=cli.sha256, plan_sha256=PLAN, versions=results), indent=2))
    return int(any(r['differences'] for batch in results.values() for r in batch['rows']))


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, TypeError, KeyError, AssertionError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f'incomplete send rendering evidence ({type(exc).__name__})', file=sys.stderr)
        raise SystemExit(2) from None
