#!/usr/bin/env python3
"""Fixed-work release WS replay for PRD rp-4b-high-concurrency-bench §13.1.

Run serially against explicit baseline/candidate binaries. Every daemon owns a
fresh temporary home and loopback ephemeral port; no provider or production data.
"""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import statistics
import time

from benchlib.real import ProbeTarget


class ReplayTarget(ProbeTarget):
    def __init__(self, binary):
        super().__init__('rust')
        self.binary = binary

    def rust_binary(self, name):
        assert name == 'paseo-daemon'
        return self.binary

    async def create_agents(self, workspace_id):
        self.agent_id = '00000000-0000-4000-8000-000000004204'
        response = await self.control.request({
            'type': 'agent.create.request', 'agentId': self.agent_id,
            'config': {'provider': 'pi', 'cwd': str(self.root)},
            'workspaceId': workspace_id,
        })
        assert response['agent']['id'] == self.agent_id
        rows = []
        for seq in range(1, 651):
            rows.append({'seq': seq, 'timestamp': '2026-12-09T00:00:00Z',
                         'provider': 'pi', 'turnId': f'turn-{seq}',
                         'item': {'type': 'assistant_message', 'messageId': f'm-{seq}',
                                  'text': f'{seq}:' + 'x' * 128}})
        directory = self.home / 'timelines'
        directory.mkdir(exist_ok=True)
        (directory / f'{self.agent_id}.jsonl').write_text(
            ''.join(json.dumps(row, separators=(',', ':')) + '\n' for row in rows))


def resources(pid):
    status = dict(line.split(':', 1) for line in Path(f'/proc/{pid}/status').read_text().splitlines())
    stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return {'vmhwm_kib': int(status['VmHWM'].split()[0]),
            'rss_kib': int(status['VmRSS'].split()[0]),
            'cpu_ticks': int(stat[11]) + int(stat[12])}


async def replay(binary, repeats, cycles):
    target = ReplayTarget(binary)
    try:
        await target.start()
        base = {'type': 'fetch_agent_timeline_request', 'agentId': target.agent_id, 'limit': 20}
        initial = await target.control.request(base)
        epoch = initial['epoch']
        requests = [
            ('hot_tail', {}, list(range(631, 651))),
            ('cold_tail', {'wholeTurns': True}, list(range(631, 651))),
            ('before', {'direction': 'before', 'cursor': {'epoch': epoch, 'seq': 630}}, list(range(610, 630))),
            ('after', {'direction': 'after', 'cursor': {'epoch': epoch, 'seq': 200}}, list(range(201, 221))),
        ]
        runs = []
        expected_digest = None
        for _ in range(repeats):
            before = resources(target.pid)
            latencies = {name: [] for name, _, _ in requests}
            digest = hashlib.sha256()
            start = time.perf_counter()
            for _ in range(cycles):
                for name, options, expected in requests:
                    sent = time.perf_counter()
                    page = await target.control.request(dict(base, **options))
                    latencies[name].append((time.perf_counter() - sent) * 1000)
                    assert [row['seqStart'] for row in page['entries']] == expected
                    for entry, seq in zip(page['entries'], expected):
                        assert entry['provider'] == 'pi'
                        assert entry['item']['text'] == f'{seq}:' + 'x' * 128
                        assert entry['sourceSeqRanges'] == [{'startSeq': seq, 'endSeq': seq}]
                    digest.update(json.dumps({key: page[key] for key in
                        ('entries', 'hasOlder', 'hasNewer', 'window')}, sort_keys=True).encode())
            wall = time.perf_counter() - start
            after = resources(target.pid)
            checksum = digest.hexdigest()
            expected_digest = expected_digest or checksum
            assert checksum == expected_digest
            runs.append({'wall_seconds': wall, 'cpu_ticks': after['cpu_ticks'] - before['cpu_ticks'],
                         'vmhwm_kib': after['vmhwm_kib'], 'rss_kib': after['rss_kib'],
                         'latency_ms': {name: {'p50': statistics.median(values),
                             'p99': sorted(values)[max(0, int(len(values) * .99) - 1)]}
                             for name, values in latencies.items()}, 'response_sha256': checksum})
        return {'passed': True, 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                'requests_per_repeat': cycles * len(requests), 'repeats': repeats, 'runs': runs,
                'wall_median_seconds': statistics.median(row['wall_seconds'] for row in runs),
                'peak_vmhwm_kib': max(row['vmhwm_kib'] for row in runs)}
    finally:
        await target.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--cycles', type=int, default=50)
    args = parser.parse_args()
    assert args.binary.is_absolute() and args.binary.parent.name == 'release'
    result = asyncio.run(replay(args.binary, args.repeats, args.cycles))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps({key: value for key, value in result.items() if key != 'runs'}))


if __name__ == '__main__':
    main()
