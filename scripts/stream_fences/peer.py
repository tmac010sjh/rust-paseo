#!/usr/bin/python3
"""Finite adapter installed next to a private copy of the offline bench peer."""
import json
from pathlib import Path
import sys

from bench_pi_peer import Peer


class FinitePeer(Peer):
    final_written = False

    def emit(self, value):
        if value['type'] == 'message_update':
            event = value['assistantMessageEvent']
            record = json.loads(event['delta'])
            agent = record['agent']
            if record['seq'] == self.config['lengths'][agent]:
                record['fence'] = self.config['markers'][agent]
                event['delta'] = json.dumps(record, separators=(',', ':'))
                # Peer.produce advances the counter only after emit succeeds.
                super().emit(value)
                self.final_written = True
                self.stopping.set()
                return
        super().emit(value)

    def produce(self, agent):
        super().produce(agent)
        if not self.final_written:
            return
        # No more deltas: Peer has atomically published its final write count.
        self.emit({'type': 'agent_end', 'willRetry': False, 'messages': []})
        self.emit({'type': 'agent_settled'})


if __name__ == '__main__':
    if '--version' in sys.argv:
        print('0.0.0')
    else:
        FinitePeer(Path(__file__).resolve().parent, sys.argv[1:]).run()
