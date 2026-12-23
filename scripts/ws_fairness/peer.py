#!/usr/bin/python3
"""Finite, paced adapter for the private copy of fixtures/bench_pi_peer.py."""
import json
from pathlib import Path
import select
import sys
import time

from bench_pi_peer import Peer


class FairnessPeer(Peer):
    def produce(self, agent):
        self.config.update(self.config['streams'][agent])
        self.last_sent = 0
        self.finished = False
        self.free = self.config['window']
        # The verifier owns the other end from before spawn through shutdown.
        with (self.root / f'credit-{agent}').open('rb', buffering=0) as self.credits:
            super().produce(agent)  # shared epoch gate, RPC lifecycle and atomic counters
        if self.finished:
            self.emit({'type': 'agent_end', 'willRetry': False, 'messages': []})
            self.emit({'type': 'agent_settled'})

    def wait_for_slot(self):
        # Also bound the actual inter-record rate after a scheduling stall:
        # the base peer normally catches up to its original epoch.
        due = self.last_sent + 1_000_000_000 // self.config['stream_hz']
        if (delay := due - time.monotonic_ns()) > 0:
            time.sleep(delay / 1e9)
        if self.free:
            self.free -= 1
            return 0
        # Readily available credits are not source stalls. Polling lets abort
        # and EOF stop a blocked producer within the base peer's join timeout.
        wait_ns = 0
        if not select.select([self.credits], [], [], 0)[0]:
            start = time.monotonic_ns()
            while not self.stopping.is_set() and time.monotonic_ns() - start < 6_000_000_000:
                if select.select([self.credits], [], [], .05)[0]:
                    wait_ns = time.monotonic_ns() - start
                    break
            else:
                raise TimeoutError('credit_wait_stopped')
        if self.credits.read(1) != b'+':
            raise ValueError('bad_credit')
        return wait_ns

    def emit(self, value):
        if value['type'] == 'message_start':
            self.credit_ns = self.wait_for_slot()
        if value['type'] != 'message_update':
            return super().emit(value)
        event = value['assistantMessageEvent']
        row = json.loads(event['delta'])
        row['credit_ns'] = self.credit_ns
        row['sent_ns'] = self.last_sent = time.monotonic_ns()
        event['delta'] = json.dumps(row, separators=(',', ':'))
        super().emit(value)
        if row['seq'] == self.config['count']:
            self.finished = True
            self.stopping.set()


if __name__ == '__main__':
    if '--version' in sys.argv:
        print('0.0.0')
    else:
        FairnessPeer(Path(__file__).resolve().parent, sys.argv[1:]).run()
