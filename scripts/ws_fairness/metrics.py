"""RP-8Y: bounded first-arrival ledgers. Times use the host monotonic clock."""
from benchlib.model import percentile


MIN_P99 = 100
TIMEOUT_NS = 1_000_000_000


class Series:
    def __init__(self, expected):
        self.expected = expected
        self.waits = {}
        self.highest = self.duplicates = self.out_of_order = 0

    def observe(self, seq, sent, received):
        if (type(seq) is not int or not 1 <= seq <= self.expected
                or type(sent) is not int or not 0 < sent <= received):
            raise ValueError('invalid_sample')
        if seq in self.waits:
            self.duplicates += 1
            return False
        self.out_of_order += seq < self.highest
        self.highest = max(seq, self.highest)
        self.waits[seq] = received - sent
        return True

    def report(self):
        # A hole filled during drain is not a loss. A missing tail still is.
        values = list(self.waits.values())
        missing = self.expected - len(values)
        late = sum(ns > TIMEOUT_NS for ns in values)
        small = len(values) < MIN_P99
        return {
            'expected': self.expected, 'received': len(values), 'missing': missing,
            'late': late, 'timeouts': late + missing, 'duplicates': self.duplicates,
            'out_of_order': self.out_of_order, 'insufficient_samples': small,
            'p99_ms': None if small else round(percentile(values, .99) / 1e6, 3),
            'max_ms': round(max(values) / 1e6, 3) if values else None,
        }


class Requests(Series):
    def __init__(self, expected):
        super().__init__(expected)
        self.issued = {}

    def send(self, request_id, now):
        if request_id in self.issued or len(self.issued) >= self.expected:
            raise ValueError('invalid_request_id')
        self.issued[request_id] = (len(self.issued) + 1, now)

    def reply(self, request_id, now):
        # Keep IDs through drain, including late and duplicate responses.
        if request_id not in self.issued:
            raise ValueError('unknown_reply')
        seq, sent = self.issued[request_id]
        self.observe(seq, sent, now)


def compare(runs):
    rpc = {run['case']: run['rpc'] for run in runs}
    result = {}
    for case, baseline in (('mixed', 'idle'), ('split', 'idle'), ('mixed', 'split')):
        delta = {}
        for metric in ('p99_ms', 'max_ms'):
            a, b = rpc[case][metric], rpc[baseline][metric]
            delta[metric] = None if a is None or b is None else round(a - b, 3)
        result[f'{case}_minus_{baseline}'] = delta
    return result
