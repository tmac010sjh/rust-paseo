"""Mutate real worker evidence without modifying the candidate or its home."""
from extension_worker import check_worker
from extensions import digest


def verify_worker(report, rejects):
    rows = [r for r in report['results'] if r.get('journey') == 'worker-doctor']
    version = next(r['version'] for r in report['results'] if r.get('check') == 'version')
    if ([r['expect'] for r in rows] != ['absent', 'served', 'live', 'busy', 'live', 'absent',
                                       'served', 'live', 'absent', 'occupied', 'absent', 'served',
                                       'live', 'absent']
            or [r['boot'] for r in rows] != [0, 1, 1, 1, 1, 1, 2, 2, 2, 3, 3, 4, 4, 4]
            or [r['step'] for r in rows if r['journal'] == 'replaced'] != [7, 10, 12]
            or rows[9]['args'] != [*rows[11]['args'], '--json']
            or 'daemon-serve:bind-failure' in report['unimplemented']
            or not all(r['assertion_ok'] for r in rows)):
        raise AssertionError('incomplete worker and online doctor journey')
    rejects('worker omitted', check_worker, rows[:-1], version)
    rejects('worker duplicated', check_worker, rows + [rows[-1]], version)
    rejects('worker version', check_worker, rows, version + '.1')
    for n, key, value in [(0, 'normalized_sha256', rows[2]['normalized_sha256']),
                          (1, 'args', rows[6]['args']), (1, 'exit_code', -15),
                          (2, 'unchanged', False), (3, 'exit_code', 0),
                          (3, 'stderr_sha256', rows[0]['stderr_sha256']),
                          (4, 'observation', 'other'), (5, 'step', 6.0),
                          (6, 'boot', 1), (7, 'case_id', rows[2]['case_id']),
                          (7, 'normalized_sha256', rows[8]['normalized_sha256']),
                          (8, 'skipped', True), (9, 'journal', 'same'), (9, 'observation', 'busy'),
                          (10, 'unchanged', False), (11, 'args', rows[1]['args']), (12, 'boot', 2),
                          (13, 'normalized_sha256', rows[12]['normalized_sha256'])]:
        row = dict(rows[n], **{key: value})
        row.pop('evidence_sha256')
        row['evidence_sha256'] = digest(row)
        rejects('worker ' + key, check_worker, [*rows[:n], row, *rows[n+1:]], version)
    print('Rust-only worker and online doctor: 14 steps, lock contention, bind failure and retry checked')
