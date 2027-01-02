"""Reconcile the offline W2.2 and W2.3 probes with their fresh driver reports."""
from contextlib import contextmanager
import math

from ledger import Evidence
from runtime import PY, SmokeError, bundle, check, decode

BASE = 'crates/paseo-providers/validation/'
W22 = BASE + 'run_w22.py'
W22_SHARD = f'scenario:{W22}:default'
W22_ORACLE = BASE + 'node_oracle.mjs'
W22_PROBE = 'crates/paseo-providers/examples/w22_probe.rs'
W23 = BASE + 'w23_run.py'
ORACLE = BASE + 'w23_oracle.mjs'
AUDIT = BASE + 'w23_verify.py'
SOURCES = [W22, W23, ORACLE, AUDIT, W22_ORACLE, W22_PROBE,
           'crates/paseo-providers/tests/support/mock_peer.py', 'crates/paseo-providers/tests/fixtures/fake_agy.py']
TURNS = {W22: 100, W23: 200}
AUDITED_FILES = ('tests/fixtures/fake_agy.py', 'validation/w23_oracle.mjs', 'examples/w23_probe.rs',
                 'src/antigravity.rs', 'src/antigravity_catalog.rs', 'src/runtime.rs')


def ids(path):
    inputs = ('claude', 'codex') if path == W22 else ('stream', 'done_only')
    return [f'{number}/{kind}/{driver}' for number in range(1, 4) for kind in inputs
            for driver in (('node', 'rust') if path == W23 and number == 2 else ('rust', 'node'))]


def codex_requests(data):
    # The default mode in mock_peer requires an explicit human reviewer
    # on both thread/start and turn/start. Keep the actual SDK transport.
    policy = b"approvalPolicy: 'on-request',"
    check(data.count(policy) == 2 and b'approvalsReviewer' not in data, 'w22_request_drift')
    return data.replace(policy, policy + b" approvalsReviewer: 'user',")


def claude_events(data):
    # Match tests/support/mod.rs. The peer reuses one child-tool ID, so
    # the codec must announce it once on the first turn of this session.
    send = b'turn_id: id,'
    start = b'        let sent = Instant::now();'
    event = b'                ProviderEvent::ToolCall { .. } => tools += 1,'
    finish = b'        latencies.push(sent.elapsed().as_secs_f64() * 1000.0);'
    check(all(data.count(key) == 1 for key in (send, start, event, finish)), 'w22_probe_drift')
    data = data.replace(send, b'turn_id: id.clone(),')
    data = data.replace(start, b'        let mut child_seen = false;\n' + start)
    data = data.replace(event, event + b'''
                ProviderEvent::ProviderSubagent { turn_id, event } => {
                    assert_eq!(provider, ProviderKind::Claude);
                    assert_eq!(turn_id, id);
                    assert!(ordinal == 0 && !child_seen);
                    assert_eq!(event, json!({
                        "type":"upsert", "id":"child-tool", "title":"Claude subagent",
                        "description":null, "status":"running", "toolCallId":"child-tool"
                    }));
                    child_seen = true;
                }''')
    return data.replace(finish, b'        assert_eq!(child_seen, provider == ProviderKind::Claude && ordinal == 0);\n'
                        + finish)


@contextmanager
def staged_probe(root):
    # Limit the adaptation to the example build. Cargo's native all-targets
    # discovery and execution must see the checked-in example again.
    source = root / W22_PROBE
    original = source.read_bytes()
    adapted = claude_events(original)
    try:
        source.write_bytes(adapted)
        yield
    finally:
        source.write_bytes(original)


def stage_oracle(data):
    # Match the checked-in fake_agy and Rust launcher. The peer must reject
    # bare --print, which consumes the next argument in recent agy releases.
    original = b"spawn(binary, ['--print', '--input-format',"
    check(data.count(original) == 1, 'w23_launcher_drift')
    return data.replace(original, original.replace(b"'--print'", b"'--print='"))


def progress(path, row):
    number, driver = row['round'], row['implementation']
    wall, p99, mib = row['wall_ms'], row['p99_turn_ms'], row['hwm_kib'] / 1024
    if path == W22:
        return (f"round {number} {driver:4} {row['provider']:6} wall={wall:.2f}ms "
                f"P99={p99:.3f}ms RSS={mib:.2f}MiB")
    return (f"round={number} {driver:4} {row['shape']:6} wall={wall:.2f}ms "
            f"p99={p99:.3f}ms parent_HWM={mib:.2f}MiB")


def validate(root, path, output, stdout, version):
    check(not output.is_symlink() and output.is_file() and output.stat().st_nlink == 1
          and output.stat().st_size <= 1024 * 1024, 'invalid_provider_file')
    data = decode(output.read_bytes())
    turns = TURNS[path]
    sample = dict(text='Hello 🌏\u2028\n done', thinking='reason', tools=1, permissions=1, outcome='completed')
    if path == W22:
        check(data['versions'] == version, 'provider_version_mismatch')
        final = 'Oracle matched all turns'
    else:
        # The independent auditor opens every path in this map. Check the
        # complete set against this checkout before handing it the report.
        crate = root / 'crates/paseo-providers'
        check(data['sha256'] == {name: bundle.sha256(crate / name) for name in AUDITED_FILES},
              'provider_source_mismatch')
        sample.update(thinking='', tool_results=1, permissions=0)
        final = f'Matched {12 * turns} completed synthetic turns'
    check(data['schema'] == 1 and type(data['schema']) is int and data['oracle_equal'] is True
          and type(data['rounds']) is int and data['rounds'] == 3 and len(data['records']) == 12
          and type(data['turns_per_process']) is int and data['turns_per_process'] == turns
          and data['normalized_sample'] == sample and all(type(data['normalized_sample'][k]) is type(v)
                                                        for k, v in sample.items()), 'invalid_provider_summary')
    rows, lines = [], []
    for row in data['records']:
        kind = row['provider' if path == W22 else 'shape']
        key = f"{row['round']}/{kind}/{row['implementation']}"
        values = row['latencies_ms']
        check(type(row['round']) is int and type(row['hwm_kib']) is int
              and all(type(row[k]) in (float, int) and math.isfinite(row[k])
                      for k in ('wall_ms', 'p99_turn_ms', 'elapsed_ms'))
              and type(row['turns']) is int and row['turns'] == turns and isinstance(values, list)
              and len(values) == turns and all(type(n) in (float, int) and math.isfinite(n) and n >= 0
                                              for n in values)
              and row['p99_turn_ms'] == sorted(values)[(turns * 99 + 99) // 100 - 1]
              and 0 < row['elapsed_ms'] < row['wall_ms'] and row['hwm_kib'] > 0, 'invalid_provider_record')
        if row['implementation'] == 'rust':
            check(type(row['pending_count']) is int and row['pending_count'] == 0, 'pending_provider_requests')
        rows.append(key)
        lines.append(progress(path, row))
    lines.append(f'{final}; evidence: {output}')
    check(rows == ids(path) and stdout == ('\n'.join(lines) + '\n').encode(), 'provider_events_mismatch')
    failed = set()
    if path == W23:
        failures = [dict(round=row['round'], shape=row['shape'], p99_turn_ms=row['p99_turn_ms'],
                         hwm_kib=row['hwm_kib']) for row in data['records'] if row['implementation'] == 'rust'
                    and (row['p99_turn_ms'] >= 50 or row['hwm_kib'] >= 35 * 1024)]
        check(data['thresholds_passed'] is (not failures) and data['threshold_failures'] == failures,
              'provider_threshold_mismatch')
        failed = {f"{row['round']}/{row['shape']}/rust" for row in failures}
    return [(name, 'failed' if name in failed else 'passed') for name in rows]


def audit_result(result, audit, rows):
    failed = any(state == 'failed' for _, state in rows)
    try:
        data = decode(audit.stdout)
        valid = (result.returncode == audit.returncode == int(failed) and not audit.errors
                 and data['oracle_equal'] is True and data['thresholds_passed'] is (not failed)
                 and data['serial_processes'] == len(rows)
                 and data['validated_turns'] == len(rows) * TURNS[W23])
    except (KeyError, TypeError, ValueError, RecursionError, SmokeError):
        valid = False
    return Evidence(result.returncode, len(rows), rows, audit_exit=audit.returncode,
                    error='w23_threshold_failed' if valid and failed else '',
                    pass_rejection='' if valid else 'w23_audit_failed')


def execute(tree, path, command, output, run):
    version = None
    if path == W22:
        version = {name: decode((tree.legacy / name / 'package.json').read_bytes())['version']
                   for name in ('@getpaseo/server', '@anthropic-ai/claude-agent-sdk')}
    result = run(command, seconds=1800)
    try:
        rows = validate(tree.root, path, output, result.stdout, version)
    except (KeyError, ValueError, TypeError, OSError, RecursionError, OverflowError, SmokeError):
        return Evidence(result.returncode, 0, [], 'scenario_exit' if result.returncode else 'invalid_provider_report')
    if path == W22:
        return Evidence(result.returncode, len(rows), rows,
                        pass_rejection='scenario_exit' if result.returncode else '')
    return audit_result(result, run([*PY, AUDIT, '--input', output]), rows)
