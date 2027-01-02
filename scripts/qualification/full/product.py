"""Compare B's two live exports with fresh, independently re-audited reports."""
from dataclasses import dataclass
from functools import partial
import re
import sys

from discover import FULL, matches_pin, read_inventory, signature
from ledger import Evidence, reason
from runtime import PY, CAT, ROOT, SmokeError, bundle, check, decode

sys.path.insert(0, str(ROOT / 'scripts/product_cases/common'))
try:
    from history_sources import archived_sources
finally:
    sys.path.pop(0)

DOMAINS = {'daemon', 'agents', 'projects', 'terminal', 'transport', 'services'}
# Match the behavior ID in product_cases/common/regressions.py. The optional
# description and malformed filenames must never enter the report.
HISTORY_SOURCE = re.compile(r'(bug-[0-9]{8}-[a-f0-9]{6})(?:-[a-z-]+)?\.md')


def extension_ids(tree):
    pin = read_inventory(tree.root).get('product_extensions')
    result = tree.run([*PY, FULL / 'extension_plan.py'])
    check(result.returncode == 0, 'extension_discovery_failed')
    ids = decode(result.stdout)
    check(isinstance(ids, list) and ids and
          all(isinstance(key, str) and re.fullmatch(r'rp13b\.extensions\.[A-Za-z0-9._-]+', key) for key in ids)
          and len(ids) == len(set(ids)), 'bad_extension_plan')
    check(matches_pin(pin, len(ids), signature(sorted(ids))), 'unreviewed_extensions')
    return ids


def index(tree, version, data):
    legacy = version == '0.18.2'
    snapshot = tree.root / CAT / ('legacy/snapshot.json' if legacy else 'snapshot.json')
    check(data['document'] == 'product-case-plan' and data['suite'] == 'all' and
          data['schema_version'] == 1 and data['upstream_version'] == version and
          data['snapshot_sha256'] == bundle.sha256(snapshot) and
          data['plan_sha256'] == decode(snapshot.read_bytes())['plan_sha256'], 'wrong_catalog')
    items = data['behaviors']
    check(len(items) == data['behavior_count'] == len({i['behavior_id'] for i in items}) and
          {i['domain'] for i in items} == DOMAINS, 'incomplete_behaviors')
    pending, references, bindings = [], [], []
    for item in items:
        owner = item['behavior_id']
        check(owner.startswith('legacy:') == legacy, 'wrong_catalog_owner')
        pending.extend(item['pending_case_ids'].values())
        references.extend(c['case_id'] for c in item['reference_only'])
        for case in item['cases']:
            check(re.fullmatch(r'[a-f0-9]{64}', case['case_sha256']), 'bad_catalog_digest')
            bindings.append(dict(case, behavior_id=owner, domain=item['domain']))
    names = [b['case_id'] for b in bindings] + references + pending
    check(bindings and len(bindings) == data['case_count'] and len(pending) == data['unimplemented_count']
          and len(references) == data['reference_count'] and len(names) == len(set(names))
          and all(isinstance(n, str) and n.startswith('rp13b.') and '/' not in n for n in names),
          'bad_catalog_totals')
    return bindings, pending


@dataclass(frozen=True)
class HistoryReview:
    changes: dict[str, list[str]] | None
    failure: str = ''
    diagnostic: str = ''

    @property
    def drift(self):
        if self.changes is None:
            return None
        return sorted(name for names in self.changes.values() for name in names)

    def note(self):
        if self.changes is None:
            return dict(history_drift_count=None, history_drift=[], history_changes=None,
                        history_failure=self.failure)
        groups = {}
        for kind, names in self.changes.items():
            ids = {match[1] for name in names if (match := HISTORY_SOURCE.fullmatch(name))}
            groups[kind] = dict(count=len(names), ids=sorted(ids))
        drift = self.drift
        safe = [name for name in drift if re.fullmatch(r'bug-[0-9]{8}-[0-9a-f]{6}\.md', name)]
        return dict(history_drift_count=len(drift), history_drift=safe, history_changes=groups)


def review_history(root):
    try:
        history = decode((root / CAT / 'history.json').read_bytes())['sources_sha256']
        check(isinstance(history, dict) and history and
              all(isinstance(v, str) and re.fullmatch('[a-f0-9]{64}', v) for v in history.values()),
              'invalid_history_pins')
        found = archived_sources(root / CAT)
        for path in (root / 'docs/prd').glob('bug-*.md'):
            # Match the catalog's input boundary before opening any link target.
            if path.is_symlink() or not path.is_file():
                return HistoryReview(None, 'invalid_historical_source', 'historical source must be a regular file')
            found[path.name] = bundle.sha256(path)
    except (OSError, KeyError, TypeError, ValueError, SmokeError):
        return HistoryReview(None, 'history_unavailable')
    added, missing = sorted(found.keys() - history.keys()), sorted(history.keys() - found.keys())
    changed = sorted(p for p in found.keys() & history.keys() if history[p] != found[p])
    changes = dict(added=added, missing=missing, changed=changed)
    # The product catalog checks membership before checking content hashes.
    if added or missing:
        message = f'historical PRD drift: new={added}, missing={missing}'
    elif changed:
        message = f'review changed historical PRDs against catalog/history.json: {changed}'
    else:
        return HistoryReview(changes)
    return HistoryReview(changes, 'historical_prd_drift', message)


def catalog_failure(result, version, history, *, exporting):
    # Several unrelated failures exit 2. Compare the entire diagnostic in
    # memory and publish only fixed labels, never the child's error text.
    prefix = 'catalog export failed, ' if exporting else 'product_cases: '
    if result.returncode == 2 and not result.errors and not result.stdout:
        snapshot = 'unreviewed legacy snapshot' if version == '0.18.2' else 'unreviewed catalog snapshot'
        if result.stderr == (prefix + snapshot + '\n').encode():
            return 'catalog_snapshot_rejected'
        if history.diagnostic and result.stderr == (prefix + history.diagnostic + '\n').encode():
            return history.failure
    return 'catalog_export_failed' if exporting else 'catalog_execution_failed'


def run_profile(tree, version, flags, bindings, pending, extensions, note, history):
    path = tree.base / ('product-' + version + '.json')
    check(not path.exists(), 'stale_product_report')
    command = [*PY, 'scripts/product_cases/run.py', '--all', '--binary', tree.binary, '--out', path, *flags]
    result = tree.run(command, seconds=14400, capture=True, capture_stderr=True)
    note['exit_code'] = result.returncode
    if bindings is None or not path.is_file() or path.is_symlink():
        error = 'catalog_unavailable' if bindings is None else 'missing_report'
        if result.returncode:
            note['run_failure'] = catalog_failure(result, version, history, exporting=False)
            if note['run_failure'] != note.get('export_failure'):
                error = note['run_failure']
        return Evidence(result.returncode, 0, [], error).with_process(result)
    audit = tree.run([*PY, CAT / 'verify_report.py', '--report', path, '--binary', tree.binary,
                      '--all', *flags], seconds=600, capture=True)
    note['audit_exit'] = audit.returncode
    if (audit.returncode not in (0, 1) or audit.returncode != result.returncode or
            f'verified {version} all report, strict exit {audit.returncode}'.encode() not in audit.stdout):
        return Evidence(result.returncode, 0, [], 'product_audit_rejected').with_process(result).with_process(audit)
    data = decode(path.read_bytes())
    check(data['candidate'] == {'source': 'explicit', 'git_sha': None, 'sha256': bundle.sha256(tree.binary)}
          and data['upstream_version'] == version and data['suite'] == 'all', 'wrong_candidate')
    rows = []
    for expected, row in zip(bindings, data['results'], strict=True):
        check(all(row[k] == v for k, v in expected.items()), 'product_binding_mismatch')
        rows.append((row['case_id'], 'passed' if row['status'] == 'matched' else 'failed'))
    gaps = [v for item in data['unimplemented'] for v in item['pending_case_ids'].values()]
    check(gaps == pending, 'pending_mismatch')
    ext = data.get('extensions', {})
    for row in ext.get('results', []):
        rows.append((row['case_id'], 'passed' if row['assertion_ok'] is True else 'failed'))
    note['open_extensions'] = len(ext.get('unimplemented', []))
    error = 'open_obligations' if pending or note['open_extensions'] or data['no_dual_success'] else ''
    actual = len(ext.get('results', []))
    if actual != len(extensions):
        error = 'missing_extensions'
    return Evidence(result.returncode, data['case_count'] + actual, rows, error).with_process(result).with_process(audit)


def register_products(tree, ledger):
    history = review_history(tree.root)
    for version, flags in [('0.21.0', []), ('0.18.2', ['--legacy'])]:
        shard = 'product:' + version
        if not ledger.want(shard):
            continue
        note = ledger.notes[shard] = history.note()
        bindings, pending, extensions = None, [], []
        if not flags:
            try:
                extensions = extension_ids(tree)
                note['extensions'] = len(extensions)
            except Exception as error:
                ledger.fail(shard, reason(error))
        try:
            result = tree.run([*PY, CAT / 'export_plan.py', '--all', *flags], seconds=600,
                              capture=True, capture_stderr=True)
            note['export_exit'] = result.returncode
            for code in result.errors:
                ledger.fail(shard, code)
            if result.returncode:
                note['export_failure'] = catalog_failure(result, version, history, exporting=True)
                ledger.fail(shard, note['export_failure'])
            elif history.failure:
                ledger.fail(shard, history.failure)
            elif not result.errors:
                data = decode(result.stdout)
                bindings, pending = index(tree, version, data)
                note.update(plan_sha256=data['plan_sha256'], pending=pending, reference_only=data['reference_count'])
        except Exception as error:
            ledger.fail(shard, reason(error))
        job = partial(run_profile, tree, version, flags, bindings, pending, extensions, note, history)
        # Export failure cannot erase independently reviewed Rust-only IDs.
        names = [b['case_id'] for b in bindings or ()] + extensions
        if names:
            ledger.add(shard, names, job)
        else:
            ledger.audit(shard, job)
