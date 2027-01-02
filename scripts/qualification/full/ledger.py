"""Freeze discovery before launching any selected shard. Report only planned IDs."""
from collections import Counter
from dataclasses import dataclass, field, replace
import re

from reconcile import CoverageError, Observation, reconcile
from runtime import CargoFailure, SmokeError, check


class DeclarationMismatch(SmokeError):
    def __init__(self, source, count, digest):
        super().__init__('unreviewed_declarations')
        self.source = source
        self.count = count
        self.digest = digest


def reason(error):
    if isinstance(error, (CoverageError, SmokeError)) and re.fullmatch('[a-z0-9_]+', str(error)):
        return str(error)
    return type(error).__name__


def error_fields(error):
    fields = dict(reason=reason(error))
    if isinstance(error, DeclarationMismatch):
        # Only report a tracked unit path and computed facts, never the pin or test names.
        if re.fullmatch(r'(?:scripts|tests)/(?:[\w-]+/)*[\w.-]+\.(?:py|mjs)', error.source, re.ASCII):
            fields['source'] = error.source
        fields.update(declared_count=error.count, declared_sha256=error.digest)
    if isinstance(error, CargoFailure):
        fields.update(exit_code=error.exit_code, diagnostic=error.diagnostic)
        if error.location:
            fields['location'] = error.location
    return fields


@dataclass
class Evidence:
    exit_code: int | None
    count: int
    rows: list
    error: str = ''
    process_errors: tuple[str, ...] = ()
    # File-level evidence can invalidate passes without identifying a test.
    pass_rejection: str = ''
    # Named output blocks can invalidate individual passes after reconciliation.
    rejected_cases: dict[str, str] = field(default_factory=dict)
    audit_exit: int | None = None

    def with_process(self, result):
        return replace(self, process_errors=self.process_errors + result.errors)

    def checked(self):
        # Keep the process exit and discard malformed data before it can reach
        # the report, including fields used in arithmetic or dictionary keys.
        if type(self.exit_code) is not int:
            return replace(self, exit_code=None, count=0, rows=[], error='invalid_exit_code')
        if self.audit_exit is not None and type(self.audit_exit) is not int:
            return replace(self, audit_exit=None, count=0, rows=[], error='invalid_audit_exit')
        if type(self.count) is not int or self.count < 0:
            return replace(self, count=0, rows=[], error='invalid_count')
        if not isinstance(self.rows, (list, tuple)) or not all(
                isinstance(row, (list, tuple)) and len(row) == 2 and
                all(isinstance(item, str) for item in row) for row in self.rows):
            return replace(self, rows=[], error='invalid_events')
        return self


class Ledger:
    def __init__(self, selector=None):
        self.plan = {}
        self.jobs = {}
        self.errors = []
        self.notes = {}
        self.audit_plan = {}
        self.audits = {}
        self.selector = selector

    def fail(self, shard, why, key=None):
        fields = error_fields(why) if isinstance(why, Exception) else dict(reason=why)
        self.errors.append(dict(shard=shard, case_id=key, **fields))

    def want(self, shard):
        return self.selector is None or self.selector == shard or self.selector.startswith(shard + '#')

    def add(self, shard, names, job):
        if not self.want(shard):
            return
        check(shard not in self.plan and shard not in self.audit_plan, 'duplicate_shard')
        keys = tuple(shard + '#' + name for name in names if name.strip())
        check(len(keys) == len(names) == len(set(keys)), 'duplicate_plan_id')
        check(keys, 'empty_shard')
        self.plan[shard] = keys
        self.jobs[shard] = job

    def audit(self, shard, job):
        if self.want(shard):
            check(shard not in self.audit_plan and shard not in self.plan, 'duplicate_audit')
            self.audit_plan[shard] = None
            self.audits[shard] = job

    def planned_counts(self):
        return dict(planned_shards=len(self.plan), planned_audits=len(self.audit_plan))

    def execute(self, report, checkpoint=None):
        report.update(self.planned_counts())
        if self.jobs.keys() - self.plan.keys():
            self.fail('discovery', 'unexpected_shard')
        if self.audits.keys() - self.audit_plan.keys():
            self.fail('discovery', 'unexpected_audit')
        if not self.plan and not (self.selector and self.audit_plan):
            self.fail('discovery', 'empty_plan')
        if self.selector and self.selector not in self.plan and self.selector not in self.audit_plan and not any(
                self.selector in keys for keys in self.plan.values()):
            self.fail('discovery', 'unknown_id')
            self.jobs.clear()
            self.audits.clear()
        audits, shards, runs = [], [], []
        totals = Counter()
        planned = sum(map(len, self.plan.values()))
        executed = 0

        def process_errors(shard, evidence, *, deadline):
            for code in evidence.process_errors:
                if (code == 'process_deadline') == deadline:
                    self.fail(shard, code)

        def progress(shard):
            if checkpoint:
                # Only completed shards have outcomes. Pending IDs must never
                # count as passes if the runner is killed between checkpoints.
                report.update(audits=audits, shards=shards, total=planned, executed=executed,
                              passed=totals['passed'], skipped=totals['skipped'],
                              failed=planned - totals['passed'] - totals['skipped'])
                checkpoint('executing', shard)

        for shard in self.audit_plan:
            progress(shard)
            evidence = Evidence(None, 0, [])
            try:
                check(shard in self.audits, 'missing_audit')
                evidence = self.audits[shard]().checked()
                process_errors(shard, evidence, deadline=True)
                check(not evidence.error, evidence.error)
                check(evidence.exit_code == 0 and evidence.count == 0 and not evidence.rows, 'invalid_audit')
            except Exception as error:
                self.fail(shard, error)
            process_errors(shard, evidence, deadline=False)
            audits.append(dict(shard=shard, exit_code=evidence.exit_code, executed=evidence.count))
        report['audits'] = audits
        for shard, keys in self.plan.items():
            progress(shard)
            evidence = Evidence(None, 0, [])
            try:
                check(shard in self.jobs, 'missing_shard')
                evidence = self.jobs[shard]().checked()
                process_errors(shard, evidence, deadline=True)
                actual = tuple((shard + '#' + key, status) for key, status in evidence.rows)
                run = Observation(shard, evidence.exit_code, evidence.count, actual)
                runs.append(run)
                if evidence.error:
                    seen = {key for key, _ in actual}
                    failed = next((key for key, status in actual if status != 'passed' and key in keys),
                                  next((key for key in keys if key not in seen), None))
                    self.fail(shard, evidence.error, failed)
                else:
                    reconcile({shard: keys}, [run])
            except Exception as error:
                key = getattr(error, 'case_id', None)
                if key not in keys:
                    seen = {key for key, _ in evidence.rows}
                    key = next((key for key in keys if key[len(shard)+1:] not in seen), None)
                self.fail(shard, error, key)
            if evidence.pass_rejection:
                self.fail(shard, evidence.pass_rejection, keys[0] if len(keys) == 1 else None)
            process_errors(shard, evidence, deadline=False)
            counts = Counter(k for k, _ in evidence.rows)
            statuses = dict(evidence.rows)
            cases = {}
            missing, duplicates = [], {}
            for key in keys:
                raw = key[len(shard)+1:]
                occurrences = counts.pop(raw, 0)
                if not occurrences:
                    missing.append(key)
                elif occurrences > 1:
                    duplicates[key] = occurrences
                state = statuses.get(raw) if occurrences == 1 else None
                if state == 'passed' and raw in evidence.rejected_cases:
                    self.fail(shard, evidence.rejected_cases[raw], key)
                    state = 'failed'
                if state == 'passed' and evidence.pass_rejection:
                    state = 'failed'
                state = state if state in ('passed', 'skipped') else 'failed'
                cases[key] = state
                totals[state] += 1
            # Only unplanned, potentially sensitive names remain. Count their
            # events without publishing the names or conflating them with repeats.
            unexpected = sum(counts.values())
            extras = unexpected + sum(n - 1 for n in duplicates.values())
            executed += evidence.count
            shards.append(dict(shard=shard, exit_code=evidence.exit_code, expected=len(keys),
                               executed=evidence.count, events=len(evidence.rows), extra_events=extras,
                               missing_ids=missing, duplicate_ids=duplicates, unexpected_events=unexpected,
                               cases=cases))
            if evidence.audit_exit is not None:
                shards[-1]['audit_exit'] = evidence.audit_exit
                if evidence.audit_exit and not (evidence.pass_rejection or evidence.error):
                    self.fail(shard, 'audit_exit')
        if not self.errors and self.plan:
            try:
                reconcile(self.plan, runs)
            except CoverageError as error:
                self.fail(error.shard, reason(error), error.case_id)
        report.update(total=sum(totals.values()), passed=totals['passed'], failed=totals['failed'],
                      executed=sum(s['executed'] for s in shards),
                      skipped=totals['skipped'], shards=shards, notes=self.notes, errors=self.errors,
                      first_failure=self.errors[0] if self.errors else None,
                      ok=bool(totals['passed']) and not self.errors and not self.selector)
