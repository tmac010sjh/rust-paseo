"""Compare independently planned case IDs with normalized, per-process evidence."""

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class Observation:
    shard: str
    exit_code: int
    executed: int  # Framework summary, not inferred from the event stream.
    outcomes: tuple[tuple[str, str], ...]  # Keep duplicates until reconciliation.


class CoverageError(ValueError):
    """Only expose identifiers known to the plan, never arbitrary child output."""

    def __init__(self, reason: str, shard: str | None = None, case_id: str | None = None):
        super().__init__(reason)
        self.shard = shard
        self.case_id = case_id


def reconcile(plan: dict[str, tuple[str, ...]], runs: Iterable[Observation]) -> int:
    """Return the verified pass count, or reject at the first discrepancy.

    IDs must already be namespaced by the discovery adapter. Each mandatory
    shard is nonempty; compile-only targets are not test evidence.
    """
    if not plan:
        raise CoverageError('empty_plan')
    known = set()
    for shard, ids in plan.items():
        if not shard.strip() or not ids:
            raise CoverageError('empty_shard', shard)
        for case_id in ids:
            if not case_id.strip() or case_id in known:
                raise CoverageError('invalid_plan_id', shard, case_id)
            known.add(case_id)

    pending = plan.copy()
    for run in runs:
        shard = run.shard
        if shard not in plan:
            raise CoverageError('unexpected_shard')
        if shard not in pending:
            raise CoverageError('duplicate_shard', shard)
        ids = pending.pop(shard)
        expected = set(ids)
        if type(run.exit_code) is not int or run.exit_code != 0:
            failed = next((key for key, status in run.outcomes
                           if key in expected and status != 'passed'), None)
            raise CoverageError('process_exit', shard, failed)
        if type(run.executed) is not int or run.executed <= 0:
            raise CoverageError('invalid_count', shard)
        if run.executed != len(run.outcomes):
            raise CoverageError('count_mismatch', shard)
        seen = set()
        for case_id, status in run.outcomes:
            if case_id not in expected:
                raise CoverageError('unexpected_id', shard)
            if case_id in seen:
                raise CoverageError('duplicate_id', shard, case_id)
            if status != 'passed':
                raise CoverageError('not_passed', shard, case_id)
            seen.add(case_id)
        if seen != expected:
            missing = next(key for key in ids if key not in seen)
            raise CoverageError('missing_id', shard, missing)
    if pending:
        raise CoverageError('missing_shard', next(iter(pending)))
    return len(known)
