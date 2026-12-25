"""Frozen single-site counterexamples. No optional/equivalent rows in this panel."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Case:
    key: str
    module: str
    old: str
    new: str
    test: str
    # Exact left/right from the named assert_eq!, not a substring of a panic.
    observed: str
    expected: str

    @property
    def package(self):
        return 'providers' if self.module in ('session', 'translate') else 'storage'

    @property
    def path(self):
        return f'crates/paseo-{self.package}/src/{self.module}.rs'

    @property
    def target(self):
        return 'invariant_provider' if self.package == 'providers' else 'invariant_storage'

    @property
    def test_path(self):
        return f'crates/paseo-{self.package}/tests/{self.target}.rs'


WRITER = 'timeline_writer'
INDEX = 'timeline_index'
CREATION = 'creations'
GUARD = 'if self.terminal.is_some() {\n            return vec![];\n        }\n        '
CASES = (
    # Receipts: local write vs native admission, identity, RPC and batch order.
    Case('A1', 'session',
         'pending.insert(id, Pending { kind: "prompt", reply: ack, deadline: Instant::now() + limits.request_timeout });',
         'let _ = ack.send(Ok(json!({})));', 'rejected_after_write', 'true', 'false'),
    Case('A2', 'session', 'if data["agentInvoked"] == false {', 'if data["agentInvoked"] == true {',
         'no_native_turn', 'true', 'false'),
    Case('A3', 'session', 'if let Some(turn) = &active && turn.prompt_identity.borrow().is_none() {',
         'if let Some(turn) = &active {', 'first_identity', 'Some("steer")', 'Some("first")'),
    Case('A4', 'session', '''match self.request("clear_queue", json!({})).await {
            Ok(_) => {}
            Err(ProviderError::Rpc(message)) if message == "Unknown command: clear_queue" => {}
            Err(error) => return Err(error),
        }''', '', 'accepted_abort', '["prompt", "abort"]', '["prompt", "clear_queue", "abort"]'),
    Case('C1', 'session', '&& !(a.interrupted.is_some() && pending.values().any(|p| p.kind == "abort"))',
         '', 'rejected_abort', '[Canceled]', '[Completed]'),
    Case('C2', 'session', 'turn.interrupted = Some(Instant::now() + limits.request_timeout);',
         '', 'accepted_abort', '[Completed]', '[Canceled]'),
    Case('C3', 'translate', GUARD + 'let mut out = vec![];', 'let mut out = vec![];',
         'late_frames', '1', '0'),
    Case('C4', 'translate', GUARD + 'self.terminal = Some(TurnStatus::Failed);',
         'self.terminal = Some(TurnStatus::Failed);', 'late_failure', '2', '0'),
    Case('C5', 'translate', GUARD + 'self.terminal = Some(TurnStatus::Canceled);',
         'self.terminal = Some(TurnStatus::Canceled);', 'repeated_cancel', '1', '0'),
    Case('A5', WRITER, 'rows.push(row);', 'rows.insert(0, row);',
         'committed_batch', '[3, 2, 1]', '[1, 2, 3]'),
    # Persistence: two independent CAS axes, actual write, publication boundaries.
    Case('D1', WRITER, 'expected != head', 'expected > head', 'stale_head', 'true', 'false'),
    Case('D2', WRITER, 'expected != cached.snapshot.control.generation',
         'expected < cached.snapshot.control.generation', 'wrong_generation', 'true', 'false'),
    Case('D3', WRITER, 'storage_write!("append.write", file, &bytes)?;', '',
         'committed_batch', '0', '3'),
    Case('D4', WRITER, 'cached.snapshot.head = rows.last().expect("nonempty batch").seq;', '',
         'committed_batch', '0', '3'),
    Case('D5', WRITER, 'cached.snapshot.complete_len += bytes.len() as u64;', '',
         'committed_batch', 'false', 'true'),
    # Pagination: hot row filter, limit, index block edge, trimmed seam, tail.
    Case('P1', INDEX, 'if row.seq >= start_seq {', 'if row.seq > start_seq {',
         'hot_range', '[4, 5]', '[3, 4]'),
    Case('P2', INDEX, 'while rows.len() < limit {', 'while rows.len() <= limit {',
         'hot_limit', '[1, 2]', '[1]'),
    Case('P3', INDEX, 'batch.last_seq < start_seq', 'batch.last_seq <= start_seq',
         'block_edge', '[129, 130]', '[128, 129]'),
    Case('P4', 'timeline', 'let remaining = limit - rows.len();', 'let remaining = limit;',
         'archive_seam', '[3, 4, 5, 6]', '[3, 4, 5]'),
    Case('P5', 'timeline', 'page.rows.reverse();', '', 'tail_cut', '[6, 5, 4]', '[4, 5, 6]'),
    # Resources: retained descriptor lock, live and expired leases, owned/orphan claims.
    Case('R1', WRITER, 'let _ = FileExt::unlock(self.0);', '', 'file_locks', 'false', 'true'),
    Case('R2', CREATION, 'if lease_exists && lease.is_none() {', 'if lease_exists && lease.is_some() {',
         'live_lease', 'false', 'true'),
    Case('R3', CREATION, 'if age >= ttl {', 'if age > ttl {', 'expiry_edge', 'true', 'false'),
    Case('R4', CREATION, 'if is_identity(owner) && receipt_path(inner, owner).try_exists()? {',
         'if !is_identity(owner) && receipt_path(inner, owner).try_exists()? {',
         'live_claim', '0', '1'),
    Case('R5', CREATION, 'remove_optional(&entry.path())?;\n            report.removed_claims += 1;',
         'report.removed_claims += 1;', 'orphan_claim', '1', '0'),
)
