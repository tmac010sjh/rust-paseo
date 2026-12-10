# 独立任务文件路径台账

| 任务 | PRD | 实现 | 测试 / Oracle / 证据 | 配置 |
| --- | --- | --- | --- | --- |
| rp-3f-pr-worktree-checkout：按请求有界 PR 获取/检出后端 | `docs/prd/rp-3f-pr-worktree-checkout.md`（记录核心 PRD §5.3 / §6.1 差异） | `crates/paseo-git/src/{lib,types,runner,change_request}.rs`、`crates/paseo-daemon/src/{persistent_directory,dispatch}.rs` | `crates/paseo-git/tests/change_request.rs`、`crates/paseo-daemon/tests/pr_worktree_checkout.rs`、`crates/paseo-daemon/tests/cli_rpcs.rs`（移除已过时的不支持断言）、`scripts/rp-3f-pr-checkout-oracle.mjs`、`scripts/rp-3f-verify.py`、`crates/paseo-daemon/tests/evidence/rp-3f-*` | `scripts/pi_parallel_rust_paseo.json`（仅新增本任务） |
