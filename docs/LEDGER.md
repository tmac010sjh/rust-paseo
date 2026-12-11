# 独立任务文件路径台账

| 任务 | PRD | 实现 | 测试 / Oracle / 证据 | 配置 |
| --- | --- | --- | --- | --- |
| rp-3i-provider-catalog-compat：Provider 目录公共 RPC 与选择器解阻 | `docs/prd/rp-3i-provider-catalog-compat.md`（v0.18.2 / v0.21.0 目录合同） | `crates/paseo-daemon/src/provider_catalog.rs`、`dispatch.rs`、`lib.rs`、`provider_runs.rs`（仅配置/预算访问） | `crates/paseo-daemon/tests/provider_catalog.rs`、`tests/rp-3i-*`、`docs/validation/rp-3i-*` | `scripts/pi_parallel_rust_paseo.json`（仅新增本任务） |
| rp-3g-hosted-client-compat：浏览器握手与稳定项目能力 | `docs/prd/rp-3g-hosted-client-compat.md`（核心 v0.18.2 / 官方 v0.21.0 最小合同） | `crates/paseo-daemon/src/{transport_http,transport,auth,auth_admission,persistent_directory,dispatch}.rs` | `crates/paseo-daemon/tests/hosted_client_compat.rs`、`tests/rp-3g-*.mjs`、`docs/validation/rp-3g-*` | `scripts/pi_parallel_rust_paseo.json`（仅新增本任务） |
| rp-3f-pr-worktree-checkout：按请求有界 PR 获取/检出后端 | `docs/prd/rp-3f-pr-worktree-checkout.md`（记录核心 PRD §5.3 / §6.1 差异） | `crates/paseo-git/src/{lib,types,runner,change_request}.rs`、`crates/paseo-daemon/src/{persistent_directory,dispatch}.rs` | `crates/paseo-git/tests/change_request.rs`、`crates/paseo-daemon/tests/pr_worktree_checkout.rs`、`crates/paseo-daemon/tests/cli_rpcs.rs`（移除已过时的不支持断言）、`scripts/rp-3f-pr-checkout-oracle.mjs`、`scripts/rp-3f-verify.py`、`crates/paseo-daemon/tests/evidence/rp-3f-*` | `scripts/pi_parallel_rust_paseo.json`（仅新增本任务） |
