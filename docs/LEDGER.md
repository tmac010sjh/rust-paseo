# 独立任务文件路径台账

| 任务 | PRD | 实现 | 测试 / Oracle / 证据 | 配置 |
| --- | --- | --- | --- | --- |
| rp-3h-latest-v021-compat：v0.21.0 核心协议、Relay 与 RPC 兼容 | `docs/prd/rp-3h-latest-v021-compat.md`（记录总 PRD 版本/章节差异与预研边界） | `crates/paseo-relay/src/{channel,lib}.rs`、`crates/paseo-relay/README.md`；Protocol / Daemon / CLI 接线待 rp-3g 合入 | `crates/paseo-relay/tests/{channels.rs,node_interop.rs,node_interop.mjs}`、`crates/paseo-daemon/tests/relay_bridge_e2ee.rs`（仅 Relay 篡改帧夹具）；`scripts/rp-3h-{upstream-inventory,cli-help-oracle,behavior-oracle}.mjs`、`tests/fixtures/rp-3h-v021/`、`docs/validation/rp-3h-round1.json`（本轮门禁摘要） | 不改任务配置与 feature 声明；使用任务专用磁盘 target |
| rp-3f-pr-worktree-checkout：按请求有界 PR 获取/检出后端 | `docs/prd/rp-3f-pr-worktree-checkout.md`（记录核心 PRD §5.3 / §6.1 差异） | `crates/paseo-git/src/{lib,types,runner,change_request}.rs`、`crates/paseo-daemon/src/{persistent_directory,dispatch}.rs` | `crates/paseo-git/tests/change_request.rs`、`crates/paseo-daemon/tests/pr_worktree_checkout.rs`、`crates/paseo-daemon/tests/cli_rpcs.rs`（移除已过时的不支持断言）、`scripts/rp-3f-pr-checkout-oracle.mjs`、`scripts/rp-3f-verify.py`、`crates/paseo-daemon/tests/evidence/rp-3f-*` | `scripts/pi_parallel_rust_paseo.json`（仅新增本任务） |
