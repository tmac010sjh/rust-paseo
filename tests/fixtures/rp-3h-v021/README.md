# rp-3h v0.21.0 只读合同夹具

对应需求：[rp-3h PRD](../../../docs/prd/rp-3h-latest-v021-compat.md) §3–8。

这些文件是后续 Protocol / Daemon / CLI 实现的对照合同。它们不表示 Rust 已实现相应 RPC，也不改变 server_info.features。

| 文件 | 内容 | 复测入口 |
| --- | --- | --- |
| `inventory.json` | 两版五包 JS 文件差异、版本和摘要、所有公开 Session 消息/schema/feature/capability、SDK 方法、Daemon 分发、静态 CLI 字符串 | `node scripts/rp-3h-upstream-inventory.mjs --check` |
| `contracts.json` | 38 个选定 v0.21.0 根 schema 及依赖的 Zod DAG；保留默认值、检查、transform 与 strip/passthrough，边以 SHA-256 引用 | 同上 |
| `cases.json` | 46 组手写正/反例；密码用例仅使用删除/null，不存任何密码或凭据 | 同上 |
| `oracle-results.json` | 两版真实 Zod 的可用性、接受/拒绝、规范化输出或错误 path/code | 同上 |
| `cli-help.json` | 两版真实 CLI 各 65 项核心 help 的完整输出和差异；临时显式 --home，无 action | `node scripts/rp-3h-cli-help-oracle.mjs --check` |
| `behavior-results.json` | 真实 v0.21.0 helper 的 9 组归档、9 组工具策略、8 组旧 rewind epoch/cursor 输出 | `node scripts/rp-3h-behavior-oracle.mjs --check` |

全部脚本运行在工作树根目录。`--check` 发现差异立即失败；需要审阅基线变更后才可 `--write` 重生成。默认只读安装路径见脚本开头，可以通过相应 `PASEO_UPSTREAM_OLD` / `PASEO_UPSTREAM_NEW` 或 CLI root 环境变量指向另一个只读副本。版本必须严格匹配 v0.18.2 / v0.21.0。

`inventory` 的 `core_review` 表示待核对核心范围，不代表已经支持；沿用历史 Protocol 导出器的额外 OOS 排除，并把全部排除消息继续列入差异记录。Schema 函数源码指纹是变更探测，不是语义等价证明。CLI bundle 文件改名和静态字符串也不能直接代表新增核心命令；真实 help 树和后续 SDK/CLI 全链路才是语义依据。

Relay 的跨语言测试入口仍为 `cargo test --locked -p paseo-relay -j 1 --test node_interop -- --nocapture`，分别调用两版真实模块与 Cargo 构建的 Rust JSONL peer；只用临时 HOME 和 stdio，无 sockets。Cargo 环境必须设置 `CARGO_INCREMENTAL=0` 和任务专用 `CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat`。预研全部结果见 [本轮脱敏证据](../../../docs/validation/rp-3h-round1.json)。
