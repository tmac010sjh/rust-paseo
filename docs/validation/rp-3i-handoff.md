# rp-3i Provider 目录交接

范围与合同以 `docs/prd/rp-3i-provider-catalog-compat.md` 为准。基线是集成分支 `c7ab283`，只读参考 rp-4c `ace0677` 的 round8 失败证据，未合入 rp-3h/rp-4c。固定实现提交为 `9861608c28b411533fad8832d8b541582d41e5c1`，后续交付提交只整理本任务文档与证据；最终门禁结果见同目录 `rp-3i-rust-catalog-final.json`。最终交付分支 SHA 同时写入外部 handoff JSON。

覆盖的公共消息：

| 请求 / 事件 | 结果 |
| --- | --- |
| `list_provider_models_request` | Pi、Claude、Codex、Antigravity 各自真实协议发现；失败返回 error，不制造模型 |
| `list_provider_modes_request` | Pi 空 modes 是上游真实合同；其他 Provider 只返回现有执行器支持的模式子集 |
| `list_available_providers_request` | 非启动式可执行文件可用性检查；不等于认证或模型可用 |
| `get_providers_snapshot_request` | 全量 entries，ready/error/unavailable 均为已结束状态；可带 cwd |
| `refresh_providers_snapshot_request` | 输入先校验；选择 Provider/cwd 强制刷新；无 cwd 刷新 home 和已缓存的现存 cwd；空 providers 表示全部；结束后 ACK，页面再 get |
| `providers_snapshot_update` | 同一个公共鉴权连接的完整快照推送；有界队列、慢端独立关闭、停止后释放接收器；防止较早读取晚完成后反向推送 |
| `list_provider_features_request` / `provider.controls.list.request` | Pi 无额外不支持设置时如实返回空 controls/features；其他组合明确兼容错误 |

`server_info.features` 只增加 `providersSnapshot` / `providersSnapshotCwd`。缓存属于固定 home/config 的单 daemon 实例，按 Provider/规范 cwd 分片；Singleflight 合并同键查询和并发刷新，共用 Agent 进程预算。取消一个等待者不取消其他等待者；公共 dispatch 只对连接内目录请求监听停止信号，断连可排空该等待者，之后 daemon shutdown 取消探针。SDK 断连曾导致临时 daemon 停机超时，修复前脱敏失败证据保留于 `rp-3i-node-catalog-disconnect-before-fix.json`。探针超时、失败或 daemon shutdown 后回收进程组再释放预算。只有 `provider_runs::catalog_launch` 的可信配置/预算只读访问，未改运行、切换、队列、归档、workspace 或 timeline 逻辑。未改协议生成器、Cargo manifest/lock、AGENTS、ROADMAP 和生产配置。

复现命令（在本 worktree 执行，目标目录必须显式）：

```bash
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3i-provider-catalog-compat
export RUST_TEST_THREADS=1
cargo test --locked -p paseo-daemon -p paseo-providers -j 1
cargo clippy --locked -p paseo-daemon -p paseo-providers --all-targets -j 1 -- -D warnings
cargo fmt --all -- --check
cargo build --locked -p paseo-daemon --bin paseo-daemon -j 1
RP3I_NATIVE_CATALOG=1 RP3I_SNAPSHOT_CATALOG=1 node tests/rp-3i-node-catalog.mjs
```

Node 脚本使用真实只读 v0.18.2/v0.21.0 SDK、server 的 Pi/Codex 目录读者及 Claude SDK，所有进程均为显式离线夹具；临时 home/cwd、随机回环 direct/Noise Relay 端口，不使用真实模型、凭据和生产端点。Node 在这四个组合验证 Pi/Claude/Codex 目录、刷新、推送、失败恢复、cwd 隔离、错误输入零启动、并发去重、监听释放和 SDK 断连/挂起探针及后代回收；Antigravity 只由 Rust 显式离线夹具覆盖，正式二进制的 Node 测试将默认 agy 保持为不可用（无启动参数覆盖，断言 allowlist PATH 下不存在 agy）。Rust 另验证 config 隔离、共享 Agent 预算、取消/超时/坏帧/大输出/后代回收、缓存容量、关闭竞态及推送乱序。脚本输出只保留脱敏汇总，原始临时目录在退出时清理。

现有任务配置逐项与 `c7ab283` 对比保持不变，`scripts/pi_parallel_rust_paseo.json` 只新增本任务的完整条目。合入者应将本 ID 的条目与当前已审阅的其他任务配置一起保留，使用显式 `--config` 和监督器只读状态快照运行 `scripts/integration_gate.py plan`；不得拿本 agent 的 handoff done 代替 `status=done` 和 `last_verify_status=✅ 通过…` 的独立监督器验收。此任务不修改私有 tasks/status、不自行合入集成分支。

未覆盖项：

- Claude 上游 curated manifest/settings 合并、classifier auto；Codex full-access/auto-review；原生 effort controls。目录只发布当前可兑现子集，不修改执行器。
- snapshot compact/hash/reference、providerOptionControls、Provider diagnostics/installation/update。请求到未实现接口时返回兼容错误，不声明相应能力。
- 全量 snapshot 的首次冷读取会探测该 scope 尚未缓存的 Provider；选择性 refresh 不使其他 Provider 的已有缓存失效。没有后台自动刷新承诺。
- 官方页面完整 Playwright 生命周期仍由 rp-4c 在本任务独立验收并合入后恢复。本交付没有完整页面或生产割接通过结论。
- 未测此实现的 P99/RSS、性能提升或内存下降；测试计数和探针去重是合同验证，不是性能指标。
