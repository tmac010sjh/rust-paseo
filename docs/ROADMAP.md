# rust-paseo 并行开发路线图（ROADMAP）

采用 4 个 Wave、共 **14 个独立并行子项目 + 1 个常驻主干合入任务 = 15 项任务**，沿用 `rust-atool` 的 git worktree 隔离开发 + 客观对拍验收 + 蜂群圆桌攻坚工作流。

## Wave 1：核心底座与协议对拍（零前置依赖，可全并发）
1. `rp-1a-protocol-schema` (`crates/paseo-protocol`)：从本机 `@getpaseo/protocol` 提炼完整核心消息类型（Hello/Auth、Agent CRUD/Timeline/Stream、Project/Workspace、Terminal、Git/Diff、Error Envelope），带双向 JSON 序列化 golden tests。
2. `rp-1b-relay-noise-e2ee` (`crates/paseo-relay`)：纯 Rust 实现与 `@getpaseo/relay` 字节级兼容的 Noise 握手、对称/加密状态机、`EncryptedChannel`、`protected-records` 与 Base64 帧编解码，带与本机 Node `@getpaseo/relay` 的跨语言互通测试。
3. `rp-1c-storage-index` (`crates/paseo-storage`)：兼容 `~/.paseo/` 目录结构的配置加载、密钥读写、Agent/Project/Workspace 原子持久化、分片内存索引、Timeline 日志读写与 `creations/` 自动 TTL 清理引擎。
4. `rp-1d-git-worktree-service` (`crates/paseo-git`)：有界异步 Git/Worktree/Branch/Status/Diff 引擎与 Singleflight 去抖缓存，解决高 worktree 数量下 watcher 超时风暴。
5. `rp-1e-pty-terminal` (`crates/paseo-pty`)：纯 Rust 原生 PTY 终端会话管理器（创建、写入、resize、环形回放缓冲、并发订阅与进程组清理）。

## Wave 2：三大核心 Provider 适配器（依赖 Wave 1 协议与存储）
6. `rp-2a-provider-pi` (`crates/paseo-providers`)：`pi` Provider 完整适配器（`--mode json`/RPC 流式事件解析、provider/model/thinking 校验、取消/超时/进程组回收、兼容 `pi-paseo-rollover` 与 `PI_OFFLINE=1`）。
7. `rp-2b-provider-claude-codex` (`crates/paseo-providers`)：`claude`（`stream-json` 与权限模式）及 `codex` Provider 适配器与统一 `AgentProvider` trait、Singleflight 模型目录刷新缓存。

## Wave 3：高并发 Daemon 引擎、Relay 传输与纯 Rust CLI（依赖 Wave 1–2）
8. `rp-3a-daemon-ws-core` (`crates/paseo-daemon`)：多线程 Tokio 本地 WS + Unix Socket 服务端、`AgentManager` 分片状态机、订阅扇出广播、连接鉴权与 `local-credential` 校验。
9. `rp-3b-daemon-relay-bridge` (`crates/paseo-daemon`)：接通 `paseo-relay` 出站长连接中继（`yalerx.culab.top` / `pd-*.culab.top`）、断线退避重连、心跳保活与远端客户端高优先级调度。
10. `rp-3c-rust-cli` (`crates/paseo-cli`)：纯 Rust 单二进制 `paseo` CLI（`run`/`ls`/`logs`/`inspect`/`send`/`stop`/`archive`/`workspace`/`project`/`daemon`/`status`/`host`/`import`），全量支持 `--json`/`--format`/`--host`/`--home` 与低延迟 Unix Socket 复用。
11. `rp-3d-daemon-lifecycle-supervisor` (`crates/paseo-daemon`)：`paseo daemon start/stop/status/restart` 进程托管、PID 文件、日志轮转、优雅停机、断电恢复与孤儿 Agent 回收。

## Wave 4：跨语言互通、官方客户端闭环与极限压测（依赖 Wave 3）
12. `rp-4a-node-client-compat-e2e`：使用本机真实 `@getpaseo/client` 与原版 `paseo` CLI 对接 `rust-paseo` Daemon，验证全部核心操作 100% 互通。
13. `rp-4b-high-concurrency-bench`：50 并发客户端 + 20 req/s 短连接轮询 + 10 活跃流式 Agent 压力测试，对比原版 Node Paseo 的 P50/P99 延迟、CPU 与 RSS，并压榨性能至目标（P99 < 50ms、RSS < 35 MiB）。
14. `rp-4c-cutover-readiness-pack`：隔离端到端 `app.paseo.sh` + Relay 验证脚本、只读 `~/.paseo` 迁移演练工具、一键灰度切换与秒级回滚方案（不触碰生产直至用户明确授权）。

## 常驻主干合入
15. `merge-integration-main`：监听已完成子项目分支，自动冲突消解、合入 `main` 并执行全 workspace `cargo test` 门禁。
