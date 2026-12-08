# W2.2 Claude / Codex Provider 验证

对应需求：[`docs/prd/rust-paseo-core.md` 第 5 节](../../../docs/prd/rust-paseo-core.md)。本目录只覆盖 W2.2 Provider 适配器，不代表 Daemon、官方客户端或中继的整体验收。

`ProviderRegistry::new()` 已注册 `ClaudeCodec` 与 `CodexCodec`。调用方创建 `SessionSpec`，等待 `Ready` 后发送 `Command::Send`，消费 `ProviderEvent`；收到 `PermissionRequest` 后使用同一个 request ID 回复。每个会话只运行一个前台 turn，调用方应生成唯一的本地 turn ID。`PersistenceUpdated` 提供可序列化的 `ResumeHandle`，调用方负责保存并在后续启动时放入 `SessionSpec.resume`；适配器不访问生产存储目录。

Claude 使用双向 stream-json，支持 default、acceptEdits、plan 和 bypassPermissions，映射文本、思考、工具、权限及结果；对部分流、assistant 和 result 快照去重。Codex 使用 `app-server` stdio RPC，完成初始化、创建/恢复线程、发起/中断 turn、审批和事件关联；数字/字符串 RPC ID 保持类型，不把 resume 历史或其他 thread/turn 的事件发到当前 turn。Codex 最终 agentMessage 快照补齐尚未流式发送的后缀。

共享 Tokio actor 使用独立进程组、独立有界队列及 watch 控制通道，没有全局状态锁。关闭和 Drop 终止本会话进程组；Linux 下作为 subreaper 仅按该进程组回收后代。stderr 只累计字节数，不保存内容。握手使用 `handshake_timeout`；中断使用 `shutdown_timeout` 作为等待终止事件的预算，超时关闭会话。未主动关闭时，stdout EOF（包括零码退出）和退出后排空超时均报告会话失败；已读到的合法尾帧保留，已完成 turn 不重复结束。出错后 `ExitReport.error` 优先保留原始协议/超时原因，挂起请求归零。

资源边界：默认 queue_capacity 为 64，默认 Claude 帧上限为 4 MiB，Codex 为 128 MiB（对齐本机原版 Codex transport 的大线程恢复上限）。单个 turn 的流式内容、尚未绑定 native turn 的缓冲、权限/工具/消息数量均有限制；近期完成 turn / result ID 的去重窗口为 256。合法的大帧可能使 RSS 高于小消息基准，部署方可按工作负载调低 `max_frame_bytes`。慢消费者不会阻塞进程清理；关闭后的尾部事件只保留到 `shutdown_timeout`，接收端须及时消费，最终清理结果通过 `close()` 的 `ExitReport` 返回。

## 自动测试

```bash
CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2b-provider-claude-codex \
cargo test -p paseo-providers
```

三个真实目标共 25 个测试：

- `w22_claude`：四种权限模式、新建和恢复后的双向对话、权限允许/拒绝/取消、重复快照、中断与复用、状态字节上限、受管理参数保护。
- `w22_codex`：四种权限模式、审批 ID 类型、恢复及历史隔离、5 MiB 恢复帧、恢复失败/ID 不匹配、提前到达事件、缺省 thread/turn 上下文的关联与隔离、无 turnId 的重试/失败通知、最终消息快照、未知服务端 RPC、可选扩展噪声及缓冲字节上限。
- `w22_runtime`：握手失败/超时、非法和截断/超长帧、空闲/活动/完成后三阶段的 EOF/零码退出/异常退出（两 Provider 共 18 种组合）、尾帧保留、stderr 洪泛、进程组与 stubborn 后代清理、Drop、满事件队列、停止读取 stdin、明确背压错误、忽略中断的截止时间、12 个并行会话隔离。

测试对端 `tests/support/mock_peer.py` 会检查适配器实际发出的协议报文。stdin 背压用例等待对端读到 2 MiB 大帧的 32 字节前缀并写入隔离标记后，才开始验证 2 秒关闭预算；不以固定 sleep 猜测 writer 状态。每次在临时目录复制为可执行文件，HOME、CODEX_HOME、cwd、TMPDIR 都在隔离目录内；不调用真实模型、不消耗 API、不使用网络端口。

release 模式使用同一组测试：

```bash
CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-2b-provider-claude-codex \
cargo test -p paseo-providers --release
```

## 离线 Oracle 与三轮串行对比

```bash
CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-2b-provider-claude-codex \
cargo build -p paseo-providers --release --example w22_probe

python3 crates/paseo-providers/validation/run_w22.py \
  --rust-bin /home/ubuntu/ws/project/rust-paseo/target/wt-rp-2b-provider-claude-codex/release/examples/w22_probe \
  --turns 1000
```

也可在 worktree 根目录执行 `python3 crates/paseo-providers/validation/verify_w22.py`，顺序完成格式、debug 测试、Clippy、release 测试、release 探针构建和三轮 Oracle；最终退出码与源码 SHA-256 写入 `w22-checks.json`。编译较慢时可在后台运行并查看重定向日志，避免用外层短超时反复中断编译。

脚本串行执行三轮，每轮分别启动 Rust 和 Node 的 Claude / Codex 会话；每个进程完成同样的本地 mock 对话。Claude Node 端只读加载已安装的 `@anthropic-ai/claude-agent-sdk` ProcessTransport/Query；Codex Node 端只读加载 `@getpaseo/server` 的 `CodexAppServerClient`，不是手写 Node 协议解析器。每个完成 turn 的文本、思考、工具数、权限数与完成结果必须与 Rust 一致。可通过 `--node-modules` 指定不同安装位置。

本机基线为 `@getpaseo/server` 0.18.2、Claude SDK 0.3.326。Codex 对拍向量交替覆盖显式 turnId、仅 threadId 及省略两者的根线程通知；该行为对应原版 `ItemTextDeltaNotificationSchema` / `TurnErrorNotificationSchema` 的可选上下文字段，显式其他 thread/turn 的通知仍须忽略。共享向量对 Claude 使用 `\u2028`/`\u2029` JSON 转义，因为该 SDK 的读行器会拆分原样 Unicode 行分隔符；Codex 保留原样 U+2028。SDK 的 `--permission-mode=default` 与 Rust 的双参数形式等价。

wall 时间包括进程启动、Node 模块加载、mock 启动、全部轮次和关闭；RSS 为适配进程的 `/proc/self/status` VmHWM，不含两端相同的 Python mock 子进程。每个 turn 的耗时包括本地进程管道、mock 调度及 mock 写入隔离目录的测试报文。P99 使用 nearest-rank `ceil(n*0.99)-1`，保留全部排序后的原始耗时。对比不能推导真实模型推理速度、完整 Paseo AgentSession 或 Daemon 的收益。

首组 100 turn × 三轮的结果保存在 `w22-results-initial.json`，包括一次 Rust Codex 最大耗时 77.923 ms。首组旧下标算法实际取到了最大值，已如实改名 `max_turn_ms`，不把它称作 P99，也未删除这组结果。正式长样本与最终检查结果见同目录的 JSON 证据。

第 7 轮最终实现提交为 `6bea4f1`（包含 `d375346` 的意外 EOF 修复与 `98c0bb6` 的背压用例同步）。修复前，新增退出矩阵在 `Claude/idle_exit` 复现 `ExitReport { code: Some(0), error: None }` 且没有 `SessionFailed`；修复后两 Provider 共 18 种 EOF/退出场景均通过。Codex 缺省上下文回归覆盖新建、resume、提前到达通知、显式外部 ID、无 turnId 的失败通知及可选扩展噪声。

最终 `w22-checks.json` 记录格式、debug 25 项、Clippy `-D warnings`、release 25 项、release 探针构建及 Oracle 六步退出码均为 0；15 个 Rust/Python/Node 源文件 SHA-256 与本版源码一致。`w22-results.json` 的三轮串行长样本包含 12 个隔离适配进程，每进程 1,000 turn，共 12,000 个完成 turn（6,000 对 Rust/Node 语义投影）。全部匹配预期，Rust 关闭时 pending_count 均为 0。每个进程的 1,000 个原始延迟和 nearest-rank P99 均已核对。

| Provider | Rust wall 中位数 | Node wall 中位数 | Rust 耗时变化 | Rust / Node RSS 峰值中位数 | RSS 降幅 | Rust 三轮 P99 范围 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Claude | 4,814.22 ms | 6,896.67 ms | -30.2%（1.43×） | 3.95 / 94.30 MiB | 95.8% | 5.93–77.42 ms |
| Codex | 4,696.16 ms | 4,665.30 ms | +0.7% | 4.00 / 69.75 MiB | 94.3% | 19.94–91.07 ms |

这些中位数来自相同向量下的三轮全部样本；不能把 Claude 的 wall 改善套用到 Codex。采样时共享主机 load average 约 22–31，调度差异明显，原始慢轮次全部保留。Rust 六个进程的 RSS 峰值均低于 4.1 MiB，但 P99 未稳定低于 50 ms，尚不能证明核心 PRD 中整套 Daemon 的延迟/RSS 目标；本证据完成的是 W2.2 功能、离线对拍和性能对比范围。
