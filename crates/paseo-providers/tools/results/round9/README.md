# W2.1 Pi Provider 第 9 轮自动验收修复

对应 PRD：[rp-2a-provider-pi.md](../../../../../docs/prd/rp-2a-provider-pi.md) §13；修复提交 `063f27c`。本轮只调整测试，没有修改 Provider 运行时、生产请求预算或 fake Pi 的协议行为。

外层自动验收在 24 常驻会话用例的 `open_session` 首次 `get_state` 阶段返回 `Timeout`。旧用例使用普通小规模 fake 测试的 2 秒请求预算，涵盖 24 个 Python 进程的启动和调度；该预算比 `ProviderLimits` 的生产默认 15 秒短。修复让此并发用例使用生产默认预算，其他用例继续沿用原来的 2 秒预算，包含无响应 RPC 与未完成 abort 的失败/回收验证。

并发断言得到加强：24 个会话全部握手后才通过有界同步屏障，随后各执行三轮独立消息。每个会话都校验实际 inspect 为 `pi / xc/gpt-6.1-sol / max`，每轮消息内容必须精确一致；最终核对 24 条启动记录、24 个不同 PID，并逐个确认进程已退出。屏障与并发流接收的测试等待预算均为有限的 30 秒。没有降低并发数、串行化测试或在失败时自动重试。

[checks.json](checks.json) 保存 9 个顺序验证步骤，全部退出 0。所有 Cargo 命令均使用 `CARGO_INCREMENTAL=0` 和 `CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi`，测试 home/session 全部位于独立临时目录，不使用网络或外部模型。

| 定向复验 | 会话数 × 每会话轮数 | 请求预算 ms | 最慢单会话启动 ms | 退出码 |
| --- | ---: | ---: | ---: | ---: |
| [1](concurrent_repeat_1.log) | 24 × 3 | 15000 | 1108 | 0 |
| [2](concurrent_repeat_2.log) | 24 × 3 | 15000 | 1005 | 0 |
| [3](concurrent_repeat_3.log) | 24 × 3 | 15000 | 689 | 0 |
| [4](concurrent_repeat_4.log) | 24 × 3 | 15000 | 1433 | 0 |
| [5](concurrent_repeat_5.log) | 24 × 3 | 15000 | 688 | 0 |

指定自动验收命令连续运行两次，均 **36 项通过、0 失败、退出码 0**，命令总耗时分别为 11.541 秒和 11.619 秒，见 [full_acceptance.log](full_acceptance.log) 与 [full_acceptance_repeat.log](full_acceptance_repeat.log)。两次都包含原本失败的并发用例和保留短预算的超时回收用例。`cargo fmt -p paseo-providers --check` 和 `cargo clippy -p paseo-providers --all-targets -- -D warnings` 也均退出 0，见 [clippy.log](clippy.log)。

本轮没有重跑或重算 release 性能数据。上一轮三轮串行基准和真实 Pi mock Oracle 原始证据保留在[上一轮报告](../README.md)；其 Provider 协议适配器源码摘要与当前源码仍一致。沿用的实测口径为：Rust 相对优化前墙钟观测提速 2.07×，相对 Node 墙钟仍慢 5.82×；RSS 采样中位数 5.67 对 150.12 MiB，降低 96.22%。这些是工具 helper 数据，不是本轮测试耗时，也不验收完整系统 WS P99 或 daemon RSS。
