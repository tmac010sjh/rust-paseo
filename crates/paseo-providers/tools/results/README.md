# W2.1 Pi Provider 第 8 轮验收证据

对应 PRD：[rp-2a-provider-pi.md](../../../../docs/prd/rp-2a-provider-pi.md) §11–12；实现提交 `b4d0596`，优化前实现 `cbc4dbb`。本目录只包含隔离测试的脱敏输出，不包含真实凭据、模型请求头、原始会话文件或图片数据。

[checks.json](checks.json) 记录 10 个顺序步骤及退出码，全部为 0：格式、指定 providers 测试、所有 targets 的 Clippy、release 基准构建、真实 Pi 探针构建、三个原版 Oracle、真实 Pi mock 端到端对拍、三轮串行基准。所有 Cargo 命令使用 `CARGO_INCREMENTAL=0` 与 `/dev/shm/rust-paseo-wt-rp-2a-provider-pi`。

[tests.log](tests.log) 中 36 项测试通过，覆盖 JSON/RPC 启动、UTF-8 增量、工具运行中输出与结果、异常退出、有限帧/队列、进程组后代回收、满队列取消与 Drop、24 并发会话及 24 并发常驻会话、原生文件恢复、成功/失败/超时目录各 48 读者 Singleflight、首次读者取消及失败缓存。新增用例把按类型分发后的 payload 重新送入完整 wire schema，验证文本、思考、turnId 及各种非空工具错误值；已有 21 组工具 Oracle 继续逐字段一致。目录超时测试使用统一 3s 预算，避免高并发下 Python 尚未写入 spawn 记录就被 500ms 截止杀死的假阴性。

[oracle.log](oracle.log)、[protocol_oracle.log](protocol_oracle.log)、[live_oracle.log](live_oracle.log) 均匹配只读 `@getpaseo/server@0.18.2`：4 组 launch、4 组 inspect、5 条语义时间线、5 组 retry/settled 边界、21 组完整工具、3 组失败诊断，以及原版完整 runtime/session 对 fake Pi 的同进程两轮。

[real_pi_smoke.json](real_pi_smoke.json) 记录真实 Pi CLI **1.7.0** 经 Rust 和原版 v0.18.2 适配器运行的结果。各自同一进程完成两轮，关闭后由原生 session 文件恢复第三轮；恢复前后 session identity 在探针内严格相等。所有 6 次请求仅访问 `127.0.0.1:0` 分配的临时 mock SSE，生成的模型配置使用虚拟 key，最小环境不继承主机认证。mock 逐次检查用户历史从 1 条增长到 3 条，双方文本和终止事件一致，inspect 均为 `pi / xc/gpt-6.1-sol / max`（含 `modeId:null`）。报告省略随机 native ID、临时路径及诊断输出。复现命令见 [Provider README](../../README.md)。

工具映射对比的最终原始样本见 [pi_tools_compare.json](pi_tools_compare.json)，优化前三轮见 [pi_tools_compare_before.json](pi_tools_compare_before.json)。每个独立进程处理 **5,000 轮 × 21 个工具生命周期 = 210,000 个事件**；每组按 Node → Rust 顺序串行重复三次。Rust 使用 release。输入先解析，再测映射和 JSON 序列化；Rust 还执行正式 payload schema 校验，Node 使用原版 helper 的参数/结果 Zod 校验。工具图片只剥离、不落盘；不启动 Pi 或模型。JSON 数字拼写可能不同，语义另由 Oracle 验证。

| 最终样本 | Node 墙钟 ms | Rust 墙钟 ms | Node RSS KiB | Rust RSS KiB |
| --- | ---: | ---: | ---: | ---: |
| 1 | 8,190.58 | 33,241.28 | 153,724 | 5,796 |
| 2 | 8,968.68 | 52,220.79 | 154,008 | 5,812 |
| 3 | 14,156.59 | 53,702.20 | 152,836 | 5,808 |
| 中位数 | 8,968.68 | 52,220.79 | 153,724 | 5,808 |

| 口径 | 优化前 Rust | 最终 Rust | 同组原版 Node |
| --- | ---: | ---: | ---: |
| 进程墙钟中位数 ms | 108,305.74 | 52,220.79 | 8,968.68 |
| 映射循环中位数 ms | 108,077.98 | 52,030.24 | 7,361.58 |
| 每进程 P99 的中位数 ms（整轮 21 个工具） | 125.94 | 96.99 | 33.19 |
| 进程 RSS 中位数 MiB | 5.71 | 5.67 | 150.12 |

本机样本中，移除外层重复 schema 校验后，Rust 墙钟中位数相较优化前观测提速 **2.07×**；与原版 Node 相比，最终 Rust 墙钟仍慢 **5.82×**，映射循环慢 **7.07×**。Rust RSS 相对 Node 降低 **96.22%**。共享主机负载导致耗时明显波动（完整原始样本均保留）；这些是观察值，不能解释为固定部署收益。

墙钟采用父进程单调时钟，包含 benchmark 可执行文件启动和模块加载。主机没有 `/usr/bin/time`，RSS 改为确认 exec 后每 1ms 采样 Linux `/proc/<pid>/status` 的 VmHWM，排除 Python 启动器内存；kernel 高水位在采样之间保留，但最终未采样间隔仍可能漏过峰值。每条样本保留采样次数，最终报告另保留二进制、输入、Provider 源码 SHA-256 与架构。

本交付完成 Provider 范围的功能与隔离端到端验收。工具 helper 的 P99 是一整轮 21 个工具的耗时，不是 WS 请求 P99；此结果不验收 daemon 的 50 并发客户端延迟或完整系统 RSS。daemon/官方客户端/Noise 与 W2.2 共享 actor 的合流接线由下游集成项目完成。
