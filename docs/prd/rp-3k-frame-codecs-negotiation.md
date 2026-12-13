# Wave 11 · rp-3k-frame-codecs-negotiation

## 基线与交付边界

起点 `pi-dev/merge-integration-main` 的 `ff0aa60d4082f8c7258d13c311c4b64a466bf202`。按本轮授权直接跟随只读 `target/upstream-ref/latest/node_modules/@getpaseo/` 的 protocol、client、server、relay，四包均为 v0.21.0。当前树 `docs/prd/rust-paseo-core.md` §5.2 实为 agy，历史 v0.18.2 仅作兼容对照。依据 `docs/prd/rp-3h-latest-v021-compat.md` 的遗留项，现有 schema 已包含 codec 字段，但运行时尚未协商、收发或声明。只做已鉴权 direct / Relay 数据连接上的帧传输，复用现有准入、分发、Noise 和物理写限额。无路由、脚本隧道、插件、语音或目录订阅变更。台账见 `docs/LEDGER.md`。

## 先冻结上游合同

- `protocol/dist/{messages,client-capabilities}.js`、`client/dist/{connection/index,daemon-client-core}.js` 的 `advertisedFrameCodecs`、`applyServerFrameNegotiation` 和 `server/dist/server/server/websocket-server.js` 的 `sendHelloResponse`、`frameSocket`、`createServerInfoMessage` 共同定义协商。应用 hello 文本可带 `capabilities.frame_codecs`（非空字符串组成的数组，数组可空）和独立的 `binary_chunking_v1`（仅严格 true 开启）。本地 SDK 默认省略压缩，显式列表与已安装 codec 取交集。首次 `session.message` 的 `type=status`、`payload.status=server_info` 始终以未压缩、未分片的文本发出，Relay 上该文本照常加密。实现打通后公布 `payload.features.frameCodecs=["deflate-raw"]`、`binaryChunkingV1=true`。按服务端顺序选首个共同 ID，仅当前连接生效。缺省、空、未知或大小写不匹配都保持原始编码。v0.18.2 `protocol/dist/chunked-transport.js` 已使用 `0x31`，旧端可单独协商原始分片。
- `protocol/dist/{frame-transport,node-frame-codec,websocket-message-limit}.js` 定义无状态 raw DEFLATE（Node level 4），按整条文本 UTF-8 字节或二进制计数，从 1024 B 起尝试。仅当压缩结果加 4 B **严格小于**原长才用，其他情况保留原类型。每个封装均为二进制 `[0x31, 1, kind, flags, ...非空载荷]`。kind 0 文本、1 二进制，位 1 START、2 END、4 ENCODED。压缩单帧 flags=7 只依赖 codec。其余封装还需 chunking，按 `frameBytes-4` 切片，各片保持 kind 和编码位，禁止交叉。无分片协商时可发单帧，仍受硬上限约束。普通文本与非 0x31 二进制保持原类型，重组及解压后严格校验文本 UTF-8。
- direct 发送分片阈值 512 KiB。`server/dist/server/server/websocket/encrypted-relay-socket.js`、`relay/dist/{secure-channel,protected-records}.js` 表明 Relay 采用 `maxSecuredPlaintextByteLength(wireBytes)`。先压缩、再应用分片，每个物理明文帧独立进入安全通道，protected record 内再按 Noise 上限切块并加密，最后按 `binaryCiphertext` 选择二进制或 Base64。入站逆序，先认证解密再重组、解压和投递。禁止据外层 opcode、加密模式或 `binaryCiphertext` 启用应用 codec。保持单连接有序使用 nonce。
- 上游逻辑上限 100 MiB、Relay 物理 32 MiB。本项目沿用更紧的 `message_bytes`（默认 4 MiB）和 `max_wire_bytes`（默认 8 MiB），分别限制逻辑输出、重组、解压和实际密文。保留有界会话 FIFO，每连接仅处理一条编解码任务，限制并发 CPU 工作，避免取消后继续投递。错误头、未协商帧、重复开始、无开始、类型或编码变化、插入消息、损坏或超限均终止该连接，帧协议错误关闭码 1002，不暴露内容。关闭或取消释放重组和队列，不得串线。

## 验收

用纯 Rust 边界测试及只读发布包交叉验证收发。临时 home、随机回环端口和合成数据覆盖新旧协商、回退、首次状态、1024 B/多字节边界、原始与压缩分片、应用二进制、坏帧、预算、取消和隔离。经真实 direct 与隔离 Relay protected 数据路径复验后才开放能力。禁止访问生产、外网、真实模型与凭据。只在专用磁盘 `target/wt-rp-3k-frame-codecs-negotiation` 设置 `CARGO_INCREMENTAL=0`，运行 `RUST_TEST_THREADS=1 cargo test --locked --workspace -j 1`、`cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings`、`cargo fmt --all -- --check`。提交并交接固定 SHA 和脱敏结果。
