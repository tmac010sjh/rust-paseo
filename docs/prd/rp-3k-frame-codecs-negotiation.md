# Wave 11 · rp-3k-frame-codecs-negotiation

## 基线与交付边界

起点 `pi-dev/merge-integration-main` 的 `ff0aa60d4082f8c7258d13c311c4b64a466bf202`。按本轮授权直接跟随只读 `target/upstream-ref/latest/node_modules/@getpaseo/` 的 protocol、client、server、relay，四包均为 v0.21.0。当前树 `docs/prd/rust-paseo-core.md` §5.2 实为 agy，历史 v0.18.2 仅作兼容对照。依据 `docs/prd/rp-3h-latest-v021-compat.md` 的遗留项，现有 schema 已包含 codec 字段，但运行时尚未协商、收发或声明。只做已鉴权 direct / Relay 数据连接上的帧传输，复用现有准入、分发、Noise 和物理写限额。无路由、脚本隧道、插件、语音或目录订阅变更。台账见 `docs/LEDGER.md`。

## 先冻结上游合同

- `protocol/dist/{messages,client-capabilities}.js`、`client/dist/{connection/index,daemon-client-core}.js` 的 `advertisedFrameCodecs`、`applyServerFrameNegotiation` 和 `server/dist/server/server/websocket-server.js` 的 `sendHelloResponse`、`frameSocket`、`createServerInfoMessage` 共同定义协商。应用 hello 文本可带 `capabilities.frame_codecs`（非空字符串组成的数组，数组可空）和独立的 `binary_chunking_v1`（仅严格 true 开启）。本地 SDK 默认省略压缩，显式列表与已安装 codec 取交集。首次 `session.message` 的 `type=status`、`payload.status=server_info` 始终以未压缩、未分片的文本发出，Relay 上该文本照常加密。实现打通后公布 `payload.features.frameCodecs=["deflate-raw"]`、`binaryChunkingV1=true`。按服务端顺序选首个共同 ID，仅当前连接生效。缺省、空、未知或大小写不匹配都保持原始编码。v0.18.2 `protocol/dist/chunked-transport.js` 已使用 `0x31`，旧端可单独协商原始分片。
- `protocol/dist/{frame-transport,node-frame-codec,websocket-message-limit}.js` 定义无状态 raw DEFLATE（Node level 4），按整条文本 UTF-8 字节或二进制计数，从 1024 B 起尝试。仅当压缩结果加 4 B **严格小于**原长才用，其他情况保留原类型。每个封装均为二进制 `[0x31, 1, kind, flags, ...非空载荷]`。kind 0 文本、1 二进制，位 1 START、2 END、4 ENCODED。压缩单帧 flags=7 只依赖 codec。其余封装还需 chunking，按 `frameBytes-4` 切片，各片保持 kind 和编码位，禁止交叉。无分片协商时可发单帧，仍受硬上限约束。普通文本与非 0x31 二进制保持原类型，重组及解压后严格校验文本 UTF-8。
- direct 发送分片阈值 512 KiB。`server/dist/server/server/websocket/encrypted-relay-socket.js`、`relay/dist/{secure-channel,protected-records}.js` 表明 Relay 采用 `maxSecuredPlaintextByteLength(wireBytes)`。先压缩、再应用分片，每个物理明文帧独立进入安全通道，protected record 内再按 Noise 上限切块并加密，最后按 `binaryCiphertext` 选择二进制或 Base64。入站逆序，先认证解密再重组、解压和投递。禁止据外层 opcode、加密模式或 `binaryCiphertext` 启用应用 codec。保持单连接有序使用 nonce。
- 上游逻辑上限 100 MiB、Relay 物理 32 MiB。本项目沿用更紧的 `message_bytes`（默认 4 MiB）和 `max_wire_bytes`（默认 8 MiB），分别限制逻辑输出、重组、解压和实际密文。保留有界会话 FIFO，每连接仅处理一条编解码任务，限制并发 CPU 工作，避免取消后继续投递。错误头、未协商帧、重复开始、无开始、类型或编码变化、插入消息、损坏或超限均终止该连接，帧协议错误关闭码 1002，不暴露内容。关闭或取消释放重组和队列，不得串线。

## 复现与脱敏证据

- 只读发布包 `protocol/dist/frame-transport.js` 的 SHA-256 为 `493a116d32bab13db9a82beb7a898d6a6806b57a1a799c1c59990d86e3b2c17a`，`node-frame-codec.js` 为 `f54adab211a385b39338e30d4f6254fce0f780c0d4bd0ef9fac0db6f97af95f3`。历史 SDK 位于 `.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/client`。两版均仅读取发布代码，测试进程使用临时 HOME，不依赖用户登录和本机常驻服务。
- `cargo test --locked -p paseo-protocol --test frame_transport -j 1` 覆盖 1023/1024 字节、不可压缩回退、UTF-8 跨片、类型隔离、非法标志与序列、截断和解压硬限额。合成 1 MiB 输出在等长限额内成功，少一个字节就拒绝。Rust 使用纯 Rust `miniz_oxide` level 4，互操作按双方解码后的内容和类型判断，不要求与 zlib 逐字节相同。
- `cargo test --locked -p paseo-daemon --test relay_bridge_e2ee -j 1 frame_codecs` 在声明前后均通过 4 项，补入 Base64 交叉验证后共 5 项。隔离回环数据连接使用合成握手密钥。384 KiB 合成请求 ID 在 96 KiB 密文预算下，双向均至少 3 个 ENCODED 应用帧，首个应用帧超过单个 Noise 块容量，逐帧认证解密后复原原文，后续小 RPC 正常。另测无 codec 的 protected 客户端、仅 codec、仅分片、未知 ID、损坏或超限时单连接关闭。
- `cargo test --locked -p paseo-daemon --test frame_codecs -j 1` 的真实 Node SDK 直连测试通过 4 种配置。v0.21.0 显式协商时验证 1200 KiB 合成 ID 的压缩分片和禁用分片时的 flags=7 单帧，默认本地连接保持文本。v0.18.2 还原无压缩位的原始分片。观察器只检查帧类型和头部，首个 hello、server_info 及后续小消息均为文本。
- `cargo test --locked -p paseo-daemon --lib -j 1 transport::framing` 用受控 LocalServer 验证二进制 JSON、预序列化推送和普通消息有序交付、提前封装拒绝、服务端未声明时回退，以及编解码并发名额耗尽时关闭连接、丢弃半包。每个连接只等待当前消息，最多 4 个阻塞池作业。取消后已开始的 CPU 作业保留名额至完成，结果随连接丢弃。原有会话通道仍按条数限流，帧层没有另建等待解码的消息队列。

## 第三轮补验范围

- 在同一隔离回环 Relay 数据路径，增加 `binaryCiphertext=false` 的受保护握手。验证外层全为 Base64 文本时，应用层仍能凭 `hello` 和 `server_info` 共同协商 `deflate-raw`，首个状态解密后为原始文本，压缩请求和回复解密后为 `0x31` 二进制帧。与已有二进制密文、无 codec 的用例交叉验证。
- 外层复验在 600 秒内仍处于编译阶段。复用本任务独立磁盘 target 完成全量验收，使用同一条命令再测已有产物下的总耗时与退出码。保留全部测试、单线程设置和外层限时。
- 全量复验的既有 `timeline_content` 字节预算用例在等待超限响应关闭时超时，单独重跑又出现控制连接 `BrokenPipe`。该夹具在启动 Relay 连接后同步生成 240 行大消息，控制连接可能在测试端接受前耗尽 10 秒握手期限。将合成历史与预期页的构造提前到监听前，复用相同合成字节。保留逻辑和密文 96 KiB 限额、完整超限关闭与健康连接断言，以及原生产和测试超时。

## 工作区最终验收结果

- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3k-frame-codecs-negotiation RUST_TEST_THREADS=1 cargo test --locked --workspace -j 1` 退出码 0。补入 Base64 用例后的代码提交 `5a465cffaf2a560e7279f6741a1d1c83c488d033` 在 124 个测试套件和文档测试中共 888 项通过、0 项失败、0 项忽略。该次耗时 744 秒，其中 Cargo 编译检查耗时 0.38 秒，超出外层 600 秒限时。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3k-frame-codecs-negotiation cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings` 退出码 0。Cargo 输出一条清单提示：`paseo-providers` 声明了未使用的 `paseo-storage` 依赖。
- `cargo fmt --all -- --check` 退出码 0。
- 第五轮中，外层限时前仍在编译。沿用原专用 target 补编译 7 个工作区包，原命令共耗时 1122 秒，退出码 0。编译阶段 9 分 51 秒，124 组结果（含 9 组文档测试）报告的耗时合计 517.53 秒，888 项全部通过，未过滤或忽略用例。严格 Clippy、fmt 均再次退出 0。Clippy 完成后，在默认 Cargo 环境用相同参数附加 `--no-run` 检查缓存，Cargo 报告 0.57 秒，无需编译。脱敏退出码与耗时保存在专用 target 的 `round5.Li7wr5vB/{test,clippy,fmt,cache}.result`。

## 第六轮限时复核

- 固定代码 `5a465cffaf2a560e7279f6741a1d1c83c488d033`，后续至 `a261cc2` 仅更新本 PRD。复核上游四包版本与两份 codec 文件摘要均与基线一致。版本化配置中去除本任务后，剩余 18 项任务及全局设置与 `ff0aa60` 完全相同。
- 专用 target 的 `round5.Li7wr5vB/verify.result` 记录退出码 124、耗时 600 秒。Cargo 准备阶段 5.38 秒，无重新编译。已完成 112 组、870 项通过，0 失败、忽略或过滤，运行到 `paseo-storage` 的 `timeline_rewind` 时超时。15 项帧专项均已通过，含 5 项 Protocol、4 项 Daemon 单测、1 项双版本 SDK 测试和 5 项 direct / Relay 集成。该次超时单独记录，888 项全量通过来自同目录的 `test.result`。对应 `verify.log` 和 `test.log` 的 SHA-256 分别为 `8715685fc661a46f0e9048b4089320bca1d5bd8b73c8e9ebb80b7d0e353e16c6`、`9bda745dbae821cc0017db3771bb8656d14bbe355b44237a07aab1e32c80854e`。
- 第六轮首次执行时，前轮 `cache.log` 所列 `debug/build/vt100/c1cd0bcb1086eed7/out/vt100-c1cd0bcb1086eed7` 已缺失，Cargo 重新编译 `vt100`、`paseo-daemon` 和 `paseo-cli`。未确认缓存失效原因。独立临时 HOME 使用同一专用 target，可先用 `cargo test --target-dir "$CARGO_TARGET_DIR" --locked --workspace -j 1 --no-run` 补齐产物，再按原命令和 600 秒限时复验。预编译不计为测试通过。
- 第六轮结果保存在专用 target 的 `round6.zrHaP0dr/`。首次 `verify.result` 在编译阶段达到 600 秒，退出 124。随后 `compile.result` 用 142 秒补齐 115 个测试程序，退出 0。在提交 `5454d0b4e297948444d6425a04368f06a5ea1da9` 换用新临时 HOME 执行原命令，Cargo 准备耗时 1.06 秒，未重新编译。`accept.result` 记录 600 秒退出 124。`accept.log` 的 SHA-256 为 `7d346e75624e6d30024274c9e81cf0a59b31ecd8de636dcd8a70e9b5b28c6c5d`。已结束的 110 组累计 594.85 秒，共 859 项通过，含全部 15 项帧专项。超时时正在运行 `paseo-storage` 的 `timeline_prompts`。
- 单独补跑 `-p paseo-storage --test timeline_prompts --test timeline_retirement --test timeline_rewind --test timeline_switch`、`-p vt100 --lib`、`--workspace --doc`，三次均用 `cargo test --target-dir "$CARGO_TARGET_DIR" --locked -j 1` 和 `RUST_TEST_THREADS=1`。`tail-storage.result`、`tail-vt.result`、`tail-doc.result` 均退出 0，分别通过 26、1、2 项。仅统计完整套件，排除超时前 `timeline_prompts` 已通过的 3 项重复记录。逐组核对套件、测试名和结果，110 组与补跑的 14 组合计 888 项通过，与第五轮单次完整成功记录一致。分次结果不代表限时验收通过。
- 最终限时复测通过。确认 115 个测试程序均存在后，固定提交 `aeebeadf85ab968e76844658365f23ef3f591828`，在新临时 HOME 用原命令单次执行，保留 600 秒限时、单线程和所有用例。`round6.zrHaP0dr/final.result` 记录退出 0、耗时 528 秒，含 Cargo 准备 0.47 秒。124 组共 888 项通过，0 失败、忽略或过滤，包含全部 15 项帧专项。逐组核对测试名和结果与第五轮完整成功记录一致。`final.log` 的 SHA-256 为 `ad01dba7dd3d8cf13581d90ccaeeb6d2d4952ea062df2e2f02848ac123e354b6`。本轮仅更新 PRD，严格 Clippy 和 fmt 沿用同一代码版本的第五轮结果。缓存缺失或共享主机负载变化仍可能导致超时。

## 第七轮验收回归

- 外层验收在 Daemon 离线测试 `provider_dispatch::cancel_and_archive_reap_process_groups_and_permit_a_new_turn` 读到 3 行时间线，断言要求 4 行。`fixtures/provider_peer.py` 先输出 `ready` 再记录子进程 PID。Daemon 在独立任务里消费输出并写入时间线，PID 已记录时 `ready` 仍可能在途。`stop_active` 会停止消费并使旧运行失效，未提交的回复可能被丢弃。该用例直调 dispatcher，不经过 WS 编解码。
- 仅校正 `crates/paseo-daemon/tests/provider_dispatch.rs` 中依赖首轮两行历史的取消和默认中断测试。保留子进程就绪检查，另限时等待对应 agent 首轮的 `ready` 助手消息持久化，再取消或发出替代请求。保留精确行数、重放、进程回收与新轮输出断言。生产取消逻辑、帧合同和验收命令不变。
- 基线 `d8c51a8` 的现有测试程序用 `--exact cancel_and_archive_reap_process_groups_and_permit_a_new_turn` 串行跑到第 5 次，在第 429 行复现 `3 != 4`。修复提交 `ce496b90eec10a16c5ae393ada094d3919058304` 用 `cargo test --locked --workspace --test provider_dispatch -j 1` 跑完 12 项。随后用该测试程序加 `--exact cancel_and_archive_reap_process_groups_and_permit_a_new_turn default_interrupt_waits_for_old_group_cleanup_before_starting_replacement` 串行执行 20 轮，40 次全部通过，耗时 36 秒。每次使用独立临时夹具和离线进程。
- 同一修复提交在临时 HOME 按原命令执行 `cargo test --locked --workspace -j 1`，单线程、专用 target、`CARGO_INCREMENTAL=0`，退出 0，耗时 534 秒，含 Cargo 准备 0.43 秒。124 组共 888 项通过，0 失败、忽略或过滤。逐组核对测试名和结果与第六轮完整通过记录一致，含全部 15 项帧专项。工作区严格 Clippy 与 fmt 退出码均为 0，仍有前述 `paseo-providers` 清单提示。
- 专用 target 的 `round7.Qmd19J3g/` 保存基线复现日志、修复后各次验证日志及退出码。`baseline.log`、`repeat.log`、`test.log` 的 SHA-256 分别为 `c153a93c311336dbb3b07f7518bc3e724378198b36f9d91295b20a3e1f2eba59`、`7b531f76cfff2b8f0a3f041ee42d66d7b90f92fb0b68156019b463ddd446db07`、`e0c3b66b742e18d372d89a901d67c5bbb00eacf706c45b860be83e88eb562783`。

## 验收

用纯 Rust 边界测试及只读发布包交叉验证收发。临时 home、随机回环端口和合成数据覆盖新旧协商、回退、首次状态、1024 B/多字节边界、原始与压缩分片、应用二进制、坏帧、预算、取消和隔离。经真实 direct 与隔离 Relay protected 数据路径复验后才开放能力。禁止访问生产、外网、真实模型与凭据。只在专用磁盘 `target/wt-rp-3k-frame-codecs-negotiation` 设置 `CARGO_INCREMENTAL=0`，运行 `RUST_TEST_THREADS=1 cargo test --locked --workspace -j 1`、`cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings`、`cargo fmt --all -- --check`。提交并交接固定 SHA 和脱敏结果。
