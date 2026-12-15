# W4.4 官方浏览器真实模型验收

依据 [并行 PRD §17](rust-paseo-parallel-web.md#17-新增无头浏览器真实模型全场景实测任务-rp-4d-live-browser-e2e2026-12-14-用户授权)。基线 main `1fa5f2d`，在专属 `target/wt-rp-4d-live-browser-e2e` 以 `CARGO_INCREMENTAL=0 cargo build --locked --release --bin paseo-daemon --bin rust-paseo` 构建。只运行 `scripts/live_browser_e2e.mjs` 显式指定的场景，自动验收只读证据、跑离线测试。

## 边界与额度

- 每次新建临时 `--home`、合成 Git 项目、随机密码、浏览器上下文及随机回环监听端口。仅允许官方页面静态资源及本次指定的 WebSocket，拦截 6767 和其他目标，禁用 Service Worker。Relay 为本地转发器，临时密钥和 protected Noise 配对。禁止生产配置、端口、Relay 和真实工作区。
- Pi 固定 `/home/ubuntu/.local/bin/pi` 与 `a-xc/gpt-6.3-astra`。仅使用已有模型授权进行本任务对话，工作区只放合成文本，指定只读工具。禁止保存凭据、原始帧、认证表单、对话日志或异常原文。
- 先做零请求目录及页面检查。真实 `/home/ubuntu/.local/bin/agy` 仅允许 `gemini-4-hydrogen-low` 与 `--effort low`。由进程入口原子占用跨轮持久槽位，最多 **3** 次，失败也占位，严禁自动重试。计划首问和追问各一次，第 3 次仅留给修复复测。不得在 Cargo、离线检查或循环里触发真实请求。

## 实测问题记录

- `1fa5f2d` 直连 v0.21.4 目录预检中，隔离 `agy models` 正常列出 Hydrogen Low，页面却在 antigravity 旁显示警告，`listProviderModels` 报 discovery failed。`available()` 和真实会话用宿主提供的 PATH 找 `agy`，目录探测的 `SessionSpec` 默认清空环境，未显式提供 PATH 时只剩系统搜索路径，找不到私有 bin。修复仅向探测传入同一 PATH，保留显式配置与独立 HOME，不继承其他宿主环境。用临时 PATH 内的假 agy 回归。

- PATH 修复后，官方页面 v0.21.4 与 `listProviderModels` 均列出 `gemini-4-hydrogen-low`。选择器显示 Gemini 4 Hydrogen (Low)，没有单独的 effort 选择器。用页面直接发起会话，限额入口仅在缺省时补 `--effort low`，显式其他值仍拒绝。实际执行参数以限额入口二次校验为准。
- 上游 v0.21.0 `DaemonClient.advertisedFrameCodecs()` 对本地直连默认跳过压缩。官网 v0.21.4 的回环直连 hello 未提供 codec，Relay hello 提供 `deflate-raw`。两者均需看到 `server_info.features.frameCodecs` 声明和接下来的目录响应，Relay 额外断言双方能力相交。只统计页面解析后的事件类型及渲染变化，不保存帧内容。

- agy 先用 `agy-dry` 在官网预演，目录仍用 `agy models`，选择模型后将临时 bin 的对话入口替换为模拟进程，真实计数保持不变。`agy` 实测单独显式启动，首问要求模型记住随机合成码并仅回复 READY，追问不再提供该码，要求返回它。两次分别授权，第二次要求带 `--conversation`，页面与持久化时间线都需验证回答，刷新后复核。无需文件工具或第三次请求。

- 真实官网 + 隔离 release + 模拟 agy 首问在约 15 秒后触发 `rpc_error`，创建的会话随之消失。`send_prepared` 等 `wait_turn_started`，Antigravity 适配器却从未提供内部 `Action::TurnStarted`。每轮首个合法 `step_update` 或无步骤的成功 `result` 确认一次，`init`、本地写入、重复历史结果和首帧拒绝不能单独确认。保留既有启动超时及公开事件顺序。离线 mock 先等待确认再消费事件，覆盖两轮和恢复流程。

- 首次真实 agy 首问已占用 **1** 个槽位。约 15 秒后 RPC 报错，创建流程回滚，测试读取已删除会话时抛出 TypeError。用相同参数、空 stdin 隔离重现，当前本机 agy 将裸 `--print` 后的 `--input-format` 吃作 prompt，退出码 2。限额包装器仍在等待下一行，掩盖了子进程提前退出。改用显式空值 `--print=`，保持 stream-json 只从 stdin 读用户帧。空 stdin 已验证只产生 init，正常退出。离线假进程必须拒绝旧 argv，限额入口每进程仅转发一个已授权帧，及时传递子进程退出。调用数保守按已授权帧计算，首次参数拒绝仍扣一次，余下两次限于修复后首问及恢复追问。

## 运行与复核

- `node scripts/live_browser_e2e.mjs probe direct` 仅核对目录和官网选择器。`agy-dry direct` 用模拟对话验证页面，`pi direct` 与 `pi relay` 分别执行真实 Pi 场景。原始阶段统计仅打印白名单字段，截图写入专属构建目录，检查后将脱敏 WebP 收录到 `docs/validation/rp-4d-live-browser-e2e/`。
- 最终构建的 Pi 补测出现预建历史响应超过 45 秒、会话返回 error 和首问 120 秒仍在运行的情况。页面无 RPC 错误，尚无证据能定位到具体服务端原因。Pi 单独允许原生短暂错误重试（最多两次），首问与追问等待上限调到 240 秒。agy 仍无重试，保留所有失败占位。
- `agy direct` 已完成。当前任务 **3/3** 个槽位已使用，禁止重置 `agy.calls` 或再发真实 agy 对话。修复后官网直接选择 Hydrogen Low，首问、`--conversation` 恢复追问和刷新回放全部通过。记录包含首次未被 CLI 接受的尝试，不能据此推断供应商计费次数。用户见到的随机码仅为记忆验证所用的合成字符串。
- 自动验收运行 `python3 -B scripts/verify_rp_4d_evidence.py`，无需网络、模型或浏览器。校验两条 Pi 路径的关键事件、耗时与零报错，检查 agy 官网首问、恢复、回放、累计次数，以及 9 张 WebP 的内容摘要。`overall_passed` 要求每个场景至少有一次从头到尾的完整通过记录，额外失败样本另列，不拼接不同运行的阶段。额度和入口回归运行 `python3 -B -m unittest scripts.tests.test_live_approval`，用独立临时计数文件与离线假进程。

## 验收结果（2026-12-15）

- [实测报告](../validation/rp-4d-live-browser-e2e.json)记录了官网 v0.21.4 上三次完整通过的运行。Pi 直连与隔离 Noise Relay 的初始提示均为 24,357 字节，终端均从 59 行 136 列变为 40 行 90 列。Hydrogen Low 首问与恢复追问成功。三次通过记录的控制台、页面、RPC、UNSUPPORTED 和 HTTP 错误计数均为零。报告另列 8 次 Pi 未完成的运行和 1 次 agy 参数拒绝。
- 用 `7295923` 构建的两个 release 二进制的 SHA-256 均与报告一致。9 张 WebP 均通过离线校验，额度入口的 5 项单元测试全部通过。持久计数与报告一致，agy 已使用 3/3 次。
- 隔离 Cargo 回归退出码为 0。`paseo-daemon` 通过 489 项，`paseo-providers` 通过 158 项，共 647 项通过、0 项失败。按顶层测试套件统计，目录探测测试的子进程不重复计数。依赖上游 Node 安装的 `official_v021_node_sdk_and_tunnel_manager` 按默认设置忽略。

## 验收矩阵

| 路径 | 操作与通过条件 |
| --- | --- |
| 直连和隔离 Relay 各一次 | 连接前创建已有项目、工作区及历史会话。登录后目录直接出现，会话可打开。验证 Provider/模型目录、frameCodecs 协商和页面错误计数，要求零 UNSUPPORTED、零控制台错误、零未捕获异常。 |
| 两条路径的 Pi | 在真实官方页面选模型，提交约 24 KiB 初始提示，读取合成文件，核对流式文本、思考、工具卡片、答案。追问未重复给出的随机内容，刷新后仍有完整历史。 |
| 两条路径的工作区 | 页面新建 PTY 并执行命令，改变窗口前后 `stty size` 不同。页面打断运行中的请求，检查状态，归档后目录移除且 PTY 释放。 |
| Antigravity | 先核对 `listProviderModels` 及官方页面选择器。若不支持，记录实际限制，用隔离 `rust-paseo` CLI 创建。检查短问答、上下文追问、官网实时显示和刷新回放。 |

发现问题先在此记录根因，再最小修复、补离线回归、定向复测。`docs/validation/rp-4d-live-browser-e2e.json` 仅收录脱敏阶段结果、耗时、统计、实际调用数和截图引用，原始 PNG 转成 WebP 后立即删除。仅全部通过时设置 `overall_passed`，交付前运行 `python3 -B scripts/verify_rp_4d_evidence.py` 和隔离 `cargo test --locked -p paseo-providers -p paseo-daemon -j 2`。
