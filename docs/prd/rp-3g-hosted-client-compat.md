# rp-3g：官方页面浏览器握手与稳定项目能力

## 基线、差异与范围

- 唯一开发基线：`pi-dev/merge-integration-main` / `0e80a45277992d10220fcef96153de220622b5b4`。不合入未 done 的 rp-4c 或其他来源。
- 核心 PRD `docs/prd/rust-paseo-core.md` 固定协议基线为本机只读 `@getpaseo/*` v0.18.2；官方公开页面在 rp-4c 第 7 轮为 v0.21.0。此次只追加两个已复现门槛的合同，不整体升级协议或改写官方页面。
- 只读证据：rp-4c `3d58157` 的 `docs/validation/rp-4c-{browser-upgrade,official-direct,official-relay}-round7.json` 与 `tests/cutover_{browser_upgrade,official_page}.mjs`。direct 的 101 缺少子协议回选，严格浏览器不触发 open；relay 已通过隔离密码准入，但页面要求 `projectAdd && stableProjectIdentity`，否则显示 “Update the host to add projects”。不修改这些来源文件或报告。
- 现状：`transport_http::accept` 调用 tungstenite `create_response` 后未处理子协议；项目 RPC 和原子 registry 已存在，但按 Git 根折叠选中子目录，Agent placement 用路径作为 projectKey，缺少该能力的完整合同测试。不能只打开 features。

## 最小追加合同（实现前记录）

### WebSocket

1. 保留现有 16 KiB HTTP 头预算、连接信号量、握手 deadline、帧/消息预算、部分预读帧、健康端点及 hello 准入。
2. 对照 Node `websocket-server.js::selectWebSocketProtocol`：没有配置 Node 密码时回选客户端列表的第一个协议；显式 nodeCompatible 且有密码时，回选第一个以 `paseo.bearer.` 开头的协议（允许 token 后含点，包括空 token，协议选择本身不校验密码）。无协议或无匹配者不发送选择头。多头按 HTTP 列表顺序处理。
3. 对照只读 `ws/lib/subprotocol.js`，拒绝空项、重复项、非 RFC token 字符和非法列表；必须在 101 前拒绝，不反射非法内容。回选完全独立于鉴权：所有模式继续要求 hello，并由现有 `SessionAdmission` 验证；header 不授予权限。Node 的 header 提前认证路径不属于本次追加合同。
4. 测试仅保存布尔值、状态码和静态 case 名，不保存 bearer、密码、Cookie、帧正文或浏览器存储。

### 添加项目与稳定身份

1. 真实 `project.add.request {requestId,cwd}` 添加现有目录，返回 schema 内的 `project.add.response`；错误目录返回 `project:null` / `errorCode:directory_not_found`，坏类型由既有 schema 拒绝。添加项目不隐式创建 workspace/agent，不运行 Provider。
2. 对照 Node `session/workspace-provisioning/workspace-provisioning-service.js` 与 `workspace-registry.js`：持久化随机 `prj_…` 为 host 内稳定主键；相同活动项目的重复/并发添加和 daemon 重开返回同一 ID，不按显示名或 remote 分配 ID。所选子目录保留独立项目身份，不折叠成 Git 根项目。真实路径别名归一化；已存在的旧根项目/ID 和未知存储字段保持兼容。
3. `projectId` 是 list、workspace descriptor/FK 及后续引用的权威身份；Agent 的 `ProjectPlacement.projectKey` 按 Node 使用项目 ID。ProjectDescriptor 的可选 `projectKey` 是独立的不透明分组提示，保留已持久化值；本任务不引入跨 host remote 分组迁移。
4. directory workspace 显式 `source.projectId` 须指向活动且匹配所选目录的项目；worktree 引用允许同仓库内所选子项目，保留现有 PR checkout 后端。未知/归档/不匹配 ID 或坏输入不得落下新资源；旧 SDK 不传 projectId 的路径继续可用。
5. 复用分片 ResourceLocks、Git 有界并发与 Singleflight，以及 storage 原子提交；不引入全局大锁。先完成真实实现和测试，再声明 `server_info.features.projectAdd` / `stableProjectIdentity`。协议现有 schema 已含这些字段及消息，只有发现实际缺口才最小修改生成产物。

## 验收、隔离与交付

- Rust：真实随机回环 WebSocket 回选、无协议、多值、非法列表；正确/缺失/错误 hello，证明回选不等于认证。保留健康和资源限制整包回归。
- 项目：临时 home、合成普通/Git/子目录/linked worktree、别名、重复/并发、重开后稳定、真实 RPC list/create/workspace FK、非法输入无副作用，保留旧 v0.18.2 SDK 与未知字段兼容。
- Node 只读 Oracle：隔离原版 Node 与 Rust 的严格 WebSocket 和真实 SDK 项目合同；不读取生产凭据，不访问生产 6767/relay，不改安装。
- Playwright：直接使用未修改的 `https://app.paseo.sh` 页面；只允许本次分配的隔离 loopback WebSocket，明确阻断 6767 和所有生产 relay，HTTP 仅允许官方静态资源。验证 direct open、hello 鉴权正反例及页面真实添加项目入口/提交/列表。只保留脱敏 JSON 与长边 <=1440、quality 72 的 WebP；不保存 traces、raw frames、凭据或 PNG。
- 按已读取 `~/.agents/skills/one-portal/SKILL.md` 和用户特定边界，只运行临时测试，不新增部署服务、不注册门户、不修改门户核心。
- 构建固定 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3g-hosted-client-compat`，共享四核下 `-j 1`。最终运行 Protocol/Daemon 整包测试、严格 Clippy 与 fmt；阶段提交并刷新外部 handoff。
- 配置只在 `scripts/pi_parallel_rust_paseo.json` 新增本 ID，逐项保留其他任务。合入者须先以包含本 ID 的显式配置运行 `integration_gate plan`；不能绕过 done 或监督器独立验收。本核心修复独立验收且合入之后巡检才恢复 rp-4c。完整官方页面 lifecycle 仍归 rp-4c，本任务不得宣称整体验收或可生产割接。

## 第 24 轮集成回归差异（修正前记录）

全 workspace 门禁在既有 `paseo-cli --test live` 的 `pr_checkout::cli_pr_checkout_fetches_forge_heads_refreshes_and_persists` 失败：新增 `created.path.join(selected_subdir)` 在子目录为空时给工作区持久化 `cwd` 增加末尾 `/`，而 Agent/CLI 的规范化路径没有该分隔符，破坏两者字节一致及旧根目录合同。修正要求：没有所选子目录时直接复用已创建的 worktree 根路径，仅在非空子目录时拼接；同时保留新的子目录身份、真实目录存在性检查及失败回收。使用既有 CLI PR checkout 正反例和本任务 `hosted_client_compat` 的真实子目录用例验证两条路径，不改断言、不放宽比较、不改写来源验证证据。集成后的最终树须重跑全 workspace Cargo 和严格 Clippy/fmt 门禁；失败日志与后续结果分别保存在 `target/integration/round-024/`。

### 第二次全 workspace 门禁的瞬态差异（复测前记录）

路径修复后，第二次 workspace 测试在 `diff_subscriptions::replacing_diff_slot_stops_old_repository_and_errors_can_recover` 偶发收到之前的 Git diff 快照，断言更新仓库后文件列表为空时仍见到旧文件。失败发生于 305 秒整包构建/链接共享主机负载阶段，未见该目标其他断言失败；随后使用集成 target、`RUST_TEST_THREADS=1` 对该测试进行固定单项复跑，结果通过（1 passed、5 filtered）。尚不能据此断言已确认其根因为环境时序，也不修改 diff 缓存、断言或通过阈值。必须再跑完整 workspace 门禁确认；保留第一次整包失败 JSON/log 与单项复跑终端结果，若完整重跑再失败则按真实回归继续分析并修复。第三次完整门禁中该 Diff 用例通过，但 Provider `w23_antigravity::discovery_error_and_success_ttl_expire_and_instances_do_not_share_home` 在探针计数断言得到 0 而非 1（两次返回均为错误、未输出错误类别）。该测试创建后立即执行临时脚本；同文件其他启动 helper 已包含 ETXTBSY 重试，但本次日志不足以确认原因。保留 `third-gate.{log,json}`，后续完整门禁以 `RUST_TEST_THREADS=1` 执行且不修改 Provider、期限、断言或业务合同；串行结果只能证明该实际运行配置，不能抹去并行失败样本。

## 进度与证据

第 1 轮已完成核心范围。`cb5d4d7` 实现浏览器子协议回选、严格协议列表边界、资源队列内的稳定项目分配、精确子目录项目身份、workspace FK 和 Agent placement；`7670a78` 加入 Node v0.18.2 差分 Oracle、隔离 Playwright 驱动和页面合同测试；`365a587` 保存官方页面成功验收的脱敏 JSON/WebP。

验证结果：

- 固定命令 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3g-hosted-client-compat RUST_TEST_THREADS=1 cargo test --locked -p paseo-protocol -p paseo-daemon -j 1`：通过，Protocol 11+5 项，Daemon 全部集成目标全绿；专属 `hosted_client_compat` 4 项全绿。
- `CARGO_INCREMENTAL=0 ... cargo clippy --locked -p paseo-protocol -p paseo-daemon --all-targets -- -D warnings`：通过。
- `CARGO_INCREMENTAL=0 ... cargo fmt --all -- --check`：通过。
- `tests/rp-3g-node-oracle.mjs`：通过。Node v0.18.2 与 Rust 两种密码策略下的 15 个握手 case、严格 WebSocket open、12 并发 project.add、独立子目录、workspace FK、Agent placement 项目 ID、错误目录无副作用、旧 Node CLI project create/list、daemon 重开身份全部一致。
- `tests/rp-3g-hosted-browser.mjs`：通过。Chromium 159、官方 v0.21.0 页面、direct 鉴权正反例、严格子协议、真实 Add project 页面入口和提交、服务端 list、无隐式 workspace、daemon 重开后项目身份稳定；网络证据为 1 次允许的本次随机 loopback WS 和 1 次阻断的非目标 WS，未触碰 6767/relay。
- 官方 bundle SHA-256：`7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2`。证据只保留 `docs/validation/rp-3g-*.json` 和压缩 WebP；未保存凭据、Cookie、raw frame 或 PNG。

这两个能力在合同和独立验证完成后才声明：`server_info.features.projectAdd: true`、`stableProjectIdentity: true`。未修改协议 schema/生成产物，因为现有 v0.18.2 schema 已覆盖实际消息。未进行性能/RSS/SLO测量，未宣称性能收益。完整官方页面 agent/send/terminal/stop/archive/reconnect 生命周期和正式割接仍由 rp-4c 负责，不在本任务完成声明内。
