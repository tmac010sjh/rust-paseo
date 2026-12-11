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
2. 对照 Node `session/workspace-provisioning/workspace-provisioning-service.js` 与 `workspace-registry.js`：持久化随机 `prj_…` 为 host 内稳定主键；相同活动项目的重复/并发添加和 daemon 重开返回同一 ID，不按显示名或 remote 分配 ID。所选子目录保留独立项目身份，不折叠成 Git 根。真实路径别名归一化；已存在的旧根项目/ID 和未知存储字段保持兼容。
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

## 进度与证据

第 1 轮阶段一：已实现 Node 顺序的合法子协议回选并保持 hello 鉴权；项目分配保留选中目录，按资源队列持有至持久提交，确定性选择已有 ID，刷新 kind 不重分配 ID，Agent placement 使用项目 ID；directory/worktree workspace 支持稳定项目引用及子目录，显式错误引用和 workspace ID 冲突在分配前拒绝。Git 外部变更仍遵循既有短 TTL / 重开刷新合同。`cargo test --locked -p paseo-daemon --test hosted_client_compat -j 1` 已通过 4 项集成测试（含 24 个并发真实 WS 项目添加、重开与 Git 子目录 worktree）；此时尚未打开两个 features。首次全新 target 编译正常，测试中立即 Git init 遇到既有缓存，改为重开后验证而非绕过 Singleflight。

尚需整包回归/Clippy/fmt 与最终固定 SHA。阶段二只读 Node v0.18.2 实际对拍已通过（`docs/validation/rp-3g-node-oracle-round1.json`）：两种密码策略各 15 个 Upgrade case、严格 WS open、原版 SDK 12 并发添加、独立子目录、workspace FK、Agent placement ID、错误目录和持久化重开全部匹配。真实 Chromium 已在不拦截 WS 的空白页面验证三种 hello 凭据，并从未修改的官方页面 direct 连接进入 Workspaces；关闭 features 时如预期出现原能力提示。公开 bundle SHA-256 为 `7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2`，`useOpenProject` / `useAddProjectHosts` 同时要求两个 flags，`openProjectDirectly` 只调用真实 addProject 并接收 ProjectDescriptor；未发现需要 schema 扩展的消息差异。完成上述合同实现与测试之后才启用 `projectAdd` / `stableProjectIdentity`，继续页面真实提交验证。

专属测试、Oracle 和证据均使用 `rp-3g` 命名，不改其他任务历史证据。最终交接记录固定 SHA、命令和实测边界；无性能测量时不声明 P99/RSS 或收益达标。
