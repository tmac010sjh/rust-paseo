# rp-3i：Provider 目录公共 RPC 兼容

## 来源与核心需求

- 基线：`pi-dev/merge-integration-main` 的 `c7ab283`；核心 PRD `docs/prd/rust-paseo-core.md` 的 Provider / 公共 Session RPC 要求仍有效。
- 只读问题来源：rp-4c `ace0677` 的 `docs/validation/rp-4c-official-{direct,relay}-round8.json`。两条路径均 `HOSTED_PROVIDER_CATALOG_UNAVAILABLE`，选择器持续 Loading；该来源未合入。
- 不合入未 done 的 rp-3h/rp-4c，不修改它们的 workspace、归档、队列、切换、timeline 或历史证据。完整页面生命周期和生产割接不在本任务验收范围。

## 真实版本合同与差异

对照只读安装：

- v0.18.2：`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/{client,server,protocol}`。
- v0.21.0：`/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/paseo-0.21.0/node_modules/@getpaseo/{client,server,protocol}`（与只读 `target/upstream-ref/latest` realpath 一致）。
- 两版 `client/dist/daemon-client-core.js` 和 `server/dist/server/server/session/provider/provider-catalog-session.js` 的以下请求/响应合同相同。v0.21 在 refresh snapshot / installation refresh 前额外失效 availability；不因此整体升级协议。

| RPC | 输入 / 成功合同 | 错误合同 |
| --- | --- | --- |
| `list_provider_models_request` | provider、可选 cwd、requestId；response 含 provider/models/error:null/fetchedAt/requestId。模型 id 是 Provider 的运行时可接受 ID，Pi 为 upstream/id，外层 provider 为 pi | 对应 response 含 error，不附伪造 models |
| `list_provider_modes_request` | 同上；modes 包含实际支持的 id/label；Pi 上游明确 modes:[] | 对应 response 含 error，不伪造模式 |
| `list_available_providers_request` | providers:[{provider,available,error?}]、fetchedAt、requestId | 单 Provider 失败不伪装 available；结果不等价于已认证或模型可用 |
| `get_providers_snapshot_request` | 可选 cwd/ifNoneMatch；本实现返回完整 entries、generatedAt、requestId，无 loading 占位 | 发现失败明确标 error/unavailable，不包装为空目录的成功 |
| `refresh_providers_snapshot_request` | 可选 cwd/providers；刷新后 ACK，完整 entries 随后可 get 并推送 | 全部输入先校验；错误 cwd/provider 零启动；单 Provider 失败记录在 snapshot entry |
| `providers_snapshot_update` | 连接内完整 entries 与 generatedAt；仅目录改变时推送 | 慢读者/广播滞后关闭单连接，不阻塞其他会话 |
| `list_provider_features_request` | draftConfig(provider/cwd/model/modeId 等)；features/error/fetchedAt | 未实现的能力返回兼容错误；Pi 的 upstream listControls 为 controls:[]，可在无未支持选项时如实转换 features:[] |
| `provider.controls.list.request` | 与 features 相同 draftConfig；仅对真实已实现 controls 返回成功 | 不发布未实现的 providerOptionControls 特性 |

现有协议已包含上述消息及模型/模式类型，复用校验，不修改生成器。官方静态包 hash 对照表明选择器由 `server_info.features.providersSnapshot` 门控，且打开时触发 get snapshot。当前已实现全量快照 pull、refresh ACK/re-fetch 与连接内完整推送，可兑现 `providersSnapshot` / `providersSnapshotCwd`；不声明 compact/hash/reference、providerOptionControls 等未实现能力。

Provider 发现分别处理：Pi 复用 `PiProvider::catalog` 的 get_available_models/get_state；Antigravity 复用 `AntigravityCatalog` 的 models/help；Claude 调用原生 SDK initialize 模型枚举，Codex 使用 app-server 无 thread 的 initialize/model-list/config-read。Claude/Codex 仅公布执行器能兑现的 modes 子集，不公布原生 effort controls；上游 curated Claude manifest/settings 不是本任务承诺的一部分，不伪造静态模型。尚未实现的接口须报兼容错误，并在交接中列出。

只读对照发现与已处理差异：

- Claude `providers/claude/model-discovery.js` 在无 prompt 的 SDK 初始化上调用 `supportedModels()`，禁用持久化、tools、MCP 和 hooks；既有 native 运行 codec 尚无目录结果接口，本任务以独立 native_catalog codec 补齐。真实 server 的 `fetchCatalog` 另有版本化 curated manifest 与隔离 settings 合并，不能直接搬静态模型或把探测失败当成功。
- Codex `providers/codex-app-server-agent.js::fetchModelsFromAppServer` 依次 app-server 初始化、`model/list`、`config/read`，关闭连接，不创建 thread。真实 server modes 为 `auto`、`full-access`，版本允许时另有 `auto-review`；当前 `parse_permission_mode` 只兑现部分旧别名，`full-access` 尚不被接受。Claude `auto` 也不能等同 default。必须在目录中只公布可兑现的真实模式，不能绕过本任务禁止修改切换/运行逻辑的边界。这些属于现有执行器与上游合同差异，本任务只实现可兑现子集，不擅改 provider_runs 执行路径。

## 实现边界与生命周期

- 主要新增 `crates/paseo-daemon/src/provider_catalog.rs`、专属 Rust/Node 测试和夹具；dispatch/lib 只做必要接线。provider_runs 只允许提供可信配置与共享进程预算的只读访问。
- 对现有 Pi 发现/退出路径的必要修正：缺失或非数组 models 必须失败，不能回退 `[]`；正常关闭后按独立进程组 reap 后代，不能因 leader 已退出留下僵尸。相关路径 `crates/paseo-providers/src/{pi,process}.rs`。
- 缓存属于单个固定 home/config 的 daemon 实例，键包含 provider 和规范 cwd；限制键数及输出大小。复用 Singleflight，失败可重试；不持锁跨 I/O，不加全局大锁。
- Provider 路径、环境、进程预算、超时均来自可信 `ProviderLaunchConfig`，请求不能指定可执行文件/env。目录查询不发送 prompt、不创建 Agent/workspace，不读取生产凭据。
- 同键并发查询共享发现。单个请求取消不破坏其他等待者；共享发现仍须在期限内关闭进程组、释放预算。daemon shutdown 拒绝新发现、等待在途发现清理，不遗留子进程。
- 输入在副作用前校验；未知 Provider、相对/不存在 cwd、无效 draft 或不支持选项不能启动进程。
- 所有 RPC 通过同一已鉴权 SessionDispatcher 供 direct / Relay 使用，不建旁路。

## 验收合同

1. 临时 home/cwd 和显式离线可执行夹具，随机回环端口，绝不访问生产 6767、生产 relay、真实模型或真实凭据。
2. Rust：models/modes/features/available/snapshot 正反例；同键并发去重、cwd/config 隔离、失败重试、超时/输出限额/取消与关闭回收、共享运行预算、未知 Provider 与错误输入零启动零持久化副作用。
3. Node：真实 v0.18.2 与 v0.21.0 SDK 分别经 direct / 本地 Noise relay 验证已覆盖目录 RPC、响应 Schema 和显式错误；只读真实 server oracle 对照 Provider 合同，保留可复现脚本与脱敏 JSON。
4. 固定 `CARGO_INCREMENTAL=0`、`CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3i-provider-catalog-compat`、`RUST_TEST_THREADS=1`、`-j 1`；daemon/providers 整包 `cargo test --locked`、严格相关 Clippy、fmt。
5. 配置保留其他任务并收录本 ID。合入者使用包含本 ID 的显式配置生成 `integration_gate plan`，保留 done 与监督器独立验收门禁。固定 SHA 交付，rp-4c 在独立验收合入后恢复页面测试。

## 第二阶段实现合同（先于代码）

- 新增 `crates/paseo-providers/src/native_catalog.rs`，专用于 Claude / Codex 的无 prompt 目录初始化，复用现有 `spawn_session` / Codec 进程组运行时，不启用运行会话的 thread/start、Send、resume、MCP 或 hooks。上层仍复用同一个 ProviderCatalog Singleflight 和 Agent 共享预算。
- Codex：显式 `app-server`，initialize → initialized → model/list → getUserSavedConfig → 必要时 config/read（两版 server 的配置偏好顺序）。仅从真实 data 数组提取模型，不把缺失 data 解释为成功空目录；处理分页 nextCursor、重复游标与模型去重，限制页数、模型数及累计 stdout 字节。配置读取的显式 RPC 错误与上游一致可降级到另一个读取接口或仅采用 model/list 的默认项（偏好并非模型证据），但缺失/损坏的成功配置帧必须失败；目录 model/list 本身的错误不得降为空。
- Claude：stream-json initialize，显式 `--no-session-persistence`、空 tools、空 strict MCP 配置、禁用 hooks，initialize control_response 中读取 SDK supportedModels 同源的 models 数组。模型 ID 使用 CLI 可接受的 value，不搬 curated manifest 或本机 settings；这是与上游版本化精选目录的明确子集差异。
- 输出只保留公共模型 ID、label、description、默认项等已校验字段，不缓存 account/settings/原始诊断。不公布 Claude/Codex thinkingOptions：现有执行器尚未兑现对应 effort，留给独立运行能力任务。
- 模式子集：Claude 发布 plan/default/acceptEdits/bypassPermissions，排除 classifier auto；Codex 只发布 auto（现有 Default 的 on-request/workspace-write），排除尚不接受的 full-access 与 auto-review。不修改 provider_runs 执行/切换逻辑。
- 环境与现有运行器保持一致：daemon 继承 host PATH/locale 等可信启动环境，再应用 ProviderLaunchConfig.env，强制 HOME/CODEX_HOME/CLAUDE_CONFIG_DIR 为当前 daemon 的 provider-home；测试进程只接收显式 allowlist 离线环境。原生探针复用 host supervisor（若已配置）以及相同回收路径。
- 新增离线夹具验证初始化顺序、无 prompt/thread、Claude MCP/hooks/持久化隔离、Codex 配置优先级/分页、坏帧/缺失数据/进程失败/重试、跨 Provider/cwd 隔离、取消与回收。两版真实 SDK/server oracle 对照已兑现子集；完整 snapshot refresh/push 的结论另行记录后再实现。

## 当前阶段与未覆盖项

基于离线 Provider 子集完成 models/modes、available、snapshot 全量拉取、features/controls、刷新与完整 snapshot 推送。四个 Provider 目录均按各自真实协议取得；未知/不可兑现项明确错误，不制造模型。`providersSnapshot` 和 `providersSnapshotCwd` 只在完整 entries 拉取/刷新/推送通过双 SDK 后声明；不声明压缩/hash/reference、providerOptionControls、诊断/安装及原生 effort 能力。

首阶段实测：9 个专属 Rust 用例通过（24 同键请求只启动 1 次 Pi，cwd/config 隔离，错误输入零启动，失败 TTL 重试，超时/超大输出/取消和后代回收，取消单个等待者保留共享成功，以及运行中的 Agent 占满唯一预算时目录零启动、取消后目录恢复）；真实 v0.18.2/v0.21.0 SDK 在 direct 与本地 protected Noise Relay 的四个组合均通过。Node server 真实 PiRpcAgentClient 与 ProviderCatalogSession 配合注入离线运行时对照模型映射/模式/features/available/snapshot/未知项；未调用真实模型或真实 server 生产实例。证据 `docs/validation/rp-3i-node-catalog-stage1.json`，脚本 `tests/rp-3i-node-catalog.mjs`。

首阶段全包门禁：`cargo test --locked -p paseo-daemon -p paseo-providers -j 1` 共 390 项通过、0 失败、0 忽略；`cargo clippy --locked -p paseo-daemon -p paseo-providers --all-targets -j 1 -- -D warnings` 与 `cargo fmt --all -- --check` 通过。Cargo 自身提示已有的 paseo-providers 未使用 paseo-storage manifest 依赖，未扩大范围修改。命令均采用上述固定环境。脱敏汇总 `docs/validation/rp-3i-rust-catalog-stage1.json`；所有旧任务配置逐项对比基线保持一致。

## 第二阶段已验证范围

Claude/Codex 无 prompt 发现与执行器兑现的模式子集已实现。19 个目录集成用例、4 个缓存/关闭/推送单元用例及 1 个强制刷新 Singleflight 用例通过。真实两版 SDK/server 的 Codex model reader 与 Claude SDK 初始化注入离线进程；两版 SDK 在 direct / protected Noise Relay 四组合覆盖 models/modes/features/available/snapshot/controls、snapshot feature gates、refresh ACK 后 re-fetch、选中 Provider/cwd 刷新、成功/失败恢复、cwd 隔离、完整推送与 SDK listener release。脚本 `tests/rp-3i-node-catalog.mjs`（`RP3I_NATIVE_CATALOG=1 RP3I_SNAPSHOT_CATALOG=1`），专属记录 `docs/validation/rp-3i-node-catalog-final.json`。只对照真实 Node server 目录读者与适配合同，不连接其生产运行时、不访问真实模型或凭据。官方页面完整 Playwright 生命周期仍归 rp-4c，不据此宣称页面/生产验收。

## 页面最小合同补充（先于实现）

只读获取的官方静态包 SHA256 为 `7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2`，与 rp-4c round8 完全一致。包内 `useProvidersSnapshot`（模块 2965）通过 `serverInfo.features.providersSnapshot === true` 才启用 query；模块 2188 的刷新流程为 refresh ACK 后重新 get，允许完整 entries，不要求 compact/hash。故此前仅拉取而不声明 feature 仍不能满足选择器最小入口合同。

- 补 `refresh_providers_snapshot_request`：先校验 cwd/providers 全部合法，再按选定 Provider 失效并刷新；显式 cwd 仅刷新本 scope，未传 cwd 刷新 home 和已缓存且仍存在的 cwd。空 providers 按上游表示全部。未知 Provider、非法输入须零启动；失败以 snapshot error/unavailable 表示，刷新 ACK 表示有界刷新已结束，不代表模型可用。
- Singleflight 支持按请求开始时间强制刷新：并发刷新加入同一个在途发现，旧缓存不被误当刷新成功；每个键仍最多一个进程。失败重试和常规成功 TTL 保持原有合同。
- 新增独立 catalog 推送模块，连接仅订阅有界广播，不因鉴权连接自动启动探针；首次完整 get 和后续 refresh 发布本 scope 的完整 `providers_snapshot_update`。新连接拉取完整快照即可得到最新状态，推送不返回永久 loading。复用 SessionContext 的停止信号与同一个鉴权输出队列；慢连接或广播滞后只关闭该连接，不阻塞其他会话、不记录原始帧。
- SDK 断连反例首次在 v0.18.2 direct 暴露 `DAEMON_SHUTDOWN_FAILED`：`serve_session` 在连接结束后等待已接受请求，而 catalog 的停止通知要到这批请求排空后才发送，挂起探针使外部 2 秒清理期限先耗尽。差异证据 `docs/validation/rp-3i-node-catalog-disconnect-before-fix.json`。只在 dispatch 的已鉴权目录请求中监听当前 SessionContext.stopping：断连仅丢弃这一等待者，让公共 server 排空后进入已有 catalog.shutdown，其他等待者/共享探针不受单连接取消影响。不得把此取消包装扩展到其他 mutation/订阅域，不修改 server/lifecycle/Provider 运行逻辑。
- SDK 四组合在隔离的新 cwd 中启动一个会挂起并派生子进程的 Codex 探针：关闭发起请求的 SDK 连接后，未完成请求失败；daemon shutdown 取消并等待进程组回收，断言夹具 leader/child 的 `/proc` 条目均消失，四组合均通过。此验证不触发真实 Provider，也不改变默认启动参数。
- 同一个规范 cwd 的快照发布记录请求开始时间：较早开始、较晚完成的读取不得在新快照之后反向推送旧目录；内容相同的较新读取也推进发布顺序，锁只覆盖分片元数据与非阻塞广播。增加确定性乱序完成用例，避免依赖进程调度碰运气。
- 当前统一 `ownedSubscriptions=false` 且不声明 explicitEventSubscriptions，真实两版 SDK 使用本地 legacy 监听接收推送，无须改 checkout/workspace/timeline 的订阅管理。仅在上述全量拉取/刷新/推送通过 SDK 后声明 `providersSnapshot=true`、`providersSnapshotCwd=true`；不声明 compact/reference、providerOptionControls、installation、diagnostics 或原生 effort 能力。
- 增加刷新选择隔离、并发去重、失败恢复、非法输入、连接停止/慢读隔离测试；保留专属脱敏合同证据。SDK 四组合额外验证 12 个并发手动刷新只启动一个选中 Provider 探针，以及监听 release 后不再回调。首次读取冷 scope 的完整快照仍需发现其中尚未缓存的 Provider；providers 参数只控制主动强制刷新的键，不将其他 Provider 已有缓存失效。完整 Playwright 生命周期仍由 rp-4c 恢复，不在本任务声称通过。

固定实现提交已通过 daemon/providers 整包 55 组/405 项测试（0 失败、0 忽略），19 个目录集成用例、4 个缓存/关闭/推送单元用例和 1 个 Singleflight 强制刷新用例包含在内；严格 all-targets Clippy（`-D warnings`）、fmt、正式 daemon 构建与双 SDK 四组合均通过。Cargo 保留既有未使用 paseo-storage manifest 提示，没有新增 Clippy 诊断。

最终实现固定提交为 `9861608c28b411533fad8832d8b541582d41e5c1`；其后的交付提交仅整理本任务文档与脱敏证据。最终门禁状态见 `docs/validation/rp-3i-rust-catalog-final.json`，合入复现与未覆盖项见 `docs/validation/rp-3i-handoff.md`。已验证主机工作之外，官方页面完整 Playwright 生命周期、压缩/hash/reference、诊断/安装/native effort 与生产割接均未覆盖；监督器仍须独立验收和集成。
