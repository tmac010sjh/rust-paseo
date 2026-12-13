# RP-3j 官方侧边栏与初始 Prompt

关联 [核心 PRD §5.2](rust-paseo-core.md)。基线 `1140c80` 的官方页面验收从空主机开始，没覆盖新客户端读取已存在的会话。SJC 反馈 `fetch_workspaces_request` 和 `fetch_agents_request` 只要带 `subscribe` 就会触发 `reject_subscriptions`。创建时还会先后遇到 dispatch 和 Provider 的 16 KiB 校验。

## 用户可见要求

- 新连接一次取回符合筛选条件的工作区、空项目、会话，沿用现有排序与分页。`subscribe: {}` 和携带 `subscriptionId` 都合法。普通 CLI/SDK 单次读取不建立订阅。
- 对照 `crates/paseo-protocol/src/schema.json` 与只读 v0.21.x `protocol/dist/messages.js`、`server/.../session.js` 和 `session/owned-subscriptions`。现代连接按请求分配服务端 ID，事件带回 ID。旧连接回显指定 ID 或生成新 ID，同类订阅替换，事件遵循旧格式。连接间互不影响，断开、释放均回收，释放回执后不得再收到该订阅事件。
- 旧客户端可指定 ID，连续发送订阅、替换与释放，无须等待上次回执。原有分发逻辑并发执行目录查询、单独排队释放，释放有机会先完成。旧客户端的目录订阅应与释放按同一连接的收包顺序处理，回执后写入不得产生该订阅的推送。普通读取和现代客户端的独立订阅保持并发。
- 快照先于事件。工作区、会话的创建、状态、标题、归档、删除和筛选进出要推送正确的 `workspace_update` / `agent_update`，最后一个工作区归档保留空项目。限制每连接订阅及积压，不在全局锁内执行 I/O。
- 目录增量日志不在本次范围内。保持 `directorySync: false`，显式 `sync` 可回退合法的完整快照，不误报增量。支持 `project.list.request`、`workspace.label.list.request`（含观察与释放），不宣告尚未实现的标签编辑能力。
- `agent.create.request` 与嵌套创建允许 1 到 1,048,576 字节的 UTF-8 初始文本。官方 schema 对字符串未给定相同字节阈值，1 MiB 是本次选定的本地安全边界。空串、超限要在分配资源前拒绝，维持传输单帧、普通消息与无关 Provider 输出的限制。验证能送达离线 Provider 并从时间线回读。

## 官方页面实测补充

v0.21.2 直连首测已能列出已有工作区和会话。打开会话还会发出 `session.events.set_subscription.request`（组合事件）、`client_heartbeat`、`get_daemon_config_request`、`project_icon_request`、`checkout_pr_status_request`、`read_project_config_request` 和 `list_commands_request`。基线有拒绝和协议缺口，造成首屏额外错误。按官方 schema 补齐此次首屏相关的只读响应和心跳单向语义，缺省功能按未启用、无图标、无命令或明确的类型化错误返回，不读取凭据或启动外部服务。工作区标题通过 `workspace.title.set.request` 修改或清空。目录观察由存储提交与运行状态变更驱动，响应分页不限制后续更新，标签留空且不宣告编辑能力。

页面还会独立注册 `project.update`、`providers_snapshot_update`、`status.daemon_config_changed`、`script_status_update`，并在打开工作区时请求 `schedule/list`。接入现有项目和提供商通知源。核心版没有计划任务和脚本执行器，限定为空列表读取和静默观察。保留其余非核心动作排除规则。

## 验收

- Rust 测试覆盖边界、UTF-8、多连接、过滤、快照/事件、取消及重连，所有构建限定项目规则中的独立磁盘 target、`CARGO_INCREMENTAL=0`、`RUST_TEST_THREADS=1`、`-j 1`。执行 fmt、Clippy 和 `cargo test --locked -p paseo-daemon -j 1`。
- 使用临时 home、随机回环端口、离线 Provider 预建项目、工作区、会话。Playwright 从全新浏览器访问 `https://app.paseo.sh`，分别直连和通过隔离 protected Noise Relay，核对已有内容、新增与状态更新、侧边栏 RPC 无 UNSUPPORTED。保存可复跑脚本和脱敏结果，禁止触达生产与真实模型。

## 回归测试时序

- 目录状态的两路观察者独立发布，测试分别核对工作区与会话的运行、结束消息。归档取消可能先提交一次空闲更新，最终必须收到同一会话的移除事件。
- `tests/provider_dispatch.rs` 的取消与归档用例要求取消后保留首轮输出。离线子进程已启动时，daemon 仍可能尚未保存 `ready`，实测此时取消会使最后的四行断言只读到三行。验收先有界等待首轮输出可读，再发起取消，保留四行断言和进程回收检查。
- `tests/support/timeline_content.rs` 验证超过 1 MiB 的页面能经直连与两种 Relay 通道回读。一次全量回归在数据通道握手时遇到 WebSocket I/O 错误，同一提交的下一次全量运行通过。测试曾在首条控制消息前先读取本地大页面，耗时会计入 Relay 的 8 秒就绪期限。隔离测试先用已有的 `ping` / `pong` 确认控制连接就绪，再读取本地页面，保留原有握手期限、页面内容与历史文件校验。
- `src/prompt_identity_tests.rs` 的批量回执用例在上一轮显示空闲后逐条写入三条可运行消息，并绕过分发器直接提送。此时上轮自动出队仍可取走第一条，实测只剩后两条在争抢唯一的进程名额，触发 `Provider process limit reached`。用例按暂停队列准备三条消息，经 `agent.queue.promote.request` 在同一 Agent 锁下解除暂停并合并提送。保持单进程上限、真实离线输入次数、逐条回执和两种重启恢复断言，不改变运行时进程调度。

## 验收结果

- `a20ee24` 修复自动验收中的批量回执测试竞争。原用例单独运行时复现了第 513 行的 `CONFLICT`。修复后，回执组 5 项通过，原用例连续串行复跑 50 次通过，4 项目录订阅测试连续 20 轮通过。每次批量回执测试都覆盖保留和撤回整批消息后的重启恢复。
- 本轮按下方命令执行的 daemon 全量验收退出码为 0，47 组共 462 项通过，0 失败、0 忽略、0 过滤。格式检查、daemon 全目标 Clippy、协议导出校验和 17 项协议测试均通过。官方 v0.21.2 页面复验直连 12 项、隔离 Relay 13 项均通过，未出现 `rpc_error`。两次复验的报告与下方已存档证据一致（忽略协议消息类型的出现顺序）。

- `774d896` 通过 `cargo fmt --check`、daemon 全目标 Clippy、协议导出一致性校验和 17 项协议测试。`checkout_subscriptions` 的 6 项测试通过。新增的回环 TCP 用例在修复前先收到了释放回执，修复后依次收到首次快照、替换快照和释放回执。随后创建会话，已释放的连接没有收到更新。
- `774d896` 的 `cargo test --locked -p paseo-daemon -j 1` 最终退出码为 0。47 组测试结果合计 462 项通过，0 失败、0 忽略、0 过滤。覆盖长输入送达与回读、非法输入拒绝、目录推送及释放、Provider 取消与归档，以及 `relay_bridge_e2ee` 全部 10 项。前次运行中 `password_management` 有一次连接重置，最终串行回归该套件 3 项均通过，未改动该套件及鉴权超时。
- 同一版本的官方 v0.21.2 页面直连通过 12 项，隔离 protected Noise Relay 通过 13 项。两次都先由 SDK 创建数据，再启动新浏览器。Relay 多核对了一项无密码时的提示。两种方式均观察到目录快照和实时更新，无 `UNSUPPORTED` 或其他 `rpc_error`。

## 复跑与证据

在本工作树执行。`--sidebar` 使用指定 target 的 debug 二进制，留空目标目录会终止测试。报告以独占方式创建，重复验收请换用新的输出路径。

```sh
export CARGO_INCREMENTAL=0 RUST_TEST_THREADS=1
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3j-directory-subscriptions-and-prompt-limit
cargo fmt --check
cargo clippy --locked -p paseo-daemon --all-targets -j 1
cargo test --locked -p paseo-protocol -j 1
cargo test --locked -p paseo-daemon -j 1
node crates/paseo-protocol/tools/export-oracle.mjs --check
cargo build --locked -p paseo-daemon -j 1
mkdir -p target/rp-3j
for mode in direct relay
do
  node tests/cutover_official_page.mjs /tmp/rust-atool-playwright/node_modules/playwright/index.mjs "$mode" --report "target/rp-3j/${mode}-$(date +%s).json" --sidebar || exit 1
done
```

- 官方 v0.21.2 页面已通过[直连](../validation/rp-3j/direct.json)和[受保护 Relay](../validation/rp-3j/relay.json)检查。浏览器启动前由独立 SDK 建立项目、工作区和会话。另一条 SDK 连接新增工作区和会话、开始和取消离线任务、改名、归档。页面无需刷新，随后可重新打开原会话。截图见[直连](../validation/rp-3j/direct.webp)与[Relay](../validation/rp-3j/relay.webp)。
- 两份报告均观察到两种目录快照和两种更新，无 `rpc_error`、未捕获页面异常、HTTP 4xx/5xx。每次隔离策略都在连接前拦截一次页面默认端口尝试以及一次站外 HTTP 请求，后者计入 `failed_requests`。Relay 的 WebSocket 仅出现加密握手类型，测试在浏览器解析消息时只计协议类型及错误码，不保存消息内容。
- 核心版对标签、项目脚本、命令、计划任务和图标提供空视图。未接入增量日志、标签编辑、恢复归档或外部 Forge。`directorySync` 为 `false`，携带 `sync` 仍返回当前筛选的完整快照。无连接的本地分发器不分配观察 ID。订阅监听存储提交以及运行时变更，快速连续写入可能合并为最新状态。删除事件验证针对目录记录移除，未扩大历史数据清理权限。
- 初始文本上限按 UTF-8 字节计算。JSON 转义后另受 2 MiB 时间线单页预算限制，预留 32 KiB 给事件信封。测试使用离线 Pi 复核 128 KiB 多字节文本与 1 MiB ASCII 的送达和回读。
