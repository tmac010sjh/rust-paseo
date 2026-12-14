# Wave 11 · rp-3l 工作区服务脚本隧道

## 目标和差异

基线 `pi-dev/merge-integration-main` 的 `ff0aa60d4082f8c7258d13c311c4b64a466bf202`。按任务指定的只读 `target/upstream-ref/latest/node_modules/@getpaseo/`，已确认 protocol、client、server 均为 0.21.0。主 PRD 当前 §5.2 仍为 Antigravity，实际版本对照按本任务和 `rp-3h-latest-v021-compat.md` §4/§8 执行。现有生成类型已含请求、响应、状态与可选 feature，Daemon 缺少对应运行记录、路由和隧道。仅填补 service 的脚本隧道生命周期，保留 rp-3j 目录订阅和其他功能原状。排除 frame codecs、通用/路由隧道、插件、语音、页面、生产接入和任意命令执行。

## 已核对的 v0.21.0 合同

- `protocol/dist/messages.js`、`tunnels.js`、`client/dist/daemon-client-core.js`。`workspace.script.tunnel.{open,close}.request` 含 requestId、workspaceId、scriptName，open 另有 1–256 个 UTF-16 单元的 providerId。响应对应 `.response`，payload 回显三个 ID 和 `script,error`，失败 script 为 null。SDK 检查 `workspaceScriptTunnels === true`，open 请求等待 35 秒。`websocket-server.js` 以 tunnelManager 存在为门槛。
- `server/dist/server/server/authorization/operation-permissions.js`、`session.js`。请求和响应需 `tunnel.manage`，脚本启动/停止需 `workspace.write`，列表及 `script_status_update` 需 `workspace.read`。授权失败为 `rpc_error`、`access_denied`。复用现有 direct / Relay 准入、撤销和连接关闭信号，拒绝无授权上下文调用。
- `session/workspace-scripts/workspace-scripts-service.js`、`worktree-bootstrap.js`、`workspace-automation-gate.js`、`workspace-service-env.js`、`utils/worktree.js`。先查登记 workspace，启动单独经自动化信任检查，从根 `paseo.json` 选择 `scripts[name]`，仅 type=service 可有端口。启动写 running/port/terminalId，进程退出关隧道，stop 先关隧道再停终端。open **仅消费运行中的服务**，不运行脚本，不接受客户端提供的主机或端口。close 可重复，不停止服务。列表和启动/停止仅作为服务隧道必要配套，不声称完整 workspaceScriptManagement。
- `tunnels/{service-tunnels,manager}.js`、`local-service-connection.js`。回环服务可达后才 expose，以 `service:<workspaceId>:<scriptName>` 跨连接唯一。重复 open 报 `Tunnel exposure "…" is already active`，未知 provider、服务未运行、端口不接受连接、被关闭和 ready 超时分别返回业务错误。ready 默认限时 30 秒。待完成请求可取消，已 ready 的隧道由 daemon 管理，客户端断线不隐式关闭。`bootstrap.js` 在关闭时清理所有 exposure。
- `script-status-projection.js`。返回真实 lifecycle、terminalId、port、exitCode、可空 health，tunnel 含 exposureId/providerId/state/url/stability/detail/error。仅 ready 投影到 publicProxyUrl 和 proxyUrl，localProxyUrl 为 null。关闭后 tunnel 和 URL 均为 null，停止时回到配置端口。状态变化通过已有事件路径推送。

## 安全实现及可验收子集

上游 provider 来自插件，Node 通过终端输入命令。此处按任务安全边界实现内置 `loopback` provider，绑定随机本地端口进行真实双向转发，URL 取自实际 listener，不创建外部入口，不仿冒插件 ID。只允许服务进程的回环目标。脚本启动采用宿主明确批准的 workspace 身份、规范目录、脚本名和固定可执行文件/argv，核对配置原文，隔离环境，禁用 shell，拒绝归档、未信任、越界、符号链接、异常输入。无可用启动策略时不得虚报 feature。限定并发脚本、连接、传输空闲、配置读取和请求等待预算，按实例与键隔离，失败/取消可重试，退出、归档、关闭和重启不得遗留转发任务或进程。先以测试证明，再开放能力。测试证据记在本 PRD 与专属测试目录。

## 本机服务策略与限制

采用显式 home 内 `workspace-services.json` 作为独立宿主授权文件。启动时一次性读取，要求当前账户所有、权限 0600、非链接普通文件，缺失时关闭功能。文件为数组，每项含 `workspaceId`、`cwd`、`scriptName`、`argv` 和可选 `port`。最多 16 个服务。argv 首项为工作区外可信可执行文件的规范绝对路径，参数为逐项批准的简单文字。命令按参数直接传入 PTY。`paseo.json` 的 service 名称、command 和可选 port 必须与批准项一致，动态端口交给系统分配。策略只在 daemon 重启后重读。该配置属于 Rust 的安全边界，上游没有这个文件。

本机实现限定 Linux，服务主进程须持有 127.0.0.1 的 TCP 监听套接字。每个隧道同时转发最多 8 个连接，单次连接限 5 分钟。只向通过口令或本地凭据准入的 owner 会话开放，未保护会话无权限。脚本终端只读，启停和退出回收运行预算。`loopback` 无外部公网可达性，调用者需要显式指定此 providerId。

## 第二轮对照与收口

只读 `bootstrap.js` 还会监听 `exposure.changed` 后重建 `script_status_update`。首轮 Rust 仅在成功 open 和显式 close 推送。补齐连接中、取消、失败、意外关闭等变化，确保关闭等待监听和活动连接释放。与官方客户端及 `createWorkspaceScriptsService` 对照启用条件、授权表、错误和状态投影。上游 `openServiceTunnel` 先连接再交给 manager 校验 provider。Rust 对未知 provider 提前拒绝，以免错误输入主动连接服务。运行期服务仍属 daemon，按 stop、归档或关闭回收。宿主策略绑定同一 workspace 的唯一 cwd，复查可执行文件身份和权限，通用终端变更不能绕过脚本授权。

## 第三轮配置变化边界

对照 `script-status-projection.js`、`workspace-scripts-service.js`、`utils/paseo-config-file.js` 发现，`4819925` 把宿主批准名单直接当作已配置脚本。上游只展示当前配置和仍在运行的记录。若 `paseo.json` 已移除该服务且进程已停止，列表应省略它，close 应返回 `script: null` 及 `Script '…' did not produce a status record`。若删除配置时服务还在运行，已经批准并实际启动的进程仍能关闭隧道和停止。按此修正，保留配置大小、目录、授权和命令检查，用临时配置删除、恢复及官方服务逐字段对照验收。

## 第四轮宿主策略回归与限时复验

增加默认执行的临时 home 用例，直接检查 daemon 加载授权文件的结果。权限放宽、软链接、重复授权、同一 workspace 对应不同目录、越界程序、shell 或非法参数、超过 16 项和超过 64 KiB 都应在开放会话前拒绝，且合成服务启动次数为零。以合法的 16 项授权作正对照。

第三轮外层验收在 600 秒时仍打印 `Compiling`。上一轮本地日志的构建耗时为 12 分 04 秒，默认隧道集成测试耗时 0.60 秒。限时复验沿用指定磁盘 target 和完整原命令，区分补编译与复用产物的耗时。可先用同一组环境变量执行 `cargo test --locked --workspace -j 1 --no-run`，再独立执行全部测试。预编译不算测试通过，保留所有默认测试、锁文件和原超时。

## 第五轮多服务隔离与构建缓存复核

`service-tunnels.js` 以 workspaceId 和 scriptName 共同标识一次暴露。增加同一临时工作区的双服务回归。两项批准使用同一个合成程序和不同的固定参数，实际启动后从两个会话并发打开，核验各自的转发、状态列表、关闭、停止和最终清理。保持现有的单服务重复打开、未授权和官方 SDK 断言。

上一轮外层验收报告等待构建锁，随后编译超时。只读核对宿主 `host-disk-guardian` 第 803 轮记录，本任务处于 running，target 占用 25,894,760,448 字节，超过缓存预算。2026-12-13 10:16:04 UTC 开始的该次巡检按 `pressure history` 实际回收 12 个目录，共 42,803,200 字节，涉及 `proc-macro2`、`quote`、`libc`、`serde` 等。该记录发生在上轮超时之后，证明本轮需要补编译，无法单凭此记录认定上轮失效原因。第 804 轮预编译期间，巡检报告 Cargo 构建锁忙，未回收本任务目录。本轮保留原验收命令、串行度和 600 秒时限。准备阶段使用相同 target 显式传 `--target-dir`，检查所有测试程序能否复用。等待构建任务结束、确认无锁后再交接。不修改宿主巡检、工作区 profile 或测试覆盖范围。

## 第八轮连接预算与限时交接

以现有的每条隧道最多 8 个活动转发为验收边界。合成服务逐一确认前 8 个连接的字节。第 9 个客户端可以完成 TCP 握手并排队，在有名额前不得收到服务响应。释放一个连接后，第 9 个客户端应能收发。满载关闭时应等待所有活动转发结束，监听端口不可再用，脚本继续运行并能重新打开隧道。此项使用现有离线集成测试入口。

本轮预编译开始时，按第七轮 `r7-reuse.log` 的完整路径检查，114 个测试程序中只剩 3 个，专属 target 约 5.1 GiB。用独立 target 补齐构建后，复核全套测试、Clippy、fmt 和交接时的可复用性。保留原验收命令、覆盖范围和 600 秒时限，不修改宿主清理规则或共享构建配置。

## 第十轮运行中拒绝与验收交接

按官方 `messages.js` 的 open/close 字段和 `manager.js` 的 provider 选择核对已运行服务。用合成服务统计实际接入次数。未授权 open、指定额外地址或端口、超长 provider、未知 provider 和不匹配的 workspace 都不得触发探测或创建隧道。成功 open 后，未授权 close、携带 providerId 或其他额外字段的 close 不得中断已有字节流。最后合法关闭应释放连接并保留服务。以同一服务的正常就绪探测和真实转发作为计数对照。

第九轮外层验收从 2026-12-14 03:30:02 UTC 开始，600 秒时仍在编译。专属 target 的 `debug/build` 下有 35 个依赖目录的变更时间落在 03:30 这一分钟内。03:27:07 的主机巡检汇总显示当轮全机回收 35 项，缺少逐项路径，仅能确认时间和数量吻合。先补齐上轮中断的构建，再执行专项、Clippy、fmt、完整原命令和交接前的可复用性检查。保持 600 秒时限、测试范围、宿主配置和版本化命令不变。

## 第十二轮订阅释放与交叉检查

上轮外层验收在 `provider_children_tests::native_child_protocol_survives_writer_restart_and_real_wire_owner_release` 的 `native-completion` 阶段失败。该用例的临时 home 未配置服务策略，`server.rs` 不启动脚本事件转发。脚本和子代理仍共用 `session.events` 的注册及释放路径。对照 v0.21.0 `server/dist/server/server/session.js` 的 `emitSubscribedEvent`、`session.events.set_subscription.request` 与 `subscription.release.request`，同一现代连接的不同订阅应按事件类型独立收到推送，释放响应后不再向该 ID 发送更新。

增加真实回环 WS 回归。用一项脚本订阅、一项混合订阅和一项仅子代理订阅，核实打开时每次状态变化的接收者。释放混合订阅并收到确认后，检查关闭、重开及停止期间每个脚本事件的订阅 ID 和状态。以连续状态变化作顺序检查，无需固定等待。保留原子代理用例、超时及工作区验收命令。

## 第十三轮服务进程回收边界

上轮外层验收在 `provider_dispatch.rs:182` 的 `reaped()` 等待超时。该用例通过 `provider_runs` 启动合成 Codex 进程，未配置脚本策略。日志没有区分旧主进程和后代。保留该用例的进程回收断言和时限，在独立 target 上复跑原测试和整组。

只读复核 v0.21.0 `workspace-scripts-service.js` 的 `stop()` 先等待 `closeServiceTunnel`，再等待 `killTerminalAndWait`。脚本由 PTY 单独监管。增加合成服务携带短寿命子进程的回归，在就绪标记写完后核对主进程和子进程。单独关闭隧道须保留两者并允许重开。带活动转发停止服务、再启动后关闭 daemon，返回时均须已经收回对应的进程和连接。只检查本测试合成服务给出的两个 PID。

### 第十八轮合入后复核

本分支 `4cf4923b9f849bd8e8b528303ae5201269000cc0` 含同键重开回归。重读只读上游，server、protocol、client 均为 0.21.0，`openTunnel` 只取正在运行的 service 及其端口，`closeTunnel` 关闭对应 exposure 后重新投影脚本。与 `ff0aa60d` 对比，移除本任务后版本化配置完全相同，保留其余 18 项。按原配置使用任务专属 target，未沿用 A 槽的编译参数。2026-12-14 06:18 UTC 补编译期间，按 `r13-handoff-no-run.log` 的 114 个路径检查，69 个仍可执行，尚无本轮更新的程序。`cargo fmt --all -- --check` 退出 0。

针对上轮 `provider_dispatch.rs:182` 的超时，用第十三轮留存程序单跑原用例 `default_interrupt_waits_for_old_group_cleanup_before_starting_replacement`。首次两个进程回收检查均通过，随后第 528 行时间线条数断言失败，实得 3 条、预期 4 条。同一程序再串行跑 10 次全部通过。合成 Codex peer 发出旧消息后写入子进程日志，测试看到日志即发送替换消息，日志本身不保证旧消息已持久化。仅凭条数无法确认缺少哪一条，也无法解释上轮回收超时。该测试没有服务授权文件，保留 Provider、断言和超时原样。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r18-interrupt.log` | `8fae4821e557ae1f974c5bfcb6b9894bfd87280100f67c047a1ef9094c6e81b6` |
| `r18-interrupt-recheck.log` | `238a4cb5e2a39f1d4d6dad4ef5c7e178095fb35da1f740534cf3b61c6ee19830` |

### 第十九轮完整验收复核

在提交 `f644aeb9ab90b34488774c74d60da8e624044d74` 的代码版本上，以指定工作区命令和任务专属 target 完成复验：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3l-workspace-script-tunnels RUST_TEST_THREADS=1 cargo test --locked --workspace -j 1` 退出 0。共 123 组，887 项通过、0 失败；一项官方 Node 对照按默认设置忽略。实际用时 1603.830 秒，其中 Cargo 编译 18 分 27 秒，超过外层 600 秒限时，但测试完整结束。123 组结果共计 485.36 秒，含 9 组文档测试。Daemon 203 项单元测试通过；`provider_dispatch` 12 项通过，包含上轮超时的 `default_interrupt_waits_for_old_group_cleanup_before_starting_replacement`，该组用时 4.75 秒；PTY `cancelled_create_remains_owned_until_manager_shutdown` 也通过。未修改 Provider 实现、断言或等待时限。

默认隧道集成测试 11 项通过，1 项官方 SDK 对照忽略，用时 1.33 秒。相同新编译的测试程序执行 `--test-threads=1 --include-ignored`，官方 v0.21.0 Node SDK 和 manager 对照共 12 项通过、0 失败、0 忽略，用时 4.23 秒。严格工作区 Clippy 命令 `cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings` 退出 0，用时 163.578 秒；唯一输出为 `paseo-providers/Cargo.toml` 中既有的未使用 `paseo-storage` 依赖警告。`cargo fmt --all -- --check` 退出 0，用时 2.008 秒。

全量测试后，以相同 target 执行 `cargo test --locked --workspace -j 1 --no-run`，退出 0，用时 0.826 秒，没有 `Compiling` 或等待构建锁。检查其列出的 114 个可执行文件与全量测试的 114 个实际执行路径逐一相同，且均可执行。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r18-workspace.log` | `01977368e40c3ee5ad5a65ea2b74404abd4b0434728017f58f93ffa7eea34044` |
| `r18-reuse.log` | `e7993666c6a5edb8d1c3d6601363113c82b7ab1d554c48b82944a2534c331992` |
| `r19-sdk.log` | `dc4903a96f206ab287f02288ffdb8234297f49d594f7b711ad8aba6c101f0618` |
| `r19-interrupt.log` | `e0e9e4a5d385fc25f4a94a5729e94d49656bf9f361712c37ab8da5cc9650b744` |
| `r19-clippy.log` | `b714ed72ef5907250bc55d602e951fd74309061482e402b6380891a63e073e8b` |
| `r19-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

版本化配置移除本任务后与基线逐项相同。`r18` 为当前工作区验收命令生成的专属日志前缀，日志均保存在专属 target；本轮未改实现代码，未测运行时性能和内存收益。

### 第二十轮限时复验

本轮使用 `dcb88b86dd3e9ea4b6c46460c87aa54bfb26aa98`，与 `6573d46` 的差异仅为本 PRD。上一轮 `--no-run` 在 06:41 UTC 完成，外层 06:54:03 开始，07:04:03 超时。其间全机巡检记录回收了 5 项和 1 项，没有逐项路径。专属 target 中 `vt100`、`ahash`、`parking_lot_core`、`ref-cast` 和 `unicode-general-category` 目录的变更时间均为 06:54:04，与外层日志中的编译项吻合。无法仅凭时间确认回收原因。07:04:45 按前轮 114 条测试路径检查，112 个可执行，55 个路径的修改时间晚于上轮 Clippy 结束。

在原环境补跑 `cargo test --locked --workspace -j 1 --no-run`，编译 `paseo-daemon` 与 `vt100`，84.900 秒退出 0。含官方 v0.21.0 SDK、服务与 manager 的隧道专项 12 项全部通过。严格 workspace Clippy 和 fmt 分别用时 11.907 秒和 1.809 秒，均退出 0，仅有既存的 `paseo-providers` 清单警告。再次 `--no-run` 用时 0.295 秒，114 个测试程序全部可执行，路径与前轮一致。移除本任务后版本化配置与 `ff0aa60d` 完全一致，其余 18 项均保留。

首次以 `timeout 600s` 运行指定全量命令，构建检查 0.15 秒，87.318 秒退出 101。11 组共 258 项通过，3 个隧道单元测试均通过。唯一失败为 `prompt_identity_tests.rs:513`，`promote_queue` 报 `Provider process limit reached`。该用例只设一个进程名额，`idle()` 检查存储状态，`provider_runs.rs` 在 `finish_run` 返回后释放名额。用同一程序单独串行复跑原用例 5 次均通过，单次 0.60–0.63 秒。保留原 Provider、队列、断言、超时及验收命令。

随后以相同代码、专属 target、`CARGO_INCREMENTAL=0`、`RUST_TEST_THREADS=1` 和串行度重新执行完整命令，退出码 0，用时 505.794 秒，距 600 秒限时还有 94.206 秒。123 组共 887 项通过、0 失败、1 项默认忽略；9 组文档测试包含在内。默认隧道测试 11 项通过，`provider_dispatch` 12 项通过，进程回收用例通过，Daemon 单元测试 203 项通过。此前失败的 `queued_native_batch_confirms_each_receipt_once_and_recovers_as_a_whole_after_restart` 本次通过。专属 target 上随后 `--no-run` 退出 0，用时 0.253 秒；列出的 114 个可执行程序与本次实际运行路径逐一相同，且无重新编译或等待构建锁。相同 target 的日志 SHA-256：`r20-retest.log`=`113b8a06968e9300d23f5706a5b53b2cef7c2952a843a670dbdfb1e3e6afa86a`、`r20-reuse.log`=`61b88e12cd30a938d327eed8a8e31db959cbafb2212e76b5d2c590915ca9e4ef`、`r20-sdk.log`=`d087caa8ea3eef208a426a24bf9e1781d46059b26fdc8421684abe3405f84e72`、`r20-clippy.log`=`c0aa84664d88099f17652b2c938350aa341d7b7635a749891a44ae0ef23f780f`、`r20-fmt.log`=`e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`。本轮未改 Provider、队列或隧道实现；只补充本轮脱敏验收记录。

### 第三十三轮复验

在 `59939e21d549a7b9f7d4a0a5f775052ec6cf572d` 上复核，源码和测试与 `6573d46` 一致。第三十二轮的本地 `r32-workspace.log` 显示 Cargo 补编译 10 项，用时 2 分 09 秒。中断前完整结束的 58 组里有 525 项通过、0 失败、1 项默认忽略。该日志没有退出码。外层 600 秒超时报告只包含编译输出，不能据此断言当时测试已经执行。

本轮专属 target 首次 `--no-run` 列出 114 个程序，无补编译。前两次完整命令分别在 130.537 秒、89.856 秒退出 101，每次 258 项通过，唯一失败均为 `prompt_identity_tests.rs:513` 的 `queued_native_batch_confirms_each_receipt_once_and_recovers_as_a_whole_after_restart`。同一 Daemon 单元测试程序以 `--exact --test-threads=1` 单跑该用例 5 次，4 次通过，第 4 次同样报 `Provider process limit reached`。用例使用单进程配额，`idle()` 只等待存储状态离开 running，`provider_runs.rs` 在 `finish_run` 返回后释放名额。该时序与失败相符，未追踪到失败当时的名额持有者。此用例不配置脚本策略。两文件与 `ff0aa60d` 相同，未修改队列行为、断言或等待时限。

本轮用 `--include-ignored --test-threads=1` 执行相同的隧道集成测试程序，含只读官方 v0.21.0 SDK 和 manager 在内的 12 项全部通过，耗时 3.736 秒。严格 workspace Clippy 耗时 164.751 秒，fmt 检查耗时 2.006 秒，均退出 0。Cargo 仍提示 `paseo-providers` 清单中未使用的 `paseo-storage` 依赖。版本化配置移除本任务后与基线逐项相同，其他 18 项均保留。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r33-workspace.log` | `83c426cdec5ceb890f399f21afde9fb83821c1ee64428343e8b5f1a42baaa16a` |
| `r33-retest.log` | `5897c31ef5cf8831fe17180e474200b720c552d6855267194a8f0a0e69ba7fed` |
| `r33-queue.log` | `7b0b510e8f0b0483a4761a51da339ff29752d47530b3035b5d53f8fbb8143579` |
| `r33-sdk.log` | `2284d090c5a0e17124b73b149a1f3ffe0261198dbc13b56f1717f6d8136196d0` |
| `r33-clippy.log` | `efc4396a34cf639b1a5060855b8550cd19cf1f5d714112c59de3925fbb53e5b9` |
| `r33-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `r33-final.log` | `2c14e04dfde809b6cc154714783f923c1357b31eae4cfeb68381ab983ec40875` |
| `r33-reuse.log` | `6d503379af8ed94fe670d6d5a266a01ce4b6fd72666794d820b68d6f954e9d69` |

第三次使用新临时 home 和同一专属 target 执行下列全量验收原命令，**507.880 秒退出 0**，距外层 600 秒时限还有 92.120 秒。123 组（含 9 组文档测试）共 887 项通过、0 失败、0 过滤。唯一默认忽略的官方 SDK 对照已在专项通过。Daemon 单元测试 203 项通过，含上述队列用例和 3 项隧道单元测试。`provider_dispatch` 12 项、`v021_directory` 4 项和默认隧道集成测试 11 项均通过。运行前后 `--no-run` 分别用时 0.280 秒和 0.267 秒，均退出 0。两份清单各有 114 个可执行程序，按顺序与本轮实际运行路径一致。三份日志均无补编译或等待锁。此次计时复用了构建缓存，外层独立验收仍有缓存失效和队列用例偶发失败的风险。未测运行时性能或内存收益。

### 第三十四轮自动验收中的队列测试隔离

上轮外层验收在 `prompt_identity_tests.rs:513` 失败。本轮原 Daemon 测试程序串行单跑该用例 15 次，2 次复现 `Provider process limit reached`。`idle()` 只能确认持久状态。前一轮 `drive` 释放名额后仍会启动 `drain_next_queued`，它在 agent 锁内可领取尚未暂停的消息。原测试逐项入队并直接调用 `promote_queue`，绕过该锁，自动出队可以先占用唯一名额或拆分三条消息。

仅修正这个 Daemon 测试的批次准备和提升步骤。将待手动发送的消息设为 held，通过 `agent.queue.promote.request` 让现有调度入口在同一把 agent 锁内解除暂停并领取整批。保留单进程预算、超时、严格的三条 ID、一次原生发送、重放与重启前后两种恢复断言。不得改动 Provider、队列、dispatch 生产逻辑或放宽验收。以同一用例反复串行验证，并按原命令复核工作区、专项、Clippy 与 fmt。

### 第三十五轮队列复测与隧道专项

固定代码提交 `deadc2ee4604fe64cdd18e3b31b80a189d51965a`。上轮中断时的测试修复已提交。`SessionDispatcher` 和 `drain_next_queued` 共享同一个按 agent 加锁的对象。测试先让三条消息保持 held，等调度器持锁后再解除暂停、领取并发送。只改 `prompt_identity_tests.rs` 的测试准备和调用入口，保留原有进程额度与恢复断言。与基线 `ff0aa60d` 比对，移除本任务后版本化配置完全相同，其他 18 项均保留。

同一 `queued_native_batch_confirms_each_receipt_once_and_recovers_as_a_whole_after_restart` 用例以 `--exact --test-threads=1` 分次启动。在修复前 15 次中有 2 次进程额度冲突，修复后连续 50 次全部通过。两组仅用于检查测试时序。复测使用的 Daemon 单元测试程序与本轮全量预编译列出的文件路径和 SHA-256 一致。全量验收中的 Daemon 单元测试 203 项通过，含该用例与 3 项隧道单元测试。

使用隔离临时 home、独立磁盘 target、`CARGO_INCREMENTAL=0`、`RUST_TEST_THREADS=1` 和离线 Cargo。接续中断后的 `--no-run` 预编译用时 668.096 秒，退出 0，列出 114 个程序。含官方 v0.21.0 客户端和 manager 的 `workspace_script_tunnels` 专项 12 项通过，0 失败、0 忽略，命令用时 3.971 秒。`cargo fmt --all -- --check` 用时 1.825 秒，退出 0。

| 专属 target 脱敏日志 | SHA-256 |
| --- | --- |
| `r34-before.log` | `ba0439e64429196431c4c3cfc2c7f64d315a2c1ae9777b112b9d5d15ce1433aa` |
| `r35-queue.log` | `eb46a6c458e80e628559c0bdf6a0077211703a6653d320ed311931d83003157f` |
| `r35-build.log` | `7139d3bffdb097a62124e54b29d6755cb340159e1dac3c0b90918e809cf1f1b8` |
| `r35-sdk.log` | `ef8e3c5468a4e0768d3b6fcc707cf02c52dde9859adefaf9987167c7dfe65915` |
| `r35-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

### 第六十轮交接复核

代码和测试固定在 `deadc2ee4604fe64cdd18e3b31b80a189d51965a`。第三十五轮后台运行的 `cargo test --locked --workspace -j 1` 已在 545.026 秒后退出 0。114 个测试程序和 9 组文档测试合计 887 项通过、0 失败、0 过滤。唯一默认忽略的官方 SDK 对照已在专项中通过。Daemon 203 项单测包含上次自动验收失败的队列批次用例。`provider_dispatch` 12 项、`v021_directory` 4 项和默认隧道集成测试 11 项均通过。严格 Clippy 用时 161.604 秒，退出 0。

本轮在新临时 home 中复用上述 Daemon 和隧道测试程序。单独执行队列批次用例、3 项隧道单测和含官方 v0.21.0 SDK 与 manager 的 12 项集成测试，全部通过。严格工作区 Clippy 与 fmt 分别在 41.365 秒和 1.868 秒后退出 0。Cargo 仍提示 `paseo-providers` 清单中既有的未使用依赖 `paseo-storage`。版本化任务配置移除本任务后与 `ff0aa60d` 按 JSON 比较一致。

第三十五轮 `--no-run` 复查有 10 行 `Compiling`，用时 130.303 秒。本轮相同命令耗时 0.801 秒，退出 0，无补编译或等锁。两次清单与全量运行的 114 个程序路径逐一相同，复核时均可执行。监督器的 `scripts/verify_workspace.py` 独立设置预编译 2400 秒、全量测试 600 秒，本地结果供交接使用。未测运行时性能和内存收益。

| 专属 target 脱敏日志 | SHA-256 |
| --- | --- |
| `r35-workspace.log` | `7270e00c1fc55fe3dcd829d015796a758bfa6313601e3cca5c16fddf2e220bed` |
| `r35-clippy.log` | `a314b22e96141fd59fd6a7f574032401ca64c26a7814a5c7b4fa6a7b0436b843` |
| `r35-reuse.log` | `8306b17f81f63b9ce8ee69d447a0c6b4ac63910ca52f86e9eff9008b697b65d1` |
| `r60-queue.log` | `7d373b3d19ad4b79f47c5b6e0c671061c564d6bfe7ac8aadc35d50dae4b3e6cf` |
| `r60-unit.log` | `ed2b5bbefb04fff29421f29a90616cdb21d8625e65d6fbb2b1cab0676a89b35b` |
| `r60-sdk.log` | `fe6defc8bb8dbd0104fc13353782123e5681df55d2e48bbda3406533ede9ff43` |
| `r60-clippy.log` | `db396f41cf8641a012634b4d3ef914ae8f64004e74f28ea529851f3e3e567c74` |
| `r60-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `r60-reuse.log` | `859b9d88cf7e3bc07e35ac636e23605f69904cb663fb886c3c2067368d90a2f5` |

### 第六十一轮分阶段验收与依赖回收

本分支任务配置仍直接运行 `cargo test`，与本轮指定的宿主 `scripts/verify_workspace.py` 有差异。只同步本任务的 `verify_cmd` 与监督器已有的 `verify_timeout_sec`（3120 秒），保留 Wave 11、依赖和其他任务。脚本从当前 worktree 运行，在临时 home 下先以 2400 秒限时执行 `--no-run`，再以 600 秒限时执行完整测试。两阶段均使用同一磁盘 target、`CARGO_INCREMENTAL=0` 和 `-j 1`。脚本由宿主提供，分支不维护副本。

上轮监督器在 2026-12-14 09:51:27–09:59:34 UTC 验收，构建 0.31 秒退出 0，测试 487.13 秒退出 1。保留的输出只有文档测试命令尾部，缺少首条诊断。09:58:07 UTC 启动的宿主磁盘巡检第 1084 轮记录本任务处于 `verifying`，实际回收本任务 12 个目录、48,181,248 字节。复验前这 12 个目录均缺失。原命令预编译已按原路径重新生成 10 个构建脚本及 `getrandom 0.2.17`、`rand_core 0.6.4` 两个库。仅本任务的相对路径记录 `r61-patrol-1084.json` SHA-256 为 `6c8a471d8a7de68a73fd333221339bc7888483f8e1f770602d3ba18066828fa9`。复核文档测试时只调整独立诊断命令的依赖搜索路径，保留磁盘缓存、验收命令、源代码和宿主巡检原样。

### 第六十一轮本地复验结果

2026-12-14 10:02:13–10:28:44 UTC 的本地复验晚于 09:59:34 UTC 的监督器失败。两次的 Rust 源码与测试相同。本地 `r61-verify.status` 记录脚本退出 0，预编译 1094.06 秒、测试 496.31 秒，两个阶段各退出 0。123 组共 887 项通过、0 失败、1 项默认忽略。9 组文档测试均完成，其中 `vt100` 有 2 项，余下 8 组为 0 项。单独执行文档测试也在 9.360 秒后退出 0，结果相同。

对 `paseo_cli`、`paseo_daemon`、`paseo_relay` 三条 rustdoc 命令分别做对照，依赖搜索路径齐全时均退出 0，模拟缺少两个库时均退出 1，恢复路径后均退出 0。缺库能复现同类退出码，监督器原日志没有保留首条诊断，无法确认当次失败原因。宿主 `scripts/verify_workspace.py` 现已通过持有 target 目录描述符保护测试期间的依赖。本分支未修改宿主脚本或清理规则。

| 专属 target 文件 | SHA-256 |
| --- | --- |
| `r61-verify.log` | `eac3c107547423b46e6566465fd17dc2ad760690bf2557222c76b35bc5ac2491` |
| `r61-verify.status` | `344e923e19610849c33007a201cd740b092a694f197497becebeffc0e9a2f65b` |
| `r61-docs.log` | `cf1d7e4170550618b1c17253a71ce86d6a0ef6da21508c915243d2939f4bc362` |
| `r61-doc-control.json` | `25bf6aeeb8eceebae994f8f751b98d852920081527b770b49e0f73855252aa2f` |

### 第六十二轮 SDK 验收口径

测试提交 `a14ab67822c9788b739993d84ed3175e56d400a7`。在本轮 `--no-run` 列出的 `workspace_script_tunnels` 测试程序上执行 `--ignored --exact --show-output official_v021_node_sdk_and_tunnel_manager`。应只运行这一项，退出 0，按顺序各出现一次 `disabled v0.21.0-sdk-and-manager-ok`、`enabled v0.21.0-sdk-and-manager-ok`。标记要求 Node 成功退出、输出精确匹配且临时服务的启动记录和策略一致。另跑 `--include-ignored` 覆盖 Node 非零退出、错误标记判定和全部隧道集成测试。完整工作区仍按监督器命令执行，与专项分开统计。

### 第六十二轮 SDK 实测

本轮预编译用时 872.28 秒，退出 0，列出 114 个测试程序。使用其中的 `workspace_script_tunnels` 单跑官方用例，2.445 秒退出 0，1 项通过、12 项过滤。按完整行核对，以下两行各出现一次，顺序与策略切换一致。

```text
disabled v0.21.0-sdk-and-manager-ok
enabled v0.21.0-sdk-and-manager-ok
```

同一测试程序单跑 `sdk_evidence_requires_exit_zero_and_the_exact_marker` 退出 0，没有打印上述标记。`--include-ignored --test-threads=1` 用时 3.589 秒，13 项全部通过，含官方 v0.21.0 SDK、服务及 manager 对照。另跑 3 项隧道单测全部通过。`cargo fmt --all -- --check` 用时 1.891 秒，退出 0。各次均使用独立临时 home 和任务专属磁盘 target。配置移除本任务后与 `ff0aa60d` 逐项一致，保留其他 18 项。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r62-official.log` | `c96da596188f7bac3a52d9d3585fee25d45089746a4e0402301ea6f3ae31827f` |
| `r62-markers.log` | `cfbc7116d68a6ff8c859802f394a5bfdb786e5f7d242104516d2e03b0e8ed5b7` |
| `r62-sdk.log` | `25efbc119d7e97e6b0ebf3ff0285e3dbf99e446a0603a6fa247bd3b01c1e612c` |
| `r62-unit.log` | `a9872f9dee2abb44f107166f773452d1f5689b5dd370afd4af4b057b7ed4bcb4` |
| `r62-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

### 第六十二轮完整工作区验收

代码和测试固定在 `a14ab67822c9788b739993d84ed3175e56d400a7`。本轮只提交本任务 PRD。2026-12-14 10:52:02–11:14:53 UTC 在独立 worktree 使用 `CARGO_NET_OFFLINE=true` 和任务指定的 `verify_workspace.py`。脚本退出 0，构建 872.28 秒退出 0，测试 498.15 秒退出 0，距测试时限还有 101.85 秒。123 组共 888 项通过、0 失败、0 过滤。唯一默认忽略项是上节单独通过的官方 SDK 用例。9 组文档测试均完成，`vt100` 的 2 项通过，其余 8 组各 0 项。

Daemon 单测 203 项、`provider_dispatch` 12 项、`v021_directory` 4 项及默认隧道集成测试 12 项均通过。严格工作区 Clippy 用时 79.124 秒，退出 0，Cargo 另报 `paseo-providers` 清单既有的 `paseo-storage` 未使用警告。最后一次 `--no-run` 用时 0.268 秒，退出 0。预编译、实际执行和复查列出的 114 个程序路径逐一相同，均可执行，复查没有补编译或等锁。未测运行时性能或内存收益。外层监督器仍独立验收。

| 专属 target 文件 | SHA-256 |
| --- | --- |
| `r62-verify.log` | `c165da21fa3d4eedea5bcd9465ea958451a20a0f88c5de61197c14a733f7bea2` |
| `r62-verify.status` | `1c3815fb4e460c772455ea88b75b5cf8dd4d6a8ff51a1e32df622b814fa84811` |
| `r62-clippy.log` | `d78a7961d72342b17d628db0fa662ad7f7e57fc6934a5e149608073d2b127a8c` |
| `r62-reuse.log` | `bcb0988884308e5b83e67fc14a50442f71654de1058efe94c7868327b9177cfa` |

## 验收

在临时 home、workspace、随机回环端口上用合成服务和真实本机只读 Node 模块验证 wire、拒绝零副作用、并发重复、真实数据、关闭、失败/超时/取消、断连重连、进程退出、归档和重启。同键重开时，两个已在等待的 close 只等待旧转发回收。旧监听释放后，重开的连接在这两个 close 返回前后都应能双向传输。无外网、真实模型、生产 Relay、生产 home 或 6767。

```sh
export CARGO_INCREMENTAL=0 CARGO_NET_OFFLINE=true RUST_TEST_THREADS=1
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3l-workspace-script-tunnels
cargo test --locked --workspace -j 1
cargo test --locked --workspace --test workspace_script_tunnels -j 1 -- --include-ignored
cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings
cargo fmt --all -- --check
```

第二条命令包含默认忽略的 Node 专项，依赖本机只读的上游 0.21.0 安装。Rust 测试创建临时 home、目录、合成服务和随机回环监听，通过私有测试准入启动两次 daemon，分别验证缺少策略和显式启用。`sdk.mjs` 清空继承环境后使用官方 SDK，经真实 WebSocket 请求 Rust。官方 `WorkspaceScriptsService` 用临时 `paseo.json`、同一个服务进程的运行记录和 SDK 打开的实际监听地址投影状态。逐字段比较运行、就绪和关闭的 script，对照权限、未运行、未知 provider、重复打开和重复关闭。真实字节经第二个回环端口往返。全程不启动 Node daemon。

## 脱敏验证记录

第二轮实现与测试固定在 `4819925b79fe0f6a5403e1aad8a3ebaf36c6e086`。移除本任务条目后，版本化并行配置与 `ff0aa60` 按 JSON 比较完全一致。

- 第二轮构建的 `workspace_scripts::tunnel::tests` 通过 2 项。双向流在 close 后返回 EOF，重复关闭可并发等待。暂停 Tokio 时钟验证等待取消、30 秒超时、清理重试及已退役实例拒绝再次打开。
- `workspace_script_tunnels` 含官方 SDK 共 5 项通过。额外连续 3 轮执行默认 4 个 Rust 用例，12 次通过。覆盖未授权及坏配置零启动、目录替换、命令权限变更、并发 open 仅一份转发、连接中与 ready 推送、重连、进程退出、归档和重启。其他进程占用目标端口时没有收到探测，服务恢复监听后可再打开。
- 早期整工作区首跑在 `provider_dispatch.rs:429` 的时间线条数断言失败，实际 3 条，预期 4 条。同一构建单独复跑通过。未修改该测试或 Provider 代码。
- 第二轮整工作区在 `prompt_identity_tests.rs:514` 首跑缺少批次第一项。`4819925` 对应的完整复测退出码为 0，123 组共 879 项通过、0 失败，默认忽略 1 项 Node 对照，含该项的专项另跑通过。两处此前失败的断言本次均通过。整工作区严格 Clippy 和 fmt 退出码均为 0。Cargo 另报 `paseo-providers` 清单中既有的 `paseo-storage` 未使用警告。

### 第三轮

Rust 实现固定在 `622ff7b201f7c0f959f8c354abd4b9793b267f60`。含最终 SDK 对照夹具的提交为 `cf55ee51bcdee60e6684923520bb0f4d6ca27eef`。工作区根配置和宿主策略各限 64 KiB。读取工作区配置时同时最多执行 2 次磁盘读取，每次含排队最多等待 5 秒。启动服务总是使用本次读取结果和可执行文件身份检查。配置移除后仍允许运行中的服务关闭隧道，停止服务后按上游返回找不到状态记录，恢复配置后可再次获取已停止的状态。

- `cargo check --locked -p paseo-daemon -j 1`、整工作区严格 Clippy、fmt 均退出 0。Clippy 仍有上述 Cargo 清单警告。
- 专项首跑的 5 个 Rust 用例通过。Node 对照首次在运行中移除配置时失败。上游 `worktree-bootstrap.js` 注册运行记录时写入 `exitCode: null`，无配置时 `script-status-projection.js` 原样使用此字段。`cf55ee5` 补齐夹具遗漏的字段，保留逐字段断言。`r3-sdk-retest.log` 共 6 项通过、0 失败、0 忽略。额外对同一测试程序串行执行 `--test-threads=1 --include-ignored` 三轮，18 次均通过。
- `cargo test --locked --workspace -j 1` 退出 0。123 组共 880 项通过、0 项失败、0 项过滤。唯一默认忽略项为上述已单独执行的 Node 对照。Daemon 单元测试 202 项、`provider_dispatch` 12 项、`v021_directory` 4 项全部通过。专属 target 的 `r3-workspace.log` SHA-256 为 `8e9874e7eafc638c29ecf4d0a4053f7dbb3d4c315024e38016401a32c1bebd35`。本轮未测性能和内存收益。
- 专属 target 中 `r3-sdk-retest.log` 的 SHA-256 为 `b63c515a7d4439c7d2bef7671f231e03aae627e44f1302c3547c0d164c6ae834`，`r3-strict.log` 的 SHA-256 为 `5813dc52381c03849e694b577f6008bfe232aacc3bcf5a2886bf89d471133197`。

### 第四轮

测试提交为 `615306b5b4114cb72b1f511d06cb2d540444ad93`，Daemon 实现与第三轮相同。9 种无效策略均在启动时返回 `INVALID_REQUEST`，长度恰好 65,536 字节、含 16 项的授权文件可以加载。所有策略用例都未运行合成服务。含官方 SDK 对照的 7 项专项通过，严格 Clippy、fmt 均退出 0，Cargo 清单警告同上。

首轮从上轮验收中断处补编译，用时 8 分 51 秒。期间另行编译了新增的集成测试，工作区日志确认该用例实际执行。整条命令耗时 1081 秒，123 组 881 项通过，0 失败，0 过滤，1 项默认忽略，退出 0。单独运行 `--no-run` 可复用全部 114 个测试程序，用时 0.47 秒。上述首跑耗时超过外层时限，限时复验单独计时。

在 `615306b` 上用 `timeout 600s` 限制完整验收命令，`r4-timed.log` 确认 Cargo 构建检查为 1.19 秒。总耗时 546.151 秒，退出 0，剩余 53.849 秒。123 组共 881 项通过、0 失败、0 过滤，唯一默认忽略的官方 SDK 对照已在专项中通过。默认隧道集成测试 6 项耗时 0.66 秒，另有 2 项隧道单元测试通过。本次计时复用专属 target，若缓存失效或主机负载上升，仍可能超过 600 秒。未修改验收命令，也未测量运行时性能和内存收益。

专属 target 中各日志的 SHA-256 如下。

| 日志 | SHA-256 |
| --- | --- |
| `r4-workspace.log` | `34617a62d3c59c194e2e9b25b65214f30fd3585110c4d7b630d81fedf32f4841` |
| `r4-sdk.log` | `dbcfc020e3e7d30c57e24001fd050081ed905a8c47ab92e3c54bbc0b414993e1` |
| `r4-strict.log` | `e057c82b089dc9c7c2f2a2c292a0e0f7f8ce10a07945668f49d9fdac1c1e7b1f` |
| `r4-prepare.log` | `7f17b021442a73b965a82449b17e14165ee13e41c1dfb583b1be3a76703f8768` |
| `r4-timed.log` | `3c61247c6cb4295cdcd7cc34dc36b773857b9bcc16b6009f3d8d7da5814cab9f` |

### 第五轮

固定测试提交 `fc81cffc220c59dcff3c12488810a835230a8b5c`。同一临时工作区使用 `web` 和 `api` 两项授权，两个会话并发打开后收到不同的预期字节。关闭并停止 `web` 后，`api` 的状态保持不变且仍能收发，daemon 关闭后剩余监听也已释放。`cargo test --locked --workspace --test workspace_script_tunnels -j 1 --target-dir "$CARGO_TARGET_DIR" -- --include-ignored` 共 8 项通过，0 失败，0 忽略。严格 workspace Clippy 和 fmt 退出码均为 0，仍有既有的 Cargo 清单警告。

预编译 `cargo test --locked --workspace -j 1 --target-dir "$CARGO_TARGET_DIR" --no-run` 退出 0，构建日志含 108 行 `Compiling`，命令总用时 1,234.522 秒。第 803 轮巡检回收的 12 个目录中，预编译期间已按原路径重建 10 个，另两个是 `httparse` 和 `icu_collator_data` 的检查产物。专项与严格 Clippy 完成后再次执行预编译，1.246 秒内列出全部 114 个测试程序，0 行 `Compiling`。完整验收原命令随后进入测试阶段，构建检查为 0.16 秒。上述构建时间不代表运行时性能收益。

专属 target 下的 `r5-patrol-803.json` 仅保存本任务的回收记录及巡检时间，已把路径改为 target 相对路径。日志摘要如下。

| 文件 | SHA-256 |
| --- | --- |
| `r5-patrol-803.json` | `2b7c3849755692d40117120de21aa2c69b782bda85be198be19a0d8fea9be181` |
| `r5-prepare.log` | `717c9af6378a81c35cd4121698b95a6697f31ff0e4164da925b2c6147bcfeea1` |
| `r5-sdk.log` | `440fdfad4351585978864a070aeeb031b15592698dad8f3f009a0ddabf5fb553` |
| `r5-strict.log` | `cbe16019dcab133f3726ee46b09eb859a6735253ac283e6debb26d0baa1864b4` |
| `r5-reuse.log` | `188fea5b8056cee8c76b4a9120891d4abacbf61f07333acd1e2166140eade63d` |
| `r5-timed.log` | `a781c0b0606846ad9ae719191c2f99429400fc97caa1c6a8541ae4b946f0605c` |

### 第六轮复核

第五轮的 `timeout 600s` 在 `paseo-storage` 的 `timeline_rewind` 组内结束，退出码 124，总耗时 600.010 秒。按完整的 `test result` 行统计，111 组共 864 项通过、0 失败、1 项默认忽略。未计入被截断的组，也未将该轮记为整工作区通过。隧道单元测试 2 项通过，默认集成测试 7 项通过，用时 0.70 秒。

本次超时日志没有 `Blocking waiting` 或 `Compiling`。与增加双服务测试前的 `r5-exact.log` 相比，Daemon 的 202 项单元测试用时从 68.17 秒变为 114.49 秒，`password_admission` 从 21.41 秒变为 35.62 秒。两次运行之间只改了隧道集成测试、合成服务和 PRD。各组耗时有波动，不能据此推断单一原因。原进程退出后，专属 target 已无持锁者，第 803 轮回收的 12 个目录均已恢复，预编译列出的 114 个测试程序均可执行。复跑使用相同 target 和验收原命令，独立记录实际总耗时，保留外层 600 秒时限。

复跑从 `98188ebe9f3b075e3f77c095a492cb100be3da74` 启动，代码与测试和 `fc81cffc220c59dcff3c12488810a835230a8b5c` 一致。2026-12-13 10:52:41 UTC 到 11:01:33 UTC，原命令退出 0，总耗时 531.429 秒，距外层限时 68.571 秒。Cargo 构建检查用时 0.99 秒。共运行 114 个测试程序和 9 组文档测试，123 组共 882 项通过、0 失败、0 过滤。唯一默认忽略的官方 SDK 对照已在同一代码版本的 8 项专项中通过。Daemon 的 202 项单元测试用时 62.53 秒，含两项隧道单元测试。7 项默认隧道集成测试用时 0.74 秒。已复核第五轮严格 Clippy 和 fmt 退出码均为 0。移除本任务后，版本化任务配置与基线按 JSON 比较完全相同。

跑完后追加 `--no-run` 检查，耗时 0.276 秒，退出 0。列出的 114 个可执行文件与本轮实际运行的程序逐一相同。两次日志均未出现等待文件锁或重新编译，交接前未发现专属 target 持锁者。外层验收仍受主机负载和缓存状态影响。本次未评测运行时性能或内存收益。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r6-workspace.log` | `f40f6c01e640f56df0de4ff4d9e55c5121b5ffe2cf06560d4f4670d3c506b5a7` |
| `r6-reuse.log` | `6d503379af8ed94fe670d6d5a266a01ce4b6fd72666794d820b68d6f954e9d69` |

### 第七轮留存结果与外层超时

第六轮在 2026-12-13 11:01:47 UTC 确认产物可复用。11:02:32 至 11:12:32 UTC 的外层验收在编译阶段达到 600 秒时限。其间没有可计入的测试结果。第七轮留存的 `r7-cache.json` 记录外层启动时重建了 17 个目录，验收期间写入了 141 个指纹，114 个测试程序中有 47 个在该段时间生成。只读巡检历史中第 812 轮于 11:02:13 UTC 完成，全机回收 18 项共约 82 MiB。该汇总没有提供逐项路径，无法将上述 17 个目录的缺失全部归因于本次巡检。

第七轮按其本地日志、退出码和提交记录复核。`93c3afa2f97b9345116f4a30547d556f6fb23364` 的预编译补齐其余 65 个程序，耗时 395.462 秒。之后复查 114 个程序无需重新编译。第七轮本地完整工作区命令退出 0，总耗时 500.627 秒，123 组共 882 项通过、0 失败、0 过滤，默认忽略 1 项。默认 7 项隧道集成测试耗时 0.73 秒。含官方 SDK 的专项 8 项通过。严格 Clippy 与 fmt 均退出 0。该记录只证明本地运行结果，外层仍须独立验收。

| 专属 target 文件 | SHA-256 |
| --- | --- |
| `r7-cache.json` | `256f8e53a04cf98085204cc158994360ec69aba47d9921406c680bf06b6c8211` |
| `r7-prepare.log` | `e178d5e47772a5928782de06df1fdd2e237416c2a0275dd154252d6c504380b1` |
| `r7-reuse.log` | `e606195a11eeabd4559525cdbcc6d6e08856b555eaf2911ed854b25c7ab799f8` |
| `r7-workspace.log` | `a242240c8e5cd6ec2b44e3b355a2baeb37c82284ca7b1572c609073ab62cfe8e` |
| `r7-sdk.log` | `43d759456e12a557ad51e290d0c26b2150845bcd603a971271d8fcf9248bf2ad` |
| `r7-strict.log` | `f6c4b23a98e4f4a2a392566953b792b0dcf7d7a275774c405127964a7eedd6f0` |

### 第九轮完整验收

以含连接满载、排队复用和关闭清理回归的 `38be8dd` 为代码版本，在独立 worktree 的专属 target 上按指定环境完成验收。全量测试命令 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=<专属 target> RUST_TEST_THREADS=1 cargo test --locked --workspace -j 1` 退出 0，用时 537.223 秒；123 组共 883 项通过、0 失败、1 项默认忽略。隧道专项（含只读官方 v0.21 SDK）9 项通过，用时 4.61 秒。严格 workspace Clippy（同一 `CARGO_INCREMENTAL=0`、`--all-targets -D warnings`）退出 0，用时 0.839 秒；Cargo 另提示 `paseo-providers` 清单既有的未使用 `paseo-storage` 依赖。`cargo fmt --all -- --check` 退出 0，用时 1.800 秒。

在同一 `CARGO_INCREMENTAL=0` 专属 target 下，`cargo test --locked --workspace -j 1 --no-run` 退出 0，用时 528.737 秒，并列出 114 个测试程序；随后全量测试在 600 秒内完成。验证日志留在 target 中：`r9-no-run.log` SHA-256 `e6605c0718092b3743909e11e6287a9f41b6d7044488db11228d8a4f6d7cb59d`；`r9-workspace.log` SHA-256 `d88b6a8ddd4d9461f2e18de8d601c165637b0f1198fcc8ed93f6614119ffa4fc`；`r8-direct.log` SHA-256 `4314c5827d7a2470c5987be961b70eb7d1b574dd78ee50e8b1b95f858e22e3c7`；`r9-clippy.log` SHA-256 `bf52fd0c1f01c54ac18205b6121313046ba3e36553af0debc55e5d44d877a0cd`；空 `r9-fmt.log` SHA-256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`。验证通过后未改动实现代码；本地运行时性能和内存收益未测。完成该记录后由外层监督器按版本化验收命令独立复验。

### 第十轮运行中拒绝与补编译记录

测试提交 `a10d7427e1e7bf72e6da1a6a410fd5d596783564`。官方 `messages.js` 用 256 个 UTF-16 单元限制 providerId。使用 128 个双单元字符得到未知 provider 的业务错误，129 个得到 `INVALID_REQUEST`。访客、替换 host 或 port、错误 workspace 和两个 provider 边界请求之后，合法打开的同一条转发连接两次读到合成服务的接入总数均为 2，分别来自合法就绪探测和转发本身。两次读取间的未授权和畸形 close 保留原状态。合法 close 后流返回 EOF，状态恢复至服务运行、无隧道。

上轮外层超时后，专属 target 仍存在 114 个测试程序，但 Cargo 补编译实际用时 670.535 秒。随后单独构建并执行新增用例，含官方 v0.21 SDK 的 10 项专项全部通过，测试执行用时 3.16 秒。专项命令含等待预编译的时间，总计 374.610 秒。严格 workspace Clippy 退出 0，用时 154.777 秒，Cargo 清单警告同上。fmt 退出 0，用时 1.820 秒。验收前 `--no-run` 退出 0，用时 0.439 秒，列出 114 个程序，没有重新编译或等待锁。版本化配置移除本任务后与 `ff0aa60d` 按 JSON 比较相同。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r10-prepare.log` | `500eb301d20384d2460bbb003618686b180c820855e7a84c948f2175ecfdee5f` |
| `r10-sdk.log` | `d7d66eb9ba29f82401f8818d9f6c46f39fe55b374d9f782d7b381b558b39e982` |
| `r10-clippy.log` | `464ef31605d81fdb2bca9766e892a7390067bfd8e5a1a19a84b3709a0fbdca33` |
| `r10-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `r10-preflight.log` | `47cad53910be925e8c263bede5a3e1693ce3d102b5dfbc240135ac9b8e871f2b` |

第十轮阶段预检所用 target 规模超过主机巡检预算。巡检第 1013–1015 轮保留正在验证的约 26.1 GB 本任务 target。该区间未发现巡检清除了本任务产物。最终全工作区重跑前先重建缓存并独立验证，不能以文件存在作为复用的唯一依据。

首次全量运行 331.422 秒后退出 101，Cargo 检查耗时 0.16 秒，无重新编译。已完成的 91 组共 747 项通过、1 项失败、1 项默认忽略。`paseo-pty/tests/terminal.rs:759` 的 `cancelled_create_remains_owned_until_manager_shutdown` 解析 `child.pid` 时收到 `ParseIntError { kind: Empty }`。该用例仅等待文件出现，随后关闭终端并读取 PID，文件出现和内容写入之间可能存在时序差异。使用同一测试程序单独复跑该用例通过，整条命令耗时 0.156 秒。未修改 PTY 或跳过该用例。

按原验收命令完整重跑退出 0，总耗时 489.799 秒。123 组共 884 项通过、0 失败、0 过滤，含上述 PTY 用例、2 项隧道单元测试和 9 项默认隧道集成测试。唯一默认忽略的官方 v0.21 SDK 对照已在 10 项专项中通过，分别验证了启用与禁用策略的 daemon。随后在相同环境执行 `cargo test --locked --workspace -j 1 --no-run`，退出 0。按 `r10-reuse.status` 起止毫秒数计算，耗时 0.275 秒。列出的 114 个程序与完整重跑逐一相同，未重新编译或等待锁。运行时性能和 RSS 未测。

| 完整重跑或边界诊断日志 | SHA-256 |
| --- | --- |
| `r10-workspace.log`（PTY 间歇失败的首次运行） | `7c2d4686b4c373f41a443f257a8e16db570f65c3c4e37b8e2d50aac8713f96c4` |
| `r10-pty.log`（单独通过的 PTY 重跑） | `8563340dec6ffc82e2f29ae80be8956439c371bba3fb2fc82b4d1cf553f192f4` |
| `r10-retest.log`（完整重跑 123 组通过） | `e795916d72fe099bfaebc84107e88a6b5bc56c60ca63e5ef4aab2bdb11ff39c4` |
| `r10-reuse.log`（复核全部测试程序可重用） | `6d503379af8ed94fe670d6d5a266a01ce4b6fd72666794d820b68d6f954e9d69` |

### 第十一轮交接复核

`63951fb` 已提交上轮完整重跑证据。与 `a10d742` 相比，源码、测试和 Cargo 配置均未变。上轮启动的追加全量复验在本轮结束，原命令退出 0，耗时 510.505 秒，距 600 秒限时还有 89.495 秒。123 组共 884 项通过、0 失败、0 过滤，包含此前失败的 PTY 用例。Cargo 检查耗时 0.15 秒，无补编译或等待锁。交接时执行 `--no-run` 耗时 0.318 秒，列出的 114 个测试程序与此次全量复验逐一相同。外层独立验收仍受缓存回收和主机负载影响。

使用上述 `workspace_script_tunnels` 测试程序执行 `--test-threads=1 --include-ignored`，含默认忽略的官方 v0.21.0 SDK 对照共 10 项通过，测试耗时 3.40 秒。再次执行整工作区严格 Clippy 和 fmt 均退出 0，Cargo 仍提示 `paseo-providers` 清单中既有的未使用依赖。移除本任务条目后，版本化配置与基线按 JSON 比较相同。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r10-exact.log` | `7c759e5c21a81ec72640d74ce51be56d6a4a04218b0738a3509099a46f6f173e` |
| `r11-sdk.log` | `b103d9a2ad707bf4f949d81fcaa9db7e34729245cec778779d719b5614766485` |
| `r11-clippy.log` | `fd9264ee3243e1a8565f4f1675a69f7f623b18f49879aa4b2cf339dd541ebe43` |
| `r11-reuse.log` | `b77bf3e1b0c5f2596b7d0d81a69466da03ddf9abadf69b4132e12d689fbfa470` |

### 第十二轮专项与首次工作区检查

测试提交 `bbfcae0f7538ba26d9c2c79b084ba2b3239191fa`。上轮外层失败的子代理用例在原 Daemon 测试程序中用 `--exact` 串行执行 8 次，均通过，单次 2.13–4.00 秒。原报告仅给出 `native-completion` 阶段和通用错误类型，该阶段有多次等待，无法据此确定原因。用例、Node 对照、合成 peer 和等待时限与基线相同。新增的脚本订阅回归与官方 v0.21.0 SDK 对照均通过，专项合计 11 项，0 失败、0 忽略，用时 8.71 秒。单独再跑新增回归 5 次全部通过。严格工作区 Clippy 和 fmt 均退出 0，Cargo 仍报告 `paseo-providers` 的既有清单警告。

首次完整命令在 95.630 秒后退出 101。已执行的 11 组共 257 项通过，1 项失败。子代理用例及 2 项隧道单元测试均通过。失败发生在 `prompt_identity_tests.rs:513`，`promote_queue` 返回 `Provider process limit reached`。该测试设定一个进程名额，`idle()` 只等存储状态退出 running，`provider_runs.rs` 在 `finish_run` 返回后释放名额并调度自动出队。单独复跑原用例 0.62 秒通过。该现象与时序有关的可能性仍在，未修改 Provider、队列及相关测试。版本化配置移除本任务后与基线逐项相同，验收命令未变。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r12-child.log` | `8a476aebfecb939cd2b68f1fd3a14ee1ddd3d6e4a90bce6f0f1fa700184f1efd` |
| `r12-sdk.log` | `73026952a96934555f5c86e286e50da900cf54414dff076d7feb515b11cefd30` |
| `r12-release.log` | `49043ed9cc71080ba63110012a45bdddbb3f60a73a1be9cccd72ecbfb41b38dc` |
| `r12-clippy.log` | `13db581730fd468248e5dbf7e868ed2ce89edbd19f60b9636b505d485231e6de` |
| `r12-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `r12-workspace.log` | `62453f06271b10722532d19b227c0daf954c0136dfe143620910b56163dbc661` |
| `r12-queue.log` | `3aaa8dd584cc8f532f39e3a73f75dab5e2734f235677699139b6cfa9f6a134b0` |
| `r12-retest.log` | `8d1678dcc63519a1e270dc14a8423ffead661a19e7ef2f4fd1cf8d62fd8c69be` |
| `r12-reuse.log` | `d71ef7ee9eece744f4857fe51189de25065365774c57857f574e6b77eab66983` |

第十二轮按验收原命令完整重跑退出 0。114 个测试程序和 9 组文档测试共 885 项通过、0 失败、0 过滤。默认忽略的唯一一项官方 SDK 对照已在专项通过。Daemon 单元测试 202 项全部通过，包括上述子代理和队列用例。10 项默认隧道集成测试耗时 1.12 秒。总耗时 659.673 秒，含 Cargo 报告的 2 分 16 秒补编译，超过外层 600 秒时限。随后用相同环境执行 `--no-run`，0.318 秒退出 0，无补编译或等待锁，列出的 114 个可执行文件与完整重跑逐一相同。外层独立验收仍可能受缓存回收和负载影响。未测运行时性能或内存收益。

### 第十三轮专项与第十四轮复核

测试提交 `1314a515e90ddd2f09f436623a60756191ceaec4`。此前外层验收超时的 `default_interrupt_waits_for_old_group_cleanup_before_starting_replacement` 原用例单独串行通过 10 次，单次 0.18–0.20 秒。`provider_dispatch` 整组 12 项通过，用时 4.95 秒。原用例在 `provider_dispatch.rs:519–520` 对主进程和后代先后调用同一个 `reaped()`，仅凭第 182 行的超时无法确认未回收的 PID 或原因。保留 Provider 实现、断言和 10 秒等待上限。

隧道专项含官方 v0.21.0 SDK 共 12 项通过，0 失败、0 忽略，测试耗时 3.47 秒。新增的进程树回归另跑 6 次全部通过，单次 0.15–0.17 秒。每次都验证单独关闭隧道后服务主进程和子进程仍在，重开可转发字节。停止服务或关闭 daemon 返回时，两个进程均已回收，原连接收到 EOF，监听地址已释放。

严格工作区 Clippy、fmt 均退出 0，分别用时 162.034 秒和 1.856 秒。Cargo 仍提示 `paseo-providers` 清单中未使用的 `paseo-storage` 依赖。第十四轮复核了验收命令和版本化任务配置，移除本任务后其余配置与 `ff0aa60d` 按 JSON 比较完全相同。

第十三轮完整工作区退出 0，123 组共 886 项通过、0 失败、1 项默认忽略，用时 1411.340 秒，含约 902 秒构建。随后 `--no-run` 退出 0，列出的 114 个程序路径与全量运行一致，但有 12 行 `Compiling`，耗时 644.257 秒，交接时发生了补编译。

| 专属 target 日志 | SHA-256 |
| --- | --- |
| `r13-workspace.log` | `a755a02ce68b03022712ad1b13793ec2b5f96fc60c38b19baca18f9a1338d286` |
| `r13-handoff-no-run.log` | `6ed1cefbb530a90f58ab340b75290c057389ab1476e7f6833791aad999d7bdd9` |
| `r13-interrupt.log` | `e227b00c3e6e9bfbd74eb2661255213fc5da42faf838428f66b7baf429caae96` |
| `r13-provider.log` | `21e2971eaea2c8a745d8c2af2059061b053b5afca375a69d71328ca1b47e435f` |
| `r13-sdk.log` | `245986c37c7e978da1fe9fd063f6907884938f4f7b5ffcaf40334b3230f273da` |
| `r13-reap.log` | `12403e0083647b97471768f7a789282ef5871a44d0f0c17c5302814418864011` |
| `r13-clippy.log` | `e76305be174000c5d534f89c306269a1374cd46ef114015b21b79339a56a21dd` |
| `r13-fmt.log` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

**A 槽复验 `6573d46`**。在独立 `rp-3l-workspace-script-tunnels__slot_A` 中临时设置 `CARGO_PROFILE_TEST_DEBUG=0`、`RUSTFLAGS='-C link-arg=-fuse-ld=mold'`，以 `-j 2` 预编译后运行 `timeout 600s cargo test --locked --workspace -j 1`。483.623 秒退出 0，123 组共 887 项通过、0 失败、0 过滤。唯一默认忽略的官方 SDK 在 12 项专项中通过。紧接着同环境 `--no-run` 用时 0.657 秒，退出 0，114 个程序均可执行且与实际运行路径逐一相同，两条命令均无编译或等锁。新增双关闭与同键重开用例在 test 和 release 各独立运行 100 次，全部通过。严格 Clippy 与 fmt 均退出 0。A 槽的 `a-workspace.log` 与 `a-reuse.log` 的 SHA-256 分别为 `f47df89683e3767b97ab2458d2e5b575bbfda5e256e196839bcf524065d6aa0a` 和 `e7c8cc44485035079bc790c2a7a4737cb13be4b8be79dee9dfca6b8d2080013a`。
