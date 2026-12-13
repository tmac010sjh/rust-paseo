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

## 验收

在临时 home、workspace、随机回环端口上用合成服务和真实本机只读 Node 模块验证 wire、拒绝零副作用、并发重复、真实数据、关闭、失败/超时/取消、断连重连、进程退出、归档和重启。无外网、真实模型、生产 Relay、生产 home 或 6767。固定 `CARGO_INCREMENTAL=0`、`CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3l-workspace-script-tunnels`、`RUST_TEST_THREADS=1`。执行 `cargo test --locked --workspace -j 1`、`cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings`、`cargo fmt --all -- --check`。提交 SHA 和脱敏结果随交接提供。
