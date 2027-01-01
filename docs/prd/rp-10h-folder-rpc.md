# RP-10H：接通只读目录浏览 RPC

## 基线与边界

对照 `target/upstream-ref/latest/node_modules/@getpaseo/` 的 v0.21.0 client、protocol、server。`DaemonClient.listDirectory(cwd, path, requestId)` 发送 `file_explorer_request`，`mode: "list"`，按 requestId 收到 `file_explorer_response`。本任务只接通只读 list，不开放文件内容、写入、订阅或二进制传输。

- 请求必须来自活跃、已凭本地 credential 或 password 鉴权且具 `workspace.read` 的会话。
- 无权限、畸形请求和未支持的 `file` 模式拒绝；有效 list 的枚举错误按 SDK 约定写入响应 `error`。
- 复用 `folder_list::list_directory` 的路径边界、隐藏项、实时元数据、顺序与资源限制；目标和子项均拒绝 daemon state 路径。不得在路由中二次 stat 或另行排序。
- 只改 `crates/paseo-daemon/src/dispatch.rs`、`crates/paseo-daemon/src/folder_routes.rs`、`crates/paseo-daemon/tests/folder_rpc.rs` 与本 PRD。

## 验收

```sh
scripts/cargo-queued test --offline --locked -p paseo-daemon --test folder_rpc -- --test-threads=1
```

测试使用临时 home、合成目录和 `127.0.0.1:0`，覆盖鉴权、请求关联、空目录、中文/隐藏项、改名重建、错误响应、越界链接与 daemon state 保护。可通过 `PASEO_FOLDER_LIST_ORACLE` 在同一临时目录对拍 Node v0.21.0 `file-explorer/service.js`。

## 历史差异

原先路由与 Rust 枚举、SDK 的 WS 转发一致，但固定亚毫秒 mtime 与官方 `listDirectoryEntries` 有 4/5 组差异。旧枚举在 `folder_list.rs` 用 `SecondsFormat::Millis` 截断后排序，官方则先以浮点 `stats.mtimeMs` 执行 `Math.round`，再转 ISO 时间。

该根因已在 RP-9T 修复（主干提交 `838ebeb4`）：枚举层从同一份 metadata 计算 Node 等价毫秒并用该值输出/排序，路由不重复读取文件。固定 `whole/split/tie/adjacent/carry` 五组和 epoch 前负半毫秒均已在 daemon 模块测试及真实 Node v0.21.0 same-tree oracle 中通过。

## 当前主干复验（2026-12-24）

- `folder_rpc` 真实回环 WS 测试：4/4 通过，覆盖鉴权拒绝、请求并发关联、重建刷新、错误分类、越界链接和 daemon state。
- `folder_rpc` 五组固定时间/SDK 对账扩展：随该提交进入主干后复验。其期望来自同树 Node oracle；枚举核心已先修复。
- RP-9T 模块测试 6/6、严格 daemon lib Clippy、fmt 检查均通过。
- 测试未使用生产 home、6767、真实模型或生产 Relay。

## 第 239 轮合流（`3429665f`）

- 保留 `838ebeb4` 的枚举层时间修复。来源的 `folder_routes.rs` 和 `tests/folder_rpc.rs` 与集成树逐字节相同；`dispatch.rs` 的注册补丁 `d8200d33` 与 `a3ce99ed` 的稳定 patch-id 相同，不倒退后续分派和状态管理逻辑。
- 来源分支的六项真实 WS 测试验证转发，不能推断旧枚举器的时间精度。来源在含 RP-9T 的 `a8393ece` 快照复验：`whole/split/tie/adjacent/carry` 五组的时间与顺序均与 v0.21.0 同树服务一致；SDK 目录脚本 18/18 符合预期。
- 集成树 `a8790c9f` 另跑 `scripts/sdk_folder/verify.mjs`：CLI 的 SHA-256 与第 238 轮门禁预编译记录一致（`16def2c65ffcfb761a9093910dd08d58270e6e85c46ab36f17f2db35531ac6dc`）。临时 home、随机回环端口，16 次枚举与官方服务一致，改名、删除后的两次旧路径均正确报缺失，0 拒绝，正常关闭。该结果仅覆盖目录 RPC，不代表整套门禁通过。

## 路径台账

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-10h-folder-rpc.md` | 范围、合同与复验记录 |
| `crates/paseo-daemon/src/dispatch.rs` | file explorer 请求分派 |
| `crates/paseo-daemon/src/folder_routes.rs` | 鉴权、协议映射与状态目录保护 |
| `crates/paseo-daemon/tests/folder_rpc.rs` | 隔离真实 WS 与 SDK/Node oracle 测试 |

## 受保护的本地文件读取与版本观察

- 本扩展替代前述仅 list 的限制，范围增加守护进程文件处理、连接订阅的注册和释放及对应测试，沿用可选文件协议。
- 旧合同只开放目录枚举。补充 v0.21 文件模式的普通文本读取和文件版本观察。沿用已认证会话的读取权限与目录约束，拒绝非普通文件、越界、指向守护进程私有状态的路径和不安全的链接。限制每次读取大小、订阅数量和并发，输出不含私有错误路径。不得静默截断文件。
- 对照官方 SDK 检查相对路径、字节、大小、毫秒修改时间、版本、删除和重建。观察从快照开始，变化后有序推送。每次访问重新核对边界，按连接独立持有，释放回执之后没有迟到帧，断开后回收。畸形输入和未授权访问仍应失败。大文件、二进制传输和写操作另行验收。
